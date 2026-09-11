//! Streaming latest-version merge. File authority belongs to the engine catalog.
//!
//! Inputs have strictly increasing unique keys. The heap owns one head per input;
//! keys ascend and sequences descend. Failures fuse the stream and cannot become
//! a successful truncated table. The caller must discard all output after error.
use std::{cmp::Ordering, collections::BinaryHeap};
pub use stratum_table::Record;

/// Tombstone policy, selected only after proving coverage at the catalog layer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Tombstones {
    /// Safe for any selected input subset.
    Keep,
    /// Caller proves every older source is covered and no snapshot needs history.
    DropCovered,
}
/// Input error or violation of the sorted-version contract.
#[derive(Debug)]
pub enum Error<E> {
    Input(E),
    Order { input: usize },
    ConflictingSequence { sequence: u64 },
}
impl<E: std::fmt::Debug> std::fmt::Display for Error<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "merge: {self:?}")
    }
}
impl<E: std::error::Error + 'static> std::error::Error for Error<E> {}
/// Logical work and retained payload; excludes input buffers and allocator overhead.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Stats {
    pub input_records: u64,
    pub output_records: u64,
    pub discarded_versions: u64,
    pub discarded_tombstones: u64,
    pub heap_pushes: u64,
    pub heap_pops: u64,
    pub peak_heads: usize,
    pub peak_head_bytes: usize,
}
struct Head {
    record: Record,
    input: usize,
}
impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Head {}
impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Head {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .record
            .key
            .cmp(&self.record.key)
            .then_with(|| self.record.sequence.cmp(&other.record.sequence))
            .then_with(|| other.input.cmp(&self.input))
    }
}
/// One owned head per iterator, plus one selected output while advancing inputs.
pub struct Merge<I> {
    inputs: Vec<I>,
    heap: BinaryHeap<Head>,
    policy: Tombstones,
    stats: Stats,
    head_bytes: usize,
    failed: bool,
}
impl<I, E> Merge<I>
where
    I: Iterator<Item = Result<Record, E>>,
{
    /// Prime all inputs. Empty input lists and empty constituent inputs are valid.
    /// # Errors
    /// Returns the first input error; no output has been emitted.
    pub fn new(inputs: Vec<I>, policy: Tombstones) -> Result<Self, Error<E>> {
        let mut merge = Self {
            inputs,
            heap: BinaryHeap::new(),
            policy,
            stats: Stats::default(),
            head_bytes: 0,
            failed: false,
        };
        for input in 0..merge.inputs.len() {
            if let Some(record) = merge.inputs[input].next() {
                merge.push(input, record.map_err(Error::Input)?);
            }
        }
        Ok(merge)
    }
    pub fn stats(&self) -> Stats {
        self.stats
    }
    fn push(&mut self, input: usize, record: Record) {
        self.head_bytes += record.key.len() + record.value.as_ref().map_or(0, Vec::len);
        self.heap.push(Head { input, record });
        self.stats.input_records += 1;
        self.stats.heap_pushes += 1;
        self.stats.peak_heads = self.stats.peak_heads.max(self.heap.len());
        self.stats.peak_head_bytes = self.stats.peak_head_bytes.max(self.head_bytes);
    }
    fn pop(&mut self) -> Option<Head> {
        let head = self.heap.pop()?;
        self.head_bytes -= head.record.key.len() + head.record.value.as_ref().map_or(0, Vec::len);
        self.stats.heap_pops += 1;
        Some(head)
    }
    fn advance(&mut self, head: &Head) -> Result<(), Error<E>> {
        if let Some(record) = self.inputs[head.input].next() {
            let record = record.map_err(Error::Input)?;
            if record.key <= head.record.key {
                return Err(Error::Order { input: head.input });
            }
            self.push(head.input, record);
        }
        Ok(())
    }
    fn next_record(&mut self) -> Result<Option<Record>, Error<E>> {
        while let Some(best) = self.pop() {
            self.advance(&best)?;
            while self
                .heap
                .peek()
                .is_some_and(|h| h.record.key == best.record.key)
            {
                let Some(older) = self.pop() else {
                    unreachable!()
                };
                if older.record.sequence == best.record.sequence
                    && older.record.value != best.record.value
                {
                    return Err(Error::ConflictingSequence {
                        sequence: best.record.sequence,
                    });
                }
                self.advance(&older)?;
                self.stats.discarded_versions += 1;
            }
            if best.record.value.is_none() && self.policy == Tombstones::DropCovered {
                self.stats.discarded_tombstones += 1;
                continue;
            }
            self.stats.output_records += 1;
            return Ok(Some(best.record));
        }
        Ok(None)
    }
}
impl<I, E> Iterator for Merge<I>
where
    I: Iterator<Item = Result<Record, E>>,
{
    type Item = Result<Record, Error<E>>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        match self.next_record() {
            Ok(Some(record)) => Some(Ok(record)),
            Ok(None) => {
                self.failed = true;
                None
            }
            Err(error) => {
                self.failed = true;
                self.heap.clear();
                Some(Err(error))
            }
        }
    }
}
impl<I, E> std::iter::FusedIterator for Merge<I> where I: Iterator<Item = Result<Record, E>> {}
