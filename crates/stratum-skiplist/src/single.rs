//! First derive the search invariant without raw pointers, atomics or concurrency.
#![forbid(unsafe_code)]
use crate::{Error, Record};
const LEVELS: usize = 12;
struct Node {
    key: Vec<u8>,
    sequence: u64,
    value: Option<Vec<u8>>,
    next: Vec<Option<usize>>,
}
/// Safe arena-index skiplist retained as the first teaching implementation.
#[derive(Default)]
pub struct SingleSkipList {
    head: [Option<usize>; LEVELS],
    nodes: Vec<Node>,
}
impl SingleSkipList {
    fn predecessors(&self, key: &[u8], sequence: u64) -> [Option<usize>; LEVELS] {
        let mut result = [None; LEVELS];
        let mut prev = None;
        for level in (0..LEVELS).rev() {
            loop {
                let next = prev.map_or(self.head[level], |i: usize| self.nodes[i].next[level]);
                let Some(i) = next else {
                    break;
                };
                let n = &self.nodes[i];
                if n.key
                    .as_slice()
                    .cmp(key)
                    .then_with(|| sequence.cmp(&n.sequence))
                    .is_ge()
                {
                    break;
                }
                prev = next;
            }
            result[level] = prev;
        }
        result
    }
    /// Insert explicit tower height; same internal key is a conflict.
    pub fn insert(
        &mut self,
        key: &[u8],
        sequence: u64,
        value: Option<&[u8]>,
        height: usize,
    ) -> Result<(), Error> {
        if sequence == 0 {
            return Err(Error::ZeroSequence);
        }
        if !(1..=LEVELS).contains(&height) {
            return Err(Error::InvalidHeight);
        }
        let prev = self.predecessors(key, sequence);
        let next = prev[0].map_or(self.head[0], |i| self.nodes[i].next[0]);
        if next.is_some_and(|i| self.nodes[i].key == key && self.nodes[i].sequence == sequence) {
            return Err(Error::Conflict);
        }
        let index = self.nodes.len();
        let next = (0..height)
            .map(|level| prev[level].map_or(self.head[level], |i| self.nodes[i].next[level]))
            .collect();
        self.nodes.push(Node {
            key: key.to_vec(),
            sequence,
            value: value.map(<[u8]>::to_vec),
            next,
        });
        for (level, predecessor) in prev.iter().enumerate().take(height) {
            match predecessor {
                Some(i) => self.nodes[*i].next[level] = Some(index),
                None => self.head[level] = Some(index),
            }
        }
        Ok(())
    }
    pub fn get(&self, key: &[u8]) -> Option<Record<'_>> {
        let prev = self.predecessors(key, u64::MAX)[0];
        let i = prev.map_or(self.head[0], |i| self.nodes[i].next[0])?;
        let n = &self.nodes[i];
        (n.key == key).then_some(Record {
            key: &n.key,
            sequence: n.sequence,
            value: n.value.as_deref(),
        })
    }
}
