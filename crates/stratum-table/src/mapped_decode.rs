//! Safe checked decoding over an owned stable byte source, shared with mmap.
//!
//! No format is reimplemented here: footer/index/block/record checks use the
//! same internal format routines as the buffered reader. The byte source must
//! return the same immutable bytes for this reader's lifetime for semantic
//! consistency; this module contains no unsafe code even for a misbehaving source.
use crate::{
    Error, FOOTER_BYTES, FilterMode, Options, Record, Stats,
    format::{self, Boundary},
};
use std::sync::atomic::{AtomicU64, Ordering};
use stratum_format::RecordRef;

/// Check all option ceilings before allocating metadata or mapping a file.
/// # Errors
/// Invalid table options or an expanded absolute filter budget are rejected.
pub fn validate_options(options: Options, max_filter_bytes: usize) -> Result<Options, Error> {
    let options = options.validate()?;
    if max_filter_bytes > crate::MAX_FILTER_BYTES {
        return Err(Error::InvalidOptions);
    }
    Ok(options)
}

/// Validated sparse metadata retaining its byte owner, with no self-references.
#[derive(Debug)]
pub struct CheckedTable<B> {
    bytes: B,
    read_blocks: AtomicU64,
    read_bytes: AtomicU64,
    index: Vec<Boundary>,
    stats: Stats,
    filter: Option<stratum_bloom::Filter>,
}
impl<B: AsRef<[u8]>> CheckedTable<B> {
    /// Admit and eagerly validate a stable immutable byte source.
    /// # Errors
    /// Returns the same format/admission errors as the buffered reader.
    pub fn new(bytes: B, options: Options, max_filter_bytes: usize) -> Result<Self, Error> {
        let options = validate_options(options, max_filter_bytes)?;
        let raw = bytes.as_ref();
        let size = u64::try_from(raw.len()).map_err(|_| Error::Range)?;
        if size > options.max_file_bytes {
            return Err(Error::Limit("file bytes"));
        }
        let footer_at = raw
            .len()
            .checked_sub(FOOTER_BYTES)
            .ok_or(Error::Truncated("footer"))?;
        let footer: &[u8; FOOTER_BYTES] = raw
            .get(footer_at..)
            .ok_or(Error::Range)?
            .try_into()
            .map_err(|_| Error::Truncated("footer"))?;
        let (stats, crc) = format::parse_footer(footer, size, options)?;
        let filter_len = format::u32_at(footer, 12)? as usize;
        if filter_len > max_filter_bytes {
            return Err(Error::Limit("filter bytes"));
        }
        let index_at = format::usize_from(stats.data_bytes)?;
        let index_end = index_at
            .checked_add(stats.index_bytes)
            .ok_or(Error::Range)?;
        let index_bytes = raw.get(index_at..index_end).ok_or(Error::Range)?;
        format::checksum(index_bytes, crc, "index")?;
        let index = format::parse_index(index_bytes, stats)?;
        let filter_end = index_end.checked_add(filter_len).ok_or(Error::Range)?;
        let filter = if filter_len == 0 {
            None
        } else {
            Some(stratum_bloom::Filter::decode(
                raw.get(index_end..filter_end).ok_or(Error::Range)?,
            )?)
        };
        let table = Self {
            bytes,
            read_blocks: AtomicU64::new(0),
            read_bytes: AtomicU64::new(0),
            index,
            stats,
            filter,
        };
        for n in 0..table.index.len() {
            let mut rest = table.block(n)?;
            if let Some(filter) = &table.filter {
                while !rest.is_empty() {
                    let (record, consumed) = format::decode(rest)?;
                    if !filter.contains(record.key) {
                        return Err(Error::FilterMismatch);
                    }
                    rest = rest.get(consumed..).ok_or(Error::Range)?;
                }
            }
        }
        table.read_blocks.store(0, Ordering::Relaxed);
        table.read_bytes.store(0, Ordering::Relaxed);
        Ok(table)
    }
    /// Logical successfully validated block work, not physical disk reads.
    pub fn read_work(&self) -> crate::ReadWork {
        crate::ReadWork {
            blocks: self.read_blocks.load(Ordering::Relaxed),
            bytes: self.read_bytes.load(Ordering::Relaxed),
        }
    }
    /// Borrow the stable byte owner, without exposing mutable access.
    pub fn byte_source(&self) -> &B {
        &self.bytes
    }
    /// Validated logical file accounting.
    pub fn stats(&self) -> Stats {
        self.stats
    }
    /// Serialized filter residency, separate from serialized index bytes.
    pub fn filter_bytes(&self) -> usize {
        self.filter
            .as_ref()
            .map_or(0, stratum_bloom::Filter::encoded_len)
    }
    /// Whether the admitted table has an optional filter.
    pub fn has_filter(&self) -> bool {
        self.filter.is_some()
    }
    /// Return an owned record, tombstone, or absence.
    /// # Errors
    /// Selected block corruption remains an error, never absence.
    pub fn get(&self, key: &[u8]) -> Result<Option<Record>, Error> {
        self.get_with_filter(key, FilterMode::Enabled)
    }
    /// Query the identical mapping with filtering enabled or disabled.
    /// # Errors
    /// Returns selected block validation/record errors.
    pub fn get_with_filter(&self, key: &[u8], mode: FilterMode) -> Result<Option<Record>, Error> {
        if mode == FilterMode::Enabled && self.filter.as_ref().is_some_and(|f| !f.contains(key)) {
            return Ok(None);
        }
        let n = self
            .index
            .partition_point(|entry| entry.last.as_slice() < key);
        let Some(entry) = self.index.get(n) else {
            return Ok(None);
        };
        if key < entry.first.as_slice() {
            return Ok(None);
        }
        let mut rest = self.block(n)?;
        while !rest.is_empty() {
            let (record, consumed) = format::decode(rest)?;
            match record.key.cmp(key) {
                std::cmp::Ordering::Equal => return Ok(Some(record.into())),
                std::cmp::Ordering::Greater => return Ok(None),
                std::cmp::Ordering::Less => rest = rest.get(consumed..).ok_or(Error::Range)?,
            }
        }
        Ok(None)
    }
    /// Borrow records directly from this owner. No per-record value copies.
    pub fn iter(&self) -> CheckedIter<'_, B> {
        CheckedIter {
            table: self,
            next_block: 0,
            rest: &[],
            failed: false,
        }
    }
    fn block(&self, n: usize) -> Result<&[u8], Error> {
        let entry = self.index.get(n).ok_or(Error::Range)?;
        let start = format::usize_from(entry.offset)?;
        let end = start.checked_add(entry.len).ok_or(Error::Range)?;
        let block = self.bytes.as_ref().get(start..end).ok_or(Error::Range)?;
        format::validate_block(block, entry)?;
        let _ = self
            .read_blocks
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                Some(n.saturating_add(1))
            });
        let _ = self
            .read_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                Some(n.saturating_add(block.len() as u64))
            });
        block
            .get(..block.len().checked_sub(4).ok_or(Error::Range)?)
            .ok_or(Error::Range)
    }
}
/// Borrow-bound iterator. Its owner cannot be dropped while an item is in use.
pub struct CheckedIter<'a, B> {
    table: &'a CheckedTable<B>,
    next_block: usize,
    rest: &'a [u8],
    failed: bool,
}
impl<'a, B: AsRef<[u8]>> Iterator for CheckedIter<'a, B> {
    type Item = Result<RecordRef<'a>, Error>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        if self.rest.is_empty() {
            if self.next_block == self.table.index.len() {
                return None;
            }
            match self.table.block(self.next_block) {
                Ok(block) => {
                    self.rest = block;
                    self.next_block += 1;
                }
                Err(e) => {
                    self.failed = true;
                    return Some(Err(e));
                }
            }
        }
        match format::decode(self.rest) {
            Ok((record, consumed)) => {
                self.rest = &self.rest[consumed..];
                Some(Ok(record))
            }
            Err(e) => {
                self.failed = true;
                Some(Err(e))
            }
        }
    }
}
impl<B: AsRef<[u8]>> std::iter::FusedIterator for CheckedIter<'_, B> {}
