use crate::{
    Error, FOOTER_BYTES, Options, Record, Stats,
    format::{self, Boundary},
};
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::Path,
};

/// Per-query choice on the identical open SSTable.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FilterMode {
    Enabled,
    Disabled,
}
/// Successful data-block reads; excludes open validation after reset.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReadWork {
    pub blocks: u64,
    pub bytes: u64,
}

/// Verified index plus an ordinary open file. No mappings or borrowed outputs.
///
/// Opening scans the entire file in bounded blocks. External mutation is outside
/// the immutable-file contract. Each later block read is verified again. Methods
/// borrow mutably to serialize the seek position; separate readers can coexist.
#[derive(Debug)]
pub struct Table {
    file: File,
    index: Vec<Boundary>,
    stats: Stats,
    filter: Option<stratum_bloom::Filter>,
    work: ReadWork,
}
impl Table {
    /// Open and fully validate metadata, data integrity, boundaries and order.
    ///
    /// # Errors
    /// Returns structured corruption, admission or ordinary I/O errors. No
    /// unvalidated footer length causes allocation. A valid empty table succeeds.
    pub fn open(path: impl AsRef<Path>, options: Options) -> Result<Self, Error> {
        Self::open_with_filter_budget(path, options, crate::MAX_FILTER_BYTES)
    }

    /// Open with an explicit serialized filter budget, checked before allocation.
    /// Zero admits only files without a filter. This bounds filter bytes separately
    /// from the index budget; decode temporarily holds serialized and parsed data.
    /// # Errors
    /// Same as open; a filter larger than this budget is an admission error.
    pub fn open_with_filter_budget(
        path: impl AsRef<Path>,
        options: Options,
        max_filter_bytes: usize,
    ) -> Result<Self, Error> {
        let options = options.validate()?;
        if max_filter_bytes > crate::MAX_FILTER_BYTES {
            return Err(Error::InvalidOptions);
        }
        let mut file = File::open(path)?;
        let size = file.metadata()?.len();
        if size < FOOTER_BYTES as u64 {
            return Err(Error::Truncated("footer"));
        }
        if size > options.max_file_bytes {
            return Err(Error::Limit("file bytes"));
        }
        file.seek(SeekFrom::Start(size - FOOTER_BYTES as u64))?;
        let mut footer = [0; FOOTER_BYTES];
        read_exact(&mut file, &mut footer)?;
        let (stats, crc) = format::parse_footer(&footer, size, options)?;
        let filter_len = format::u32_at(&footer, 12)? as usize;
        if filter_len > max_filter_bytes {
            return Err(Error::Limit("filter bytes"));
        }
        file.seek(SeekFrom::Start(stats.data_bytes))?;
        let mut index_bytes = vec![0; stats.index_bytes];
        read_exact(&mut file, &mut index_bytes)?;
        format::checksum(&index_bytes, crc, "index")?;
        let index = format::parse_index(&index_bytes, stats)?;
        drop(index_bytes);
        let filter = if filter_len == 0 {
            None
        } else {
            let mut bytes = vec![0; filter_len];
            read_exact(&mut file, &mut bytes)?;
            Some(stratum_bloom::Filter::decode(&bytes)?)
        };
        let mut table = Self {
            file,
            index,
            stats,
            filter,
            work: ReadWork::default(),
        };
        let mut block = Vec::new();
        for n in 0..table.index.len() {
            table.read_block(n, &mut block)?;
            if let Some(filter) = &table.filter {
                let mut rest = &block[..block.len() - 4];
                while !rest.is_empty() {
                    let (record, consumed) = format::decode(rest)?;
                    if !filter.contains(record.key) {
                        return Err(Error::FilterMismatch);
                    }
                    rest = &rest[consumed..];
                }
            }
        }
        table.reset_read_work();
        Ok(table)
    }

    /// Exact file accounting from validated metadata.
    pub fn stats(&self) -> Stats {
        self.stats
    }

    /// Return an owned mutation or clean absence. Tombstones are Some(Record).
    ///
    /// Selects the first block whose last key is >= query. If its first key is
    /// greater than query, absence is proven by the verified cross-block order.
    ///
    /// # Errors
    /// Any failure reading or revalidating the selected block is an error.
    pub fn get(&mut self, key: &[u8]) -> Result<Option<Record>, Error> {
        self.get_with_filter(key, FilterMode::Enabled)
    }

    /// Query with optional filtering on this same table.
    /// # Errors
    /// Propagates selected-block I/O and validation errors.
    pub fn get_with_filter(
        &mut self,
        key: &[u8],
        mode: FilterMode,
    ) -> Result<Option<Record>, Error> {
        self.get_selected(
            key,
            (mode == FilterMode::Enabled).then(stratum_bloom::Probe::auto),
        )
    }

    /// Query using an explicitly selected scalar or runtime-checked AVX2 probe.
    /// Missing filters use the ordinary sparse-index path. Open validation is
    /// unchanged and still uses the scalar membership oracle.
    /// # Errors
    /// Propagates selected-block I/O and validation errors.
    pub fn get_with_probe(
        &mut self,
        key: &[u8],
        probe: stratum_bloom::Probe,
    ) -> Result<Option<Record>, Error> {
        self.get_selected(key, Some(probe))
    }

    fn get_selected(
        &mut self,
        key: &[u8],
        probe: Option<stratum_bloom::Probe>,
    ) -> Result<Option<Record>, Error> {
        if let (Some(probe), Some(filter)) = (probe, &self.filter)
            && !filter.contains_with(key, probe)
        {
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
        let mut block = Vec::new();
        self.read_block(n, &mut block)?;
        let mut rest = &block[..block.len() - 4];
        while !rest.is_empty() {
            let (record, consumed) = format::decode(rest)?;
            match record.key.cmp(key) {
                std::cmp::Ordering::Equal => return Ok(Some(record.into())),
                std::cmp::Ordering::Greater => return Ok(None),
                std::cmp::Ordering::Less => rest = &rest[consumed..],
            }
        }
        Ok(None)
    }

    /// Stream owned records with one bounded block buffer; stops after an error.
    /// Collecting the iterator is a caller-owned, unbounded allocation decision.
    pub fn iter(&mut self) -> TableIter<'_> {
        TableIter {
            table: self,
            next_block: 0,
            block: Vec::new(),
            position: 0,
            failed: false,
        }
    }

    /// Logical successful data reads since open or reset (saturating counters).
    pub fn read_work(&self) -> ReadWork {
        self.work
    }
    /// Exclude prior operations from a measurement interval.
    pub fn reset_read_work(&mut self) {
        self.work = ReadWork::default();
    }
    /// Serialized filter bytes, zero for absent filters; payload is 56 bytes less.
    /// This is separate from Stats::index_bytes and must count toward aggregate
    /// table admission. It is not an allocator/RSS measurement.
    pub fn filter_bytes(&self) -> usize {
        self.filter
            .as_ref()
            .map_or(0, stratum_bloom::Filter::encoded_len)
    }
    /// Whether a validated optional filter is installed.
    pub fn has_filter(&self) -> bool {
        self.filter.is_some()
    }

    fn read_block(&mut self, n: usize, bytes: &mut Vec<u8>) -> Result<(), Error> {
        let entry = self.index.get(n).ok_or(Error::Range)?;
        self.file.seek(SeekFrom::Start(entry.offset))?;
        // All entries are bounded during parsing; capacity growth is bounded too.
        bytes.resize(entry.len, 0);
        read_exact(&mut self.file, bytes)?;
        self.work.blocks = self.work.blocks.saturating_add(1);
        self.work.bytes = self.work.bytes.saturating_add(bytes.len() as u64);
        format::validate_block(bytes, entry)
    }
}
fn read_exact(file: &mut File, bytes: &mut [u8]) -> Result<(), Error> {
    file.read_exact(bytes).map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            Error::Truncated("file read")
        } else {
            Error::Io(e)
        }
    })
}

/// Iterator borrowing the file cursor, retaining offsets instead of self-borrows.
pub struct TableIter<'a> {
    table: &'a mut Table,
    next_block: usize,
    block: Vec<u8>,
    position: usize,
    failed: bool,
}
impl Iterator for TableIter<'_> {
    type Item = Result<Record, Error>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        if self.block.is_empty() || self.position == self.block.len() - 4 {
            if self.next_block == self.table.index.len() {
                return None;
            }
            if let Err(error) = self.table.read_block(self.next_block, &mut self.block) {
                self.failed = true;
                return Some(Err(error));
            }
            self.next_block += 1;
            self.position = 0;
        }
        match format::decode(&self.block[self.position..self.block.len() - 4]) {
            Ok((record, consumed)) => {
                self.position += consumed;
                Some(Ok(record.into()))
            }
            Err(error) => {
                self.failed = true;
                Some(Err(error))
            }
        }
    }
}
impl std::iter::FusedIterator for TableIter<'_> {}
