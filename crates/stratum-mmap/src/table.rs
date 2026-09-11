//! Unsafe construction, then safe owner-bound operations.
use crate::Mapping;
use std::path::Path;
use stratum_table::{
    Error, FilterMode, Options, Record, Stats,
    mapped_decode::{CheckedIter, CheckedTable},
};

/// An immutable mapped table. Clone an Arc around this owner to pin old versions.
///
/// A record borrowed from iteration cannot outlive its mapping:
/// ```compile_fail
/// use stratum_mmap::MappedTable;
/// fn escape(table: MappedTable) -> &'static [u8] {
///     table.iter().next().unwrap().unwrap().key
/// }
/// ```
/// Nor can the owner be dropped while a borrowed record is still used:
/// ```compile_fail
/// use stratum_mmap::MappedTable;
/// fn invalid_drop(table: MappedTable) {
///     let record = table.iter().next().unwrap().unwrap();
///     drop(table);
///     std::hint::black_box(record.key);
/// }
/// ```
#[derive(Debug)]
pub struct MappedTable {
    checked: CheckedTable<Mapping>,
}
impl MappedTable {
    /// Open and validate an immutable table once.
    /// # Safety
    /// The underlying file inode must never be overwritten or truncated until
    /// this owner and all Arc pins are dropped, even after catalog retirement.
    /// External processes and hard-link aliases must obey the same contract.
    /// Rename/unlink is permitted. Directory locks exclude cooperating writers
    /// only and are not themselves a proof of this precondition.
    /// # Errors
    /// Returns table validation/admission errors or mapping I/O errors.
    pub unsafe fn open(path: impl AsRef<Path>, options: Options) -> Result<Self, Error> {
        // SAFETY: forwards this function's identical inode-lifetime precondition.
        unsafe { Self::open_with_filter_budget(path, options, stratum_table::MAX_FILTER_BYTES) }
    }
    /// Open with separately bounded serialized Bloom metadata.
    /// # Safety
    /// Same immutable inode requirement as [`Self::open`].
    /// # Errors
    /// Returns admission, corruption, unsupported target, or OS errors.
    pub unsafe fn open_with_filter_budget(
        path: impl AsRef<Path>,
        options: Options,
        max_filter_bytes: usize,
    ) -> Result<Self, Error> {
        let options = stratum_table::mapped_decode::validate_options(options, max_filter_bytes)?;
        // Preflight empty/short files with ordinary I/O; mapping itself rechecks
        // length on its own opened inode. Caller excludes path replacement too
        // during construction by supplying an immutable managed path.
        let len = std::fs::metadata(path.as_ref())?.len();
        if len < stratum_table::FOOTER_BYTES as u64 {
            return Err(Error::Truncated("footer"));
        }
        if len > options.max_file_bytes {
            return Err(Error::Limit("file bytes"));
        }
        // SAFETY: caller guarantees the backing file's immutability until this
        // owner's last pin is dropped. Mapping checks all raw-slice length rules.
        let mapping = unsafe { Mapping::open(path, options.max_file_bytes)? };
        // Failure drops mapping here, including checksum/range/filter failures.
        Ok(Self {
            checked: CheckedTable::new(mapping, options, max_filter_bytes)?,
        })
    }
    /// Owned result; a returned value is independent of later table retirement.
    /// # Errors
    /// Propagates checked decoding errors; None exclusively means absence.
    pub fn get(&self, key: &[u8]) -> Result<Option<Record>, Error> {
        self.checked.get(key)
    }
    /// Query with filtering enabled/disabled on the identical mapping.
    /// # Errors
    /// Propagates checked decoding errors.
    pub fn get_with_filter(&self, key: &[u8], mode: FilterMode) -> Result<Option<Record>, Error> {
        self.checked.get_with_filter(key, mode)
    }
    /// Stream owner-borrowed records; errors terminate the iterator.
    pub fn iter(&self) -> CheckedIter<'_, Mapping> {
        self.checked.iter()
    }
    /// Discard this mapping's page-table entries for a Linux refault experiment.
    /// This does not drop the global cache or claim cold storage.
    /// # Errors
    /// Returns unsupported on other targets, or the OS madvise error.
    pub fn discard_resident_pages(&self) -> std::io::Result<()> {
        self.checked.byte_source().discard_resident_pages()
    }
    /// Logical validated block work; not page faults or physical disk I/O.
    pub fn read_work(&self) -> stratum_table::ReadWork {
        self.checked.read_work()
    }
    /// Validated logical file statistics.
    pub fn stats(&self) -> Stats {
        self.checked.stats()
    }
    /// Serialized Bloom residency in bytes.
    pub fn filter_bytes(&self) -> usize {
        self.checked.filter_bytes()
    }
    /// Whether an optional Bloom filter is present.
    pub fn has_filter(&self) -> bool {
        self.checked.has_filter()
    }
}
