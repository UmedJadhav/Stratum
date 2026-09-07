//! Bounded ordinary-file SSTables with owned query results.
//!
//! [`write_table`] creates a new file and synchronizes its contents. It does not
//! publish a database version or synchronize the parent directory. [`Table::open`]
//! validates all data before trusting sparse boundaries. Files must remain
//! immutable and their parent directory privately owned for the reader lifetime.

mod format;
pub mod mapped_decode;
mod reader;
mod writer;

pub use reader::{FilterMode, ReadWork, Table, TableIter};
use std::{fmt, io};
use stratum_format::RecordRef;
pub use writer::{TableWriter, WriterWork, write_table, write_table_with_filter};

/// Version of the enclosing table (record version is independent).
pub const VERSION: u32 = 1;
/// Footer bytes, including its checksum.
pub const FOOTER_BYTES: usize = 64;
/// Largest data block including its checksum. One oversized record is allowed.
pub const MAX_BLOCK_BYTES: usize = stratum_format::MAX_RECORD_BYTES + 4;
/// Absolute serialized optional filter ceiling, separately budgeted from indexes.
pub const MAX_FILTER_BYTES: usize = stratum_bloom::OVERHEAD + stratum_bloom::MAX_BLOCKS * 32;
/// Absolute serialized metadata ceiling.
pub const MAX_INDEX_BYTES: usize = 16 * 1024 * 1024;
/// Absolute block-count ceiling, also bounding parsed index objects.
pub const MAX_BLOCKS: usize = 65_536;
/// Absolute total file length ceiling (1 TiB).
pub const MAX_FILE_BYTES: u64 = 1 << 40;

/// Admission bounds, which may tighten but never expand format ceilings.
#[derive(Clone, Copy, Debug)]
pub struct Options {
    /// Writer target including block CRC; between 40 and MAX_BLOCK_BYTES.
    pub target_block_bytes: usize,
    /// Serialized metadata budget; zero permits only empty tables.
    pub max_index_bytes: usize,
    /// Number of blocks admitted; zero permits only empty tables.
    pub max_blocks: usize,
    /// Total file budget, at least FOOTER_BYTES.
    pub max_file_bytes: u64,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            target_block_bytes: 4096,
            max_index_bytes: MAX_INDEX_BYTES,
            max_blocks: MAX_BLOCKS,
            max_file_bytes: MAX_FILE_BYTES,
        }
    }
}
impl Options {
    fn validate(self) -> Result<Self, Error> {
        if !(stratum_format::OVERHEAD_BYTES + 4..=MAX_BLOCK_BYTES)
            .contains(&self.target_block_bytes)
            || self.max_index_bytes > MAX_INDEX_BYTES
            || self.max_blocks > MAX_BLOCKS
            || !(FOOTER_BYTES as u64..=MAX_FILE_BYTES).contains(&self.max_file_bytes)
        {
            return Err(Error::InvalidOptions);
        }
        Ok(self)
    }
}

/// One latest mutation for a key. None is a tombstone, Some(empty) a live value.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Record {
    /// Original owner sequence; tables never allocate sequences.
    pub sequence: u64,
    /// Arbitrary binary key.
    pub key: Vec<u8>,
    /// Owned live value or tombstone.
    pub value: Option<Vec<u8>>,
}
impl Record {
    /// Borrow this record for table construction or codec use.
    pub fn as_ref(&self) -> RecordRef<'_> {
        RecordRef {
            sequence: self.sequence,
            key: &self.key,
            value: self.value.as_deref(),
        }
    }
}
impl From<RecordRef<'_>> for Record {
    fn from(record: RecordRef<'_>) -> Self {
        Self {
            sequence: record.sequence,
            key: record.key.to_vec(),
            value: record.value.map(<[u8]>::to_vec),
        }
    }
}

/// Exact logical file accounting; excludes allocator and OS cache overhead.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Stats {
    /// Number of user keys, including tombstones.
    pub records: u64,
    /// Number of data blocks.
    pub blocks: usize,
    /// Bytes of blocks including CRCs.
    pub data_bytes: u64,
    /// Serialized index bytes.
    pub index_bytes: usize,
    /// Total including footer.
    pub file_bytes: u64,
}

/// Structured errors; corruption is never translated into absence.
#[derive(Debug)]
pub enum Error {
    /// Ordinary file error; retains the OS kind and cause.
    Io(io::Error),
    /// Invalid optional filter or semantic false negative.
    Filter(stratum_bloom::Error),
    /// Filter misses an actual stored key.
    FilterMismatch,
    /// Invalid caller configuration.
    InvalidOptions,
    /// Resource ceiling exceeded before length-driven allocation.
    Limit(&'static str),
    /// Invalid footer signature.
    Magic,
    /// Unknown table version.
    Version(u32),
    /// Nonzero reserved bytes.
    Reserved,
    /// Integrity failure in footer, index, or block.
    Checksum(&'static str),
    /// File or enclosing structure is incomplete.
    Truncated(&'static str),
    /// Ranges overlap, leave gaps, overflow, or disagree with file length.
    Range,
    /// Non-increasing keys (including duplicate user keys).
    Order,
    /// Metadata count or key boundary disagrees with data.
    Boundary,
    /// Invalid nested record.
    Record(stratum_format::Error),
    /// Initial creation failed and removing the newly owned partial file failed.
    Cleanup {
        /// Original failure.
        cause: Box<Error>,
        /// Cleanup failure; caller must quarantine the path.
        cleanup: io::Error,
    },
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "table: {self:?}")
    }
}
impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::Record(e) => Some(e),
            Self::Filter(e) => Some(e),
            Self::Cleanup { cause, .. } => Some(cause.as_ref()),
            _ => None,
        }
    }
}
impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}
impl From<stratum_format::Error> for Error {
    fn from(error: stratum_format::Error) -> Self {
        Self::Record(error)
    }
}

impl From<stratum_bloom::Error> for Error {
    fn from(e: stratum_bloom::Error) -> Self {
        Self::Filter(e)
    }
}
