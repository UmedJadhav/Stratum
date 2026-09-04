//! Version 1 checked records, with borrowed decoding and owned encoding.
//!
//! No file I/O or sequence assignment occurs here. The owner supplies the same
//! nonzero sequence it publishes in memory. `None` means DELETE; `Some(&[])`
//! means PUT of an empty value. Checksums detect corruption, not authenticity
//! or persistence.
//!
//! ```
//! use stratum_format::{Codec, Decode, RecordRef};
//! let codec = Codec::default();
//! let record = RecordRef { sequence: 1, key: b"a", value: Some(b"") };
//! let bytes = codec.encode(record)?;
//! assert_eq!(codec.decode(&bytes), Decode::Complete {
//!     record, consumed: bytes.len(),
//! });
//! # Ok::<(), stratum_format::Error>(())
//! ```

use std::fmt;

/// Fixed header size, including its checksum.
pub const HEADER_BYTES: usize = 32;
/// Fixed overhead: header plus trailing full-record checksum.
pub const OVERHEAD_BYTES: usize = HEADER_BYTES + 4;
/// Inclusive service-contract key ceiling.
pub const MAX_KEY_BYTES: usize = 4096;
/// Inclusive service-contract value ceiling.
pub const MAX_VALUE_BYTES: usize = 1_048_576;
/// Inclusive service-contract record/frame ceiling, including overhead.
pub const MAX_RECORD_BYTES: usize = 1_056_768;
/// Current disk-record version (independent of future wire versions).
pub const VERSION: u8 = 1;
const MAGIC: &[u8; 4] = b"STRM";

/// A mutation borrowed from a caller or a validated encoded record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecordRef<'a> {
    /// Authoritative sequence from the owner; must be nonzero.
    pub sequence: u64,
    /// Arbitrary bytes, including an empty key.
    pub key: &'a [u8],
    /// `Some` is PUT (including empty); `None` is DELETE.
    pub value: Option<&'a [u8]>,
}

/// Inclusive admission limits; use [`Codec::new`] to validate custom limits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Limits {
    /// At most [`MAX_KEY_BYTES`].
    pub max_key_bytes: usize,
    /// At most [`MAX_VALUE_BYTES`].
    pub max_value_bytes: usize,
    /// Between [`OVERHEAD_BYTES`] and [`MAX_RECORD_BYTES`].
    pub max_record_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_key_bytes: MAX_KEY_BYTES,
            max_value_bytes: MAX_VALUE_BYTES,
            max_record_bytes: MAX_RECORD_BYTES,
        }
    }
}

/// The field responsible for a size rejection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Field {
    /// Key bytes.
    Key,
    /// Value bytes.
    Value,
    /// Total encoded bytes.
    Record,
}

/// Structured validation failures. Errors contain no key or value bytes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    /// Configured limits exceed format ceilings or cannot fit an empty record.
    InvalidLimits,
    /// A field exceeds the codec's inclusive bound.
    TooLarge {
        field: Field,
        actual: usize,
        limit: usize,
    },
    /// Sequence zero is not a mutation.
    ZeroSequence,
    /// Integer conversion or checked arithmetic failed.
    LengthOverflow,
    /// Four-byte signature differs from STRM.
    BadMagic,
    /// Version is unknown.
    UnknownVersion(u8),
    /// Operation is neither PUT=1 nor DELETE=2.
    UnknownKind(u8),
    /// Reserved header bytes must both be zero.
    ReservedBits,
    /// Header checksum failed before interpreting lengths.
    HeaderChecksum,
    /// Full-record checksum failed.
    RecordChecksum,
    /// Header total differs from overhead + key + value.
    LengthMismatch,
    /// DELETE has nonzero value length.
    DeleteWithValue,
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "record codec: {self:?}")
    }
}
impl std::error::Error for Error {}

/// A single-record parse, leaving any subsequent bytes to the caller.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Decode<'a> {
    /// Fully checked record and exact number of bytes to advance.
    Complete {
        record: RecordRef<'a>,
        consumed: usize,
    },
    /// More bytes needed; `needed` is total bytes from this record's start,
    /// not an allocation request or proof that truncating a file is safe.
    Incomplete { needed: usize },
    /// Invalid data, never clean absence.
    Invalid(Error),
}

/// An immutable codec with validated bounds. Decoding performs zero allocations.
#[derive(Clone, Copy, Debug, Default)]
pub struct Codec {
    limits: Limits,
}
impl Codec {
    /// Validate limits once; they may only tighten the format ceilings.
    ///
    /// # Errors
    /// Returns [`Error::InvalidLimits`] for unsupported limits.
    pub fn new(limits: Limits) -> Result<Self, Error> {
        if limits.max_key_bytes > MAX_KEY_BYTES
            || limits.max_value_bytes > MAX_VALUE_BYTES
            || !(OVERHEAD_BYTES..=MAX_RECORD_BYTES).contains(&limits.max_record_bytes)
        {
            return Err(Error::InvalidLimits);
        }
        Ok(Self { limits })
    }

    /// Inspect the effective limits.
    pub const fn limits(&self) -> Limits {
        self.limits
    }

    /// Encode one record into an owned vector, validating before allocation.
    ///
    /// # Errors
    /// Rejects zero sequences, oversized fields/records, or integer overflow.
    /// Standard-library allocation failure is not a recoverable codec error.
    pub fn encode(&self, record: RecordRef<'_>) -> Result<Vec<u8>, Error> {
        if record.sequence == 0 {
            return Err(Error::ZeroSequence);
        }
        let value = record.value.unwrap_or_default();
        let total = self.checked_total(record.key.len(), value.len())?;
        let total_u32 = u32::try_from(total).map_err(|_| Error::LengthOverflow)?;
        let key_u32 = u32::try_from(record.key.len()).map_err(|_| Error::LengthOverflow)?;
        let value_u32 = u32::try_from(value.len()).map_err(|_| Error::LengthOverflow)?;
        let mut bytes = Vec::with_capacity(total);
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&[VERSION, if record.value.is_some() { 1 } else { 2 }, 0, 0]);
        bytes.extend_from_slice(&total_u32.to_le_bytes());
        bytes.extend_from_slice(&record.sequence.to_le_bytes());
        bytes.extend_from_slice(&key_u32.to_le_bytes());
        bytes.extend_from_slice(&value_u32.to_le_bytes());
        bytes.extend_from_slice(&crc32(&bytes).to_le_bytes());
        bytes.extend_from_slice(record.key);
        bytes.extend_from_slice(value);
        bytes.extend_from_slice(&crc32(&bytes).to_le_bytes());
        Ok(bytes)
    }

    /// Decode a single record without allocation, borrowing the input buffer.
    /// A header shorter than 32 bytes is incomplete regardless of its contents.
    /// Full headers are checked before their lengths are used. Checksums exclude
    /// bytes after the first record; use `consumed` to parse concatenated input.
    pub fn decode<'a>(&self, bytes: &'a [u8]) -> Decode<'a> {
        match self.decode_checked(bytes) {
            Ok(result) => result,
            Err(error) => Decode::Invalid(error),
        }
    }

    fn checked_total(&self, key: usize, value: usize) -> Result<usize, Error> {
        check_bound(Field::Key, key, self.limits.max_key_bytes)?;
        check_bound(Field::Value, value, self.limits.max_value_bytes)?;
        let total = OVERHEAD_BYTES
            .checked_add(key)
            .and_then(|n| n.checked_add(value))
            .ok_or(Error::LengthOverflow)?;
        check_bound(Field::Record, total, self.limits.max_record_bytes)?;
        Ok(total)
    }

    fn decode_checked<'a>(&self, bytes: &'a [u8]) -> Result<Decode<'a>, Error> {
        if bytes.len() < HEADER_BYTES {
            return Ok(Decode::Incomplete {
                needed: HEADER_BYTES,
            });
        }
        if &bytes[..4] != MAGIC {
            return Err(Error::BadMagic);
        }
        if bytes[4] != VERSION {
            return Err(Error::UnknownVersion(bytes[4]));
        }
        let kind = bytes[5];
        if kind != 1 && kind != 2 {
            return Err(Error::UnknownKind(kind));
        }
        if bytes[6..8] != [0, 0] {
            return Err(Error::ReservedBits);
        }
        if crc32(&bytes[..28]) != read_u32(&bytes[28..32]) {
            return Err(Error::HeaderChecksum);
        }
        let total = usize::try_from(read_u32(&bytes[8..12])).map_err(|_| Error::LengthOverflow)?;
        let sequence = u64::from_le_bytes(
            bytes[12..20]
                .try_into()
                .map_err(|_| Error::LengthOverflow)?,
        );
        if sequence == 0 {
            return Err(Error::ZeroSequence);
        }
        let key = usize::try_from(read_u32(&bytes[20..24])).map_err(|_| Error::LengthOverflow)?;
        let value = usize::try_from(read_u32(&bytes[24..28])).map_err(|_| Error::LengthOverflow)?;
        check_bound(Field::Record, total, self.limits.max_record_bytes)?;
        let expected = self.checked_total(key, value)?;
        if total != expected {
            return Err(Error::LengthMismatch);
        }
        if kind == 2 && value != 0 {
            return Err(Error::DeleteWithValue);
        }
        if bytes.len() < total {
            return Ok(Decode::Incomplete { needed: total });
        }
        // total == 36 + key + value, all checked and <= bytes.len().
        let payload_end = total - 4;
        if crc32(&bytes[..payload_end]) != read_u32(&bytes[payload_end..total]) {
            return Err(Error::RecordChecksum);
        }
        let key_end = HEADER_BYTES.checked_add(key).ok_or(Error::LengthOverflow)?;
        Ok(Decode::Complete {
            record: RecordRef {
                sequence,
                key: &bytes[HEADER_BYTES..key_end],
                value: if kind == 1 {
                    Some(&bytes[key_end..payload_end])
                } else {
                    None
                },
            },
            consumed: total,
        })
    }
}
fn check_bound(field: Field, actual: usize, limit: usize) -> Result<(), Error> {
    if actual > limit {
        Err(Error::TooLarge {
            field,
            actual,
            limit,
        })
    } else {
        Ok(())
    }
}
fn read_u32(bytes: &[u8]) -> u32 {
    // Every private caller passes an exactly four-byte range after checking it.
    u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
}

/// Scalar reflected IEEE CRC-32 (ISO-HDLC), polynomial 0xEDB88320, initial state
/// 0xFFFFFFFF, final XOR 0xFFFFFFFF. Empty input is 0; `123456789` is 0xCBF43926.
/// This is not CRC32C, a cryptographic checksum, or a persistence barrier.
pub fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = if crc & 1 == 0 {
                crc >> 1
            } else {
                (crc >> 1) ^ 0xedb8_8320
            };
        }
    }
    !crc
}
