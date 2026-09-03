//! Bounded, single-owner, **volatile** byte-key storage.
//!
//! Successful mutations promise visibility in this instance, not persistence.
//! All returned errors leave the store unchanged. Allocation failure follows
//! the standard library's behavior; it is not a recoverable admission error.
//!
//! ```
//! use stratum_storage::{Limits, Store, ValueState};
//! let mut store = Store::new(Limits {
//!     max_key_bytes: 16, max_value_bytes: 256,
//!     max_payload_bytes: 4096, max_entries: 16,
//! });
//! store.put(b"a", b"")?;
//! assert_eq!(store.get(b"a")?, Some(Vec::new()));
//! store.delete(b"a")?;
//! assert_eq!(store.get(b"a")?, None);
//! assert_eq!(store.iter().next().unwrap().1.state(), &ValueState::Tombstone);
//! # Ok::<(), stratum_storage::Error>(())
//! ```

use std::collections::BTreeMap;
use std::fmt;

/// Contractual logical charge per retained record, not a Rust layout estimate.
pub const RECORD_CHARGE_BYTES: usize = 16;

/// A mutation's position within one store's sequence domain.
/// Zero denotes an instance with no admitted mutations; writes start at one.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Sequence(u64);

impl Sequence {
    /// Inspect the number without permitting explicit-sequence writes.
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

/// A live value (possibly empty), or retained deletion information.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ValueState {
    /// The owned bytes visible to GET.
    Present(Vec<u8>),
    /// A deletion that must suppress older values in future storage layers.
    Tombstone,
}

/// The latest admitted mutation for one key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VersionedValue {
    sequence: Sequence,
    state: ValueState,
}

impl VersionedValue {
    /// Sequence of this record's mutation.
    pub const fn sequence(&self) -> Sequence {
        self.sequence
    }

    /// Live bytes or an explicit tombstone.
    pub const fn state(&self) -> &ValueState {
        &self.state
    }

    fn value_len(&self) -> usize {
        match &self.state {
            ValueState::Present(value) => value.len(),
            ValueState::Tombstone => 0,
        }
    }
}

/// Logical admission limits. Zero limits are valid, including an empty store.
/// Payload is key lengths + current live value lengths + 16 per record, not heap/RSS bytes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Limits {
    /// Maximum input key length for PUT, GET and DELETE (empty keys allowed).
    pub max_key_bytes: usize,
    /// Maximum PUT value length (empty values allowed).
    pub max_value_bytes: usize,
    /// Maximum sum of retained key and live value lengths plus 16 per record.
    pub max_payload_bytes: usize,
    /// Maximum distinct keys, counting tombstones.
    pub max_entries: usize,
}

impl Default for Limits {
    /// Default storage limits.
    fn default() -> Self {
        Self {
            max_key_bytes: 4096,
            max_value_bytes: 1_048_576,
            max_payload_bytes: 33_554_432,
            max_entries: 65_536,
        }
    }
}

/// Observable logical resource use; does not include allocator overhead.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Usage {
    /// Retained key bytes plus live value bytes plus 16 per record.
    pub payload_bytes: usize,
    /// Number of map records, including tombstones.
    pub entries: usize,
}

/// Definite rejection before any mutation or sequence advancement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    /// An input key exceeds its bound.
    KeyTooLarge { actual: usize, limit: usize },
    /// An input value exceeds its bound.
    ValueTooLarge { actual: usize, limit: usize },
    /// The projected number of retained records exceeds its bound.
    EntryLimit { required: usize, limit: usize },
    /// The projected logical payload exceeds its bound.
    PayloadLimit { required: usize, limit: usize },
    /// Resource arithmetic cannot be represented by usize.
    AccountingOverflow,
    /// No sequence after u64::MAX can be assigned.
    SequenceExhausted,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::KeyTooLarge { actual, limit } => write!(f, "key length {actual} exceeds {limit}"),
            Self::ValueTooLarge { actual, limit } => {
                write!(f, "value length {actual} exceeds {limit}")
            }
            Self::EntryLimit { required, limit } => {
                write!(f, "entry count {required} exceeds {limit}")
            }
            Self::PayloadLimit { required, limit } => {
                write!(f, "logical payload {required} exceeds {limit}")
            }
            Self::AccountingOverflow => f.write_str("logical resource accounting overflow"),
            Self::SequenceExhausted => f.write_str("mutation sequence exhausted"),
        }
    }
}

impl std::error::Error for Error {}

/// An exclusively mutable, synchronous map. No history, snapshots or durability.
#[derive(Debug)]
pub struct Store {
    records: BTreeMap<Vec<u8>, VersionedValue>,
    last_sequence: Sequence,
    payload_bytes: usize,
    limits: Limits,
}

impl Store {
    /// Construct an empty store with explicit limits and sequence zero.
    pub fn new(limits: Limits) -> Self {
        Self {
            records: BTreeMap::new(),
            last_sequence: Sequence(0),
            payload_bytes: 0,
            limits,
        }
    }

    /// Raise the sequence authority after independently replaying a generation.
    /// Existing records remain unchanged; the floor never moves backwards.
    pub fn advance_sequence_floor(&mut self, floor: u64) {
        self.last_sequence = Sequence(self.last_sequence.0.max(floor));
    }

    /// Borrow the latest version, including a tombstone, for layered reads.
    pub fn version(&self, key: &[u8]) -> Result<Option<&VersionedValue>, Error> {
        self.validate_key(key)?;
        Ok(self.records.get(key))
    }

    /// Store a copy of a key and value; empty keys and values are valid.
    ///
    /// # Errors
    /// Rejects oversized input, exhausted resource limits/arithmetic, or exhausted
    /// sequences. Validation order is key, value, entries, payload, sequence.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<Sequence, Error> {
        self.mutate(key, Some(value))
    }

    /// Return an independent owned copy, or None for absent/deleted keys.
    ///
    /// # Errors
    /// Rejects a key longer than the configured maximum; this is not a miss.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        self.validate_key(key)?;
        Ok(self
            .records
            .get(key)
            .and_then(|record| match &record.state {
                ValueState::Present(value) => Some(value.clone()),
                ValueState::Tombstone => None,
            }))
    }

    /// Retain a fresh tombstone, even if the key was absent or already deleted.
    ///
    /// # Errors
    /// Rejects oversized keys, exhausted resource limits/arithmetic, or exhausted
    /// sequences. An absent key consumes key bytes + 16 logical bytes and one entry.
    pub fn delete(&mut self, key: &[u8]) -> Result<Sequence, Error> {
        self.mutate(key, None)
    }

    /// Iterate by unsigned bytewise lexicographic key order, INCLUDING tombstones.
    /// The shared borrow prevents mutation while returned references are in use.
    pub fn iter(
        &self,
    ) -> impl DoubleEndedIterator<Item = (&[u8], &VersionedValue)> + ExactSizeIterator {
        self.records
            .iter()
            .map(|(key, record)| (key.as_slice(), record))
    }

    /// Iterate visible key/value pairs in bytewise order, excluding tombstones.
    pub fn live_iter(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.iter().filter_map(|(key, record)| match &record.state {
            ValueState::Present(value) => Some((key, value.as_slice())),
            ValueState::Tombstone => None,
        })
    }

    /// Current logical usage, including deletion records.
    pub fn usage(&self) -> Usage {
        Usage {
            payload_bytes: self.payload_bytes,
            entries: self.records.len(),
        }
    }

    /// Last admitted mutation sequence; reads and returned errors do not advance it.
    pub const fn last_sequence(&self) -> Sequence {
        self.last_sequence
    }

    /// Immutable admission configuration.
    pub const fn limits(&self) -> Limits {
        self.limits
    }

    fn validate_key(&self, key: &[u8]) -> Result<(), Error> {
        if key.len() > self.limits.max_key_bytes {
            return Err(Error::KeyTooLarge {
                actual: key.len(),
                limit: self.limits.max_key_bytes,
            });
        }
        Ok(())
    }

    fn mutate(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<Sequence, Error> {
        Ok(self.prepare(key, value)?.commit())
    }

    /// Admit and own a mutation without publishing it. The exclusive borrow
    /// prevents intervening changes. Drop cancels without consuming a sequence.
    ///
    /// # Errors
    /// Same ordered admission checks as PUT/DELETE; errors leave state unchanged.
    ///
    /// ```compile_fail
    /// use stratum_storage::{Store, Limits};
    /// let mut store = Store::new(Limits::default());
    /// let prepared = store.prepare(b"a", Some(b"v")).unwrap();
    /// store.put(b"b", b"intervening").unwrap(); // exclusive borrow is still held
    /// prepared.commit();
    /// ```
    pub fn prepare(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<Prepared<'_>, Error> {
        self.validate_key(key)?;
        let value_len = value.map_or(0, <[u8]>::len);
        if value_len > self.limits.max_value_bytes {
            return Err(Error::ValueTooLarge {
                actual: value_len,
                limit: self.limits.max_value_bytes,
            });
        }
        let previous = self.records.get(key);
        let entries = self
            .records
            .len()
            .checked_add(usize::from(previous.is_none()))
            .ok_or(Error::AccountingOverflow)?;
        if entries > self.limits.max_entries {
            return Err(Error::EntryLimit {
                required: entries,
                limit: self.limits.max_entries,
            });
        }
        // Replace a whole logical entry charge; metadata is charged for tombstones too.
        let old_charge = match previous {
            Some(record) => entry_charge(key.len(), record.value_len())?,
            None => 0,
        };
        let new_charge = entry_charge(key.len(), value_len)?;
        let payload_bytes = projected_payload(self.payload_bytes, old_charge, new_charge)?;
        if payload_bytes > self.limits.max_payload_bytes {
            return Err(Error::PayloadLimit {
                required: payload_bytes,
                limit: self.limits.max_payload_bytes,
            });
        }
        let sequence = Sequence(
            self.last_sequence
                .0
                .checked_add(1)
                .ok_or(Error::SequenceExhausted)?,
        );
        let state = match value {
            Some(value) => ValueState::Present(value.to_vec()),
            None => ValueState::Tombstone,
        };
        Ok(Prepared {
            store: self,
            key: key.to_vec(),
            record: VersionedValue { sequence, state },
            payload_bytes,
        })
    }

    /// Replay a validated persisted mutation with its original sequence.
    /// Intended for storage recovery, not caller-assigned live mutations.
    ///
    /// # Errors
    /// Rejects zero/stale sequences and normal admission failures unchanged.
    pub fn replay(
        &mut self,
        sequence: u64,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Result<Sequence, ReplayError> {
        if sequence == 0 || sequence <= self.last_sequence.0 {
            return Err(ReplayError::InvalidSequence {
                previous: self.last_sequence.0,
                supplied: sequence,
            });
        }
        let mut prepared = self.prepare(key, value).map_err(ReplayError::Admission)?;
        prepared.record.sequence = Sequence(sequence);
        Ok(prepared.commit())
    }
}

/// Recovery-only errors keep the volatile admission API unchanged.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplayError {
    /// Original sequence must be nonzero and strictly increasing.
    InvalidSequence { previous: u64, supplied: u64 },
    /// Recovered state does not fit the configured admission limits.
    Admission(Error),
}
impl fmt::Display for ReplayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "replay: {self:?}")
    }
}
impl std::error::Error for ReplayError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Admission(error) => Some(error),
            Self::InvalidSequence { .. } => None,
        }
    }
}

/// An admitted mutation holding exclusive access and its owned payload bytes.
/// No fallible logical admission remains at commit. Map-node allocator failure
/// retains the standard library abort/panic behavior, not a recoverable error.
#[must_use = "drop cancels the mutation; commit publishes it"]
#[derive(Debug)]
pub struct Prepared<'a> {
    store: &'a mut Store,
    key: Vec<u8>,
    record: VersionedValue,
    payload_bytes: usize,
}
impl Prepared<'_> {
    /// The authoritative sequence to encode in a WAL record.
    pub const fn sequence(&self) -> Sequence {
        self.record.sequence
    }
    /// Owned input key, retained until commit or cancellation.
    pub fn key(&self) -> &[u8] {
        &self.key
    }
    /// Owned input value; None denotes deletion.
    pub fn value(&self) -> Option<&[u8]> {
        match &self.record.state {
            ValueState::Present(v) => Some(v),
            ValueState::Tombstone => None,
        }
    }
    /// Publish the admitted version and advance the sequence exactly once.
    pub fn commit(self) -> Sequence {
        let sequence = self.record.sequence;
        self.store.records.insert(self.key, self.record);
        self.store.payload_bytes = self.payload_bytes;
        self.store.last_sequence = sequence;
        sequence
    }
}

fn entry_charge(key: usize, value: usize) -> Result<usize, Error> {
    key.checked_add(value)
        .and_then(|n| n.checked_add(RECORD_CHARGE_BYTES))
        .ok_or(Error::AccountingOverflow)
}

fn projected_payload(current: usize, old: usize, new: usize) -> Result<usize, Error> {
    current
        .checked_sub(old)
        .and_then(|n| n.checked_add(new))
        .ok_or(Error::AccountingOverflow)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exhaustion_is_a_definite_rejection_and_reads_still_work() {
        let mut store = Store::new(Limits {
            max_key_bytes: 8,
            max_value_bytes: 8,
            max_payload_bytes: 128,
            max_entries: 4,
        });
        // Private fixture: no arbitrary-sequence insertion API is exposed.
        store.last_sequence = Sequence(u64::MAX - 1);
        assert_eq!(store.put(b"a", b"v").unwrap().as_u64(), u64::MAX);
        let usage = store.usage();
        assert_eq!(store.delete(b"a"), Err(Error::SequenceExhausted));
        assert_eq!(store.put(b"b", b"x"), Err(Error::SequenceExhausted));
        assert_eq!(store.get(b"a"), Ok(Some(b"v".to_vec())));
        assert_eq!(store.usage(), usage);
        assert_eq!(store.last_sequence().as_u64(), u64::MAX);
    }

    #[test]
    fn accounting_is_checked_without_allocating_huge_buffers() {
        assert_eq!(
            projected_payload(usize::MAX, 0, 1),
            Err(Error::AccountingOverflow)
        );
        assert_eq!(projected_payload(0, 1, 0), Err(Error::AccountingOverflow));
        assert_eq!(projected_payload(usize::MAX, usize::MAX, 3), Ok(3));
        assert_eq!(entry_charge(usize::MAX, 0), Err(Error::AccountingOverflow));
        assert_eq!(entry_charge(usize::MAX - 16, 0), Ok(usize::MAX));
    }
}
