//! Verification-only support shared by examples and integration tests.
//! Deliberately does not use BTreeMap or the store's precedence/accounting logic.

use stratum_storage::{Error, Limits, Store, ValueState};

pub const SEED: u64 = 424_242;
pub const OPERATIONS: usize = 10_000;
pub const KEYSPACE: u64 = 64;

pub fn lab_limits() -> Limits {
    Limits {
        max_key_bytes: 16,
        max_value_bytes: 256,
        max_payload_bytes: 32 * 1024,
        max_entries: 64,
    }
}

#[derive(Clone, Debug)]
pub enum Operation {
    Put(Vec<u8>, Vec<u8>),
    Get(Vec<u8>),
    Delete(Vec<u8>),
}

impl Operation {
    pub fn key(&self) -> &[u8] {
        match self {
            Self::Put(k, _) | Self::Get(k) | Self::Delete(k) => k,
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum Outcome {
    Mutation(Result<u64, Error>),
    Read(Result<Option<Vec<u8>>, Error>),
}

pub fn execute(store: &mut Store, op: &Operation) -> Outcome {
    match op {
        Operation::Put(k, v) => Outcome::Mutation(store.put(k, v).map(|s| s.as_u64())),
        Operation::Get(k) => Outcome::Read(store.get(k)),
        Operation::Delete(k) => Outcome::Mutation(store.delete(k).map(|s| s.as_u64())),
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Record {
    pub key: Vec<u8>,
    pub sequence: u64,
    pub value: Option<Vec<u8>>,
}

/// Append-only accepted history. None means a deletion event, not no event.
pub struct History {
    events: Vec<Record>,
    limits: Limits,
    payload: u128,
    entries: usize,
}

impl History {
    pub fn new(limits: Limits) -> Self {
        Self {
            events: Vec::new(),
            limits,
            payload: 0,
            entries: 0,
        }
    }

    fn latest(&self, key: &[u8]) -> Option<&Record> {
        // Choose the greatest sequence explicitly, independently of event order.
        self.events
            .iter()
            .filter(|r| r.key == key)
            .max_by_key(|r| r.sequence)
    }

    pub fn apply(&mut self, op: &Operation) -> Outcome {
        let key = op.key();
        if key.len() > self.limits.max_key_bytes {
            let error = Error::KeyTooLarge {
                actual: key.len(),
                limit: self.limits.max_key_bytes,
            };
            return match op {
                Operation::Get(_) => Outcome::Read(Err(error)),
                _ => Outcome::Mutation(Err(error)),
            };
        }
        if matches!(op, Operation::Get(_)) {
            return Outcome::Read(Ok(self.latest(key).and_then(|r| r.value.clone())));
        }
        let value = match op {
            Operation::Put(_, value) => Some(value),
            _ => None,
        };
        let value_len = value.map_or(0, Vec::len);
        if value_len > self.limits.max_value_bytes {
            return Outcome::Mutation(Err(Error::ValueTooLarge {
                actual: value_len,
                limit: self.limits.max_value_bytes,
            }));
        }
        let old = self.latest(key);
        let entries = self.entries + usize::from(old.is_none());
        if entries > self.limits.max_entries {
            return Outcome::Mutation(Err(Error::EntryLimit {
                required: entries,
                limit: self.limits.max_entries,
            }));
        }
        // Recompute whole old/new record contributions in a wider integer domain.
        let old_bytes = old.map_or(0, |r| {
            r.key.len() as u128 + r.value.as_ref().map_or(0, Vec::len) as u128 + 16
        });
        let payload = self.payload - old_bytes + key.len() as u128 + value_len as u128 + 16;
        if payload > usize::MAX as u128 {
            return Outcome::Mutation(Err(Error::AccountingOverflow));
        }
        if payload > self.limits.max_payload_bytes as u128 {
            return Outcome::Mutation(Err(Error::PayloadLimit {
                required: payload as usize,
                limit: self.limits.max_payload_bytes,
            }));
        }
        let Some(sequence) = self.events.last().map_or(0, |r| r.sequence).checked_add(1) else {
            return Outcome::Mutation(Err(Error::SequenceExhausted));
        };
        self.events.push(Record {
            key: key.to_vec(),
            sequence,
            value: value.cloned(),
        });
        self.entries = entries;
        self.payload = payload;
        Outcome::Mutation(Ok(sequence))
    }

    pub fn sorted(&self) -> Vec<Record> {
        let mut keys: Vec<_> = self.events.iter().map(|r| r.key.as_slice()).collect();
        keys.sort_unstable();
        keys.dedup();
        keys.into_iter()
            .map(|key| self.latest(key).unwrap().clone())
            .collect()
    }

    pub fn verify(&self, store: &Store) -> Result<(), String> {
        let expected = self.sorted();
        let actual: Vec<_> = store
            .iter()
            .map(|(key, r)| Record {
                key: key.to_vec(),
                sequence: r.sequence().as_u64(),
                value: match r.state() {
                    ValueState::Present(v) => Some(v.clone()),
                    ValueState::Tombstone => None,
                },
            })
            .collect();
        if actual != expected {
            return Err("final sorted records differ (keys withheld)".into());
        }
        let recomputed: usize = expected
            .iter()
            .map(|r| r.key.len() + r.value.as_ref().map_or(0, Vec::len) + 16)
            .sum();
        if store.usage().payload_bytes != recomputed
            || self.payload != recomputed as u128
            || store.usage().entries != expected.len()
        {
            return Err("final resource accounting differs".into());
        }
        if store.last_sequence().as_u64() != self.events.last().map_or(0, |r| r.sequence) {
            return Err("final sequence differs".into());
        }
        let visible: Vec<_> = expected
            .iter()
            .filter_map(|r| r.value.as_ref().map(|v| (r.key.as_slice(), v.as_slice())))
            .collect();
        if store.live_iter().collect::<Vec<_>>() != visible {
            return Err("final live iteration differs".into());
        }
        Ok(())
    }
}

/// SplitMix64: wrapping is intentional ONLY in this deterministic test PRNG.
struct Generator(u64);
impl Generator {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

/// Exactly 10,000 operations: 45% PUT, 35% GET, 20% DELETE, then seeded shuffle.
/// 64 candidate keys ensure repeated overwrites, deletes and missing-key reads.
pub fn workload(seed: u64) -> Vec<Operation> {
    let mut rng = Generator(seed);
    let mut ops = Vec::with_capacity(OPERATIONS);
    for index in 0..OPERATIONS {
        let id = if rng.next() % 5 < 4 {
            rng.next() % (KEYSPACE / 2)
        } else {
            KEYSPACE / 2 + rng.next() % (KEYSPACE / 2)
        };
        let mut key = match id {
            0 => vec![],
            1 => b"a".to_vec(),
            2 => b"a\0".to_vec(),
            _ => {
                let mut k = vec![0; 16];
                k[..8].copy_from_slice(&id.to_be_bytes());
                k[15] = 0xff;
                k
            }
        };
        if index % 997 == 0 {
            key = vec![0xff; 17];
        }
        let op = if index < 4500 {
            let size = if index % 991 == 0 {
                257
            } else {
                (rng.next() % 257) as usize
            };
            let value = (0..size).map(|_| rng.next() as u8).collect();
            Operation::Put(key, value)
        } else if index < 8000 {
            Operation::Get(key)
        } else {
            Operation::Delete(key)
        };
        ops.push(op);
    }
    for i in (1..ops.len()).rev() {
        let j = (rng.next() % (i as u64 + 1)) as usize;
        ops.swap(i, j);
    }
    ops
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oracle_selects_greatest_sequence_even_if_history_order_changes() {
        let mut history = History::new(lab_limits());
        history.events = vec![
            Record {
                key: b"a".to_vec(),
                sequence: 9,
                value: None,
            },
            Record {
                key: b"a".to_vec(),
                sequence: 2,
                value: Some(b"old".to_vec()),
            },
        ];
        assert_eq!(
            history.apply(&Operation::Get(b"a".to_vec())),
            Outcome::Read(Ok(None))
        );
    }
}
