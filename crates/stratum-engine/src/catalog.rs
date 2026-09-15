//! Append-only full-version edits, nested inside the checked record-v1 frame.
use crate::{Error, Result};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use stratum_format::{Codec, Decode, HEADER_BYTES, RecordRef};
pub(crate) const MAX_FILES: usize = 4096;
pub(crate) const MAX_CATALOG_BYTES: u64 = 64 * 1024 * 1024;
#[derive(Clone, Debug, Default)]
pub(crate) struct State {
    pub revision: u64,
    pub next: u64,
    pub floor: u64,
    pub wals: Vec<u64>,
    pub tables: Vec<u64>,
    pub levels: Vec<u64>,
    pub version: u64,
}
impl State {
    fn encode(&self) -> Result<Vec<u8>> {
        if self.wals.len() + self.tables.len() > MAX_FILES {
            return Err(Error::Limit("catalog files"));
        }
        let mut value = Vec::new();
        for n in [
            self.version.max(1),
            self.next,
            self.floor,
            self.wals.len() as u64,
            self.tables.len() as u64,
        ] {
            value.extend(n.to_le_bytes());
        }
        for n in self.wals.iter().chain(&self.tables) {
            value.extend(n.to_le_bytes());
        }
        if self.version == 2 {
            if self.levels.len() != self.tables.len()
                || self.levels.iter().any(|&l| l > 1)
                || self.levels.iter().filter(|&&l| l == 1).count() > 1
            {
                return Err(Error::Corrupt("catalog levels"));
            }
            for level in &self.levels {
                value.extend(level.to_le_bytes());
            }
        }
        Codec::default()
            .encode(RecordRef {
                sequence: self.revision,
                key: b"catalog",
                value: Some(&value),
            })
            .map_err(|_| Error::Corrupt("catalog encoding"))
    }
    fn decode(revision: u64, bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 40 || !bytes.len().is_multiple_of(8) {
            return Err(Error::Corrupt("catalog length"));
        }
        let nums: Vec<u64> = bytes
            .as_chunks::<8>()
            .0
            .iter()
            .map(|b| u64::from_le_bytes(*b))
            .collect();
        let nw = usize::try_from(nums[3]).map_err(|_| Error::Corrupt("WAL count"))?;
        let nt = usize::try_from(nums[4]).map_err(|_| Error::Corrupt("table count"))?;
        if !matches!(nums[0], 1 | 2)
            || nw > 2
            || (nw == 0 && nt != 0)
            || nt > MAX_FILES
            || nw + nt > MAX_FILES
            || nums.len() != 5 + nw + nt * if nums[0] == 2 { 2 } else { 1 }
        {
            return Err(Error::Corrupt("catalog fields"));
        }
        let mut ids = std::collections::BTreeSet::new();
        if nums[1] == 0
            || nums[5..5 + nw + nt]
                .iter()
                .any(|&n| n == 0 || n >= nums[1] || !ids.insert(n))
        {
            return Err(Error::Corrupt("catalog IDs"));
        }
        if !nums[5..5 + nw].windows(2).all(|p| p[0] < p[1])
            || !nums[5 + nw..5 + nw + nt].windows(2).all(|p| p[0] < p[1])
        {
            return Err(Error::Corrupt("catalog order"));
        }
        let levels = if nums[0] == 2 {
            nums[5 + nw + nt..].to_vec()
        } else {
            vec![0; nt]
        };
        if levels.iter().any(|&l| l > 1) || levels.iter().filter(|&&l| l == 1).count() > 1 {
            return Err(Error::Corrupt("catalog level"));
        }
        Ok(Self {
            version: nums[0],
            levels,
            revision,
            next: nums[1],
            floor: nums[2],
            wals: nums[5..5 + nw].to_vec(),
            tables: nums[5 + nw..5 + nw + nt].to_vec(),
        })
    }
}
pub(crate) fn recover(file: &mut File) -> Result<State> {
    if file.metadata()?.len() > MAX_CATALOG_BYTES {
        return Err(Error::Limit("catalog bytes"));
    }
    file.seek(SeekFrom::Start(0))?;
    let mut state = State {
        next: 1,
        ..State::default()
    };
    let mut valid = 0;
    loop {
        let mut frame = vec![0; HEADER_BYTES];
        if fill(file, &mut frame)? < HEADER_BYTES {
            break;
        }
        let needed = match Codec::default().decode(&frame) {
            Decode::Incomplete { needed } => needed,
            _ => return Err(Error::Corrupt("catalog header")),
        };
        if needed > 40 + 16 * MAX_FILES + 128 {
            return Err(Error::Corrupt("catalog frame bound"));
        }
        frame.resize(needed, 0);
        if fill(file, &mut frame[HEADER_BYTES..])? < needed - HEADER_BYTES {
            break;
        }
        match Codec::default().decode(&frame) {
            Decode::Complete { record, .. } if record.key == b"catalog" => {
                let next = State::decode(
                    record.sequence,
                    record.value.ok_or(Error::Corrupt("catalog tombstone"))?,
                )?;
                if next.revision != state.revision + 1
                    || next.next < state.next
                    || next.floor < state.floor
                    || next.version < state.version
                    || (!state.wals.is_empty() && next.wals.is_empty())
                {
                    return Err(Error::Corrupt("catalog regression"));
                }
                state = next;
            }
            _ => return Err(Error::Corrupt("catalog frame")),
        }
        valid += needed as u64;
    }
    file.set_len(valid)?;
    file.sync_all()?;
    file.seek(SeekFrom::Start(valid))?;
    Ok(state)
}
fn fill(file: &mut File, bytes: &mut [u8]) -> std::io::Result<usize> {
    let mut n = 0;
    while n < bytes.len() {
        match file.read(&mut bytes[n..]) {
            Ok(0) => break,
            Ok(k) => n += k,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(n)
}
pub(crate) fn append(
    file: &mut File,
    state: &mut State,
    fault: Option<crate::Fault>,
) -> Result<()> {
    state.revision = state
        .revision
        .checked_add(1)
        .ok_or(Error::Limit("catalog revision"))?;
    let frame = state.encode()?;
    if file.metadata()?.len() + frame.len() as u64 > MAX_CATALOG_BYTES {
        return Err(Error::Limit("catalog bytes; maintenance required"));
    }
    if fault == Some(crate::Fault::CatalogWrite) {
        file.write_all(&frame[..frame.len() / 2])?;
        return Err(Error::Io(std::io::Error::other(
            "injected catalog write failure",
        )));
    }
    file.write_all(&frame)?;
    if fault == Some(crate::Fault::CatalogSync) {
        return Err(Error::Io(std::io::Error::other(
            "injected catalog sync failure",
        )));
    }
    file.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn payload(nums: &[u64]) -> Vec<u8> {
        nums.iter().flat_map(|n| n.to_le_bytes()).collect()
    }
    #[test]
    fn bounded_structural_validation() {
        assert!(State::decode(1, &payload(&[1, 5, 3, 1, 1, 2, 4])).is_ok());
        for nums in [
            vec![2, 5, 3, 1, 1, 2, 4],
            vec![1, 5, 3, 3, 0, 1, 2, 3],
            vec![1, 5, 3, u64::MAX, 0],
            vec![1, 5, 3, 1, 1, 2, 2],
            vec![1, 5, 3, 1, 1, 0, 4],
            vec![1, 5, 3, 1, 1, 2, 5],
            vec![1, 5, 3, 2, 0, 3, 2],
            vec![1, 5, 3, 0, 1, 2],
        ] {
            assert!(State::decode(1, &payload(&nums)).is_err(), "{nums:?}");
        }
        assert!(State::decode(1, &[0; 39]).is_err());
    }
    #[test]
    fn encoding_preserves_exact_revision_and_sequence_floor() {
        let state = State {
            revision: 12,
            next: 99,
            floor: u64::MAX,
            wals: vec![9],
            tables: vec![1, 3, 5],
            levels: vec![0; 3],
            version: 1,
        };
        let encoded = state.encode().unwrap();
        let Decode::Complete { record, .. } = Codec::default().decode(&encoded) else {
            panic!("frame");
        };
        let recovered = State::decode(record.sequence, record.value.unwrap()).unwrap();
        assert_eq!(recovered.floor, u64::MAX);
        assert_eq!(recovered.revision, 12);
        assert_eq!(recovered.tables, vec![1, 3, 5]);
        let mut state = state;
        state.tables = vec![1; MAX_FILES];
        assert!(state.encode().is_err());
    }
}

#[cfg(test)]
mod independent_fixture {
    use super::*;
    #[test]
    fn python_fixture_matches_rust_bytes() {
        let hex = include_str!("../tests/fixtures/catalog-v1.hex").trim();
        let bytes: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
        let state = State {
            revision: 1,
            next: 9,
            floor: 100,
            wals: vec![6, 8],
            tables: vec![3, 5],
            levels: vec![0; 2],
            version: 1,
        };
        assert_eq!(state.encode().unwrap(), bytes);
    }
}

#[cfg(test)]
mod catalog_v2_tests {
    use super::*;
    #[test]
    fn v2_independent_fixture_and_level_validation() {
        let hex = include_str!("../tests/fixtures/catalog-v2.hex").trim();
        let bytes: Vec<_> = (0..hex.len())
            .step_by(2)
            .map(|n| u8::from_str_radix(&hex[n..n + 2], 16).unwrap())
            .collect();
        let state = State {
            revision: 1,
            next: 9,
            floor: 100,
            wals: vec![6, 8],
            tables: vec![3, 5],
            levels: vec![0, 1],
            version: 2,
        };
        assert_eq!(state.encode().unwrap(), bytes);
        let Decode::Complete { record, .. } = Codec::default().decode(&bytes) else {
            panic!("fixture");
        };
        let value = record.value.unwrap();
        let recovered = State::decode(record.sequence, value).unwrap();
        assert_eq!(recovered.levels, [0, 1]);
        for level in [2, u64::MAX] {
            let mut bad = value.to_vec();
            let n = bad.len();
            bad[n - 8..].copy_from_slice(&level.to_le_bytes());
            assert!(State::decode(1, &bad).is_err());
        }
        let mut bad = value.to_vec();
        let n = bad.len();
        bad[n - 16..n - 8].copy_from_slice(&1u64.to_le_bytes());
        assert!(State::decode(1, &bad).is_err());
        for n in 0..value.len() {
            assert!(State::decode(1, &value[..n]).is_err());
        }
    }
}
