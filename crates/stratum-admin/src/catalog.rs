//! Read-only catalog decoder; mirrors the documented engine catalog1/2 contract.
use crate::{Error, Result, invalid};
use std::collections::BTreeSet;
use stratum_format::RecordRef;

#[derive(Debug, Default)]
pub(crate) struct Catalog {
    pub revision: u64,
    pub next: u64,
    pub floor: u64,
    pub version: u64,
    pub wals: Vec<u64>,
    pub tables: Vec<u64>,
}
impl Catalog {
    pub fn apply(&mut self, record: RecordRef<'_>) -> Result<()> {
        if record.key != b"catalog" {
            return invalid("CATALOG", "unexpected record key");
        }
        let bytes = record.value.ok_or_else(|| Error::Invalid {
            file: "CATALOG".into(),
            detail: "catalog tombstone".into(),
        })?;
        if bytes.len() < 40 || !bytes.len().is_multiple_of(8) {
            return invalid("CATALOG", "invalid value length");
        }
        let nums: Vec<u64> = bytes
            .as_chunks::<8>()
            .0
            .iter()
            .map(|n| u64::from_le_bytes(*n))
            .collect();
        let (version, next, floor, nw, nt) = (nums[0], nums[1], nums[2], nums[3], nums[4]);
        if !matches!(version, 1 | 2)
            || nw > 2
            || nt > 4096
            || nw + nt > 4096
            || (nw == 0 && nt != 0)
        {
            return invalid("CATALOG", "unsupported version or invalid counts");
        }
        let (nw, nt) = (nw as usize, nt as usize);
        if nums.len() != 5 + nw + nt * if version == 2 { 2 } else { 1 } {
            return invalid("CATALOG", "count/length mismatch");
        }
        let mut ids = BTreeSet::new();
        if next == 0
            || nums[5..5 + nw + nt]
                .iter()
                .any(|&id| id == 0 || id >= next || !ids.insert(id))
        {
            return invalid("CATALOG", "invalid/duplicate file IDs");
        }
        let wals = &nums[5..5 + nw];
        let tables = &nums[5 + nw..5 + nw + nt];
        if !wals.windows(2).all(|p| p[0] < p[1]) || !tables.windows(2).all(|p| p[0] < p[1]) {
            return invalid("CATALOG", "unordered file IDs");
        }
        if version == 2 {
            let levels = &nums[5 + nw + nt..];
            if levels.iter().any(|&v| v > 1) || levels.iter().filter(|&&v| v == 1).count() > 1 {
                return invalid("CATALOG", "unsupported levels");
            }
        }
        if self.revision.checked_add(1) != Some(record.sequence)
            || next < self.next
            || floor < self.floor
            || version < self.version
            || (!self.wals.is_empty() && wals.is_empty())
        {
            return invalid("CATALOG", "regressing history");
        }
        *self = Self {
            revision: record.sequence,
            next,
            floor,
            version,
            wals: wals.to_vec(),
            tables: tables.to_vec(),
        };
        Ok(())
    }
}
