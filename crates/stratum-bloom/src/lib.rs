//! Split-block Bloom filter with a retained scalar oracle and checked AVX2 dispatch.
//! Hash v1 and salts are persistent format data.
mod probe;
pub use probe::{Probe, ProbeKind};
#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[allow(unsafe_code)]
mod simd;
use std::fmt;
use stratum_format::crc32;

/// Maximum filter payload: 16 MiB.
pub const MAX_BLOCKS: usize = 524_288;
/// Maximum accepted sizing count.
pub const MAX_KEYS: u64 = MAX_BLOCKS as u64 * 256 / 12;
/// Header plus final checksum.
pub const OVERHEAD: usize = 56;
/// Fixed odd lane multipliers; changing these requires a new format version.
pub const SALTS: [u32; 8] = [
    0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31,
];

/// Structured admission and disk errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Limit,
    Length,
    Checksum,
    Version,
    Salts,
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "bloom: {self:?}")
    }
}
impl std::error::Error for Error {}

/// FNV-1a-64 followed by the MurmurHash3 64-bit finalizer (hash version 1).
/// This deterministic noncryptographic hash is not a denial-of-service defense.
pub fn hash(key: &[u8]) -> u64 {
    let mut h = 0xcbf29ce484222325u64;
    for &b in key {
        h = (h ^ u64::from(b)).wrapping_mul(0x100000001b3);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51afd7ed558ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ceb9fe1a85ec53);
    h ^ (h >> 33)
}
/// Scalar masks retained as the SIMD equivalence oracle.
pub fn masks(h: u64) -> [u32; 8] {
    SALTS.map(|salt| 1u32 << ((h as u32).wrapping_mul(salt) >> 27))
}
/// Owned bounded filter; repeated insertion is idempotent and does not resize.
#[derive(Clone, Debug)]
pub struct Filter {
    blocks: Vec<[u32; 8]>,
}
impl Filter {
    /// Size at 12 bits per declared key, rounded up to full blocks (minimum one).
    /// # Errors
    /// Rejects counts above MAX_KEYS before allocation.
    pub fn new(keys: u64) -> Result<Self, Error> {
        if keys > MAX_KEYS {
            return Err(Error::Limit);
        }
        let n = (keys * 12).div_ceil(256).max(1) as usize;
        Ok(Self {
            blocks: vec![[0; 8]; n],
        })
    }
    fn index(&self, h: u64) -> usize {
        (((h >> 32) * self.blocks.len() as u64) >> 32) as usize
    }
    /// Monotone scalar insertion of a precomputed hash.
    pub fn insert_hash(&mut self, h: u64) {
        let i = self.index(h);
        for (lane, mask) in self.blocks[i].iter_mut().zip(masks(h)) {
            *lane |= mask;
        }
    }
    /// Insert any binary key, including the empty key and tombstone keys.
    pub fn insert(&mut self, key: &[u8]) {
        self.insert_hash(hash(key));
    }
    /// False means definitely absent after verified construction; true means maybe.
    pub fn contains_hash(&self, h: u64) -> bool {
        self.blocks[self.index(h)]
            .iter()
            .zip(masks(h))
            .all(|(lane, mask)| lane & mask != 0)
    }
    /// Hash and probe using the scalar oracle.
    pub fn contains(&self, key: &[u8]) -> bool {
        self.contains_hash(hash(key))
    }
    /// Probe a precomputed hash using an explicitly selected safe backend.
    pub fn contains_hash_with(&self, h: u64, probe: Probe) -> bool {
        probe.words(&self.blocks[self.index(h)], h)
    }
    /// Hash and probe with the same hash v1 used by the scalar oracle.
    pub fn contains_with(&self, key: &[u8], probe: Probe) -> bool {
        self.contains_hash_with(hash(key), probe)
    }
    /// Allocated logical block count.
    pub fn block_count(&self) -> usize {
        self.blocks.len()
    }
    /// Serialized size including protected header and CRC.
    pub fn encoded_len(&self) -> usize {
        OVERHEAD + self.blocks.len() * 32
    }
    /// Encode portable little-endian format v1.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.encoded_len());
        out.extend_from_slice(b"STRABLM\0");
        for n in [1, 1, self.blocks.len() as u32] {
            out.extend_from_slice(&n.to_le_bytes());
        }
        for salt in SALTS {
            out.extend_from_slice(&salt.to_le_bytes());
        }
        for block in &self.blocks {
            for lane in block {
                out.extend_from_slice(&lane.to_le_bytes());
            }
        }
        out.extend_from_slice(&crc32(&out).to_le_bytes());
        out
    }
    /// Decode with bounded exact lengths and integrity checks before allocation.
    /// # Errors
    /// Unknown format/hash/salts, lengths, counts and checksum failures are errors.
    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        if bytes.len() < OVERHEAD || bytes.len() > OVERHEAD + MAX_BLOCKS * 32 {
            return Err(Error::Length);
        }
        let word =
            |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().expect("bounded word"));
        if crc32(&bytes[..bytes.len() - 4]) != word(bytes.len() - 4) {
            return Err(Error::Checksum);
        }
        if &bytes[..8] != b"STRABLM\0" || word(8) != 1 || word(12) != 1 {
            return Err(Error::Version);
        }
        if SALTS
            .iter()
            .enumerate()
            .any(|(i, s)| word(20 + i * 4) != *s)
        {
            return Err(Error::Salts);
        }
        let count = word(16) as usize;
        if count == 0 || count > MAX_BLOCKS {
            return Err(Error::Limit);
        }
        if bytes.len() != OVERHEAD + count * 32 {
            return Err(Error::Length);
        }
        let blocks = (0..count)
            .map(|b| std::array::from_fn(|lane| word(52 + b * 32 + lane * 4)))
            .collect();
        Ok(Self { blocks })
    }
}
