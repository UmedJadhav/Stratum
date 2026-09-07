use crate::{Error, masks};

/// Actual selected backend, suitable for explicit qualification output.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProbeKind {
    Scalar,
    Avx2,
}

/// Safe, reusable dispatch selection. Construction checks CPU support once.
#[derive(Clone, Copy, Debug)]
pub struct Probe {
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    avx2: Option<crate::simd::Avx2>,
}
impl Probe {
    /// Always select the portable scalar oracle, even on AVX2 machines.
    pub fn scalar() -> Self {
        Self {
            #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
            avx2: None,
        }
    }
    /// Select AVX2 when available, otherwise scalar.
    pub fn auto() -> Self {
        Self::avx2().unwrap_or_else(Self::scalar)
    }
    /// Explicit AVX2 selection; None means the backend is unavailable.
    pub fn avx2() -> Option<Self> {
        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        {
            crate::simd::Avx2::detect().map(|avx2| Self { avx2: Some(avx2) })
        }
        #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
        {
            None
        }
    }
    /// Backend actually executed by this selection.
    pub fn kind(self) -> ProbeKind {
        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        if self.avx2.is_some() {
            return ProbeKind::Avx2;
        }
        ProbeKind::Scalar
    }
    pub(crate) fn words(self, block: &[u32; 8], h: u64) -> bool {
        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        if let Some(avx2) = self.avx2 {
            return avx2.words(block, h);
        }
        block
            .iter()
            .zip(masks(h))
            .all(|(lane, mask)| lane & mask != 0)
    }
    /// Probe one raw little-endian block, allowing arbitrary byte alignment.
    /// This does not validate a complete filter or establish membership trust.
    /// # Errors
    /// Returns Error::Length unless the input is exactly 32 bytes.
    pub fn block_bytes(self, bytes: &[u8], h: u64) -> Result<bool, Error> {
        let block: &[u8; 32] = bytes.try_into().map_err(|_| Error::Length)?;
        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        if let Some(avx2) = self.avx2 {
            return Ok(avx2.bytes(block, h));
        }
        let words = std::array::from_fn(|i| {
            u32::from_le_bytes(block[i * 4..i * 4 + 4].try_into().expect("bounded lane"))
        });
        Ok(self.words(&words, h))
    }
}
