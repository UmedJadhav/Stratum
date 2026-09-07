//! Narrow unsafe AVX2 SIMD probe module with runtime dispatch and scalar fallback.
#[cfg(target_arch = "x86")]
use std::arch::x86::*;
#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::*;

/// Private field prevents constructing a capability without runtime detection.
#[derive(Clone, Copy, Debug)]
pub(super) struct Avx2(());
impl Avx2 {
    pub(super) fn detect() -> Option<Self> {
        std::is_x86_feature_detected!("avx2").then_some(Self(()))
    }
    pub(super) fn words(self, block: &[u32; 8], h: u64) -> bool {
        // SAFETY: token proves AVX2; array owns 32 initialized readable bytes
        // for the complete call. loadu needs no vector alignment.
        unsafe { probe(block.as_ptr().cast(), h) }
    }
    pub(super) fn bytes(self, block: &[u8; 32], h: u64) -> bool {
        // SAFETY: token proves AVX2; array borrow proves 32 readable bytes.
        // x86 is little endian, so serialized lanes have native lane order.
        unsafe { probe(block.as_ptr().cast(), h) }
    }
}

/// # Safety
/// Caller must execute on an AVX2-capable CPU/OS.
#[target_feature(enable = "avx2")]
unsafe fn vector_masks(h: u64) -> __m256i {
    let x = _mm256_set1_epi32(h as u32 as i32);
    // SAFETY: SALTS is a live initialized 32-byte static array; loadu does
    // not require __m256i alignment. The function requires AVX2.
    let salts = unsafe { _mm256_loadu_si256(crate::SALTS.as_ptr().cast()) };
    let product = _mm256_mullo_epi32(x, salts);
    let shifts = _mm256_srli_epi32::<27>(product);
    _mm256_sllv_epi32(_mm256_set1_epi32(1), shifts)
}

/// # Safety
/// AVX2 must be available; block must remain readable for 32 initialized bytes
/// throughout this call. No alignment beyond a valid byte pointer is required.
#[target_feature(enable = "avx2")]
unsafe fn probe(block: *const __m256i, h: u64) -> bool {
    // SAFETY: caller establishes AVX2 and the complete 32-byte read extent.
    let lanes = unsafe { _mm256_loadu_si256(block) };
    // SAFETY: this function has the same AVX2 precondition as vector_masks.
    let masks = unsafe { vector_masks(h) };
    let present = _mm256_and_si256(lanes, masks);
    let equal = _mm256_cmpeq_epi32(present, masks);
    _mm256_movemask_epi8(equal) == -1
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn vector_masks_match_all_lanes() {
        let Some(_capability) = Avx2::detect() else {
            eprintln!("AVX2_UNAVAILABLE: vector mask test not exercised");
            assert!(std::env::var_os("STRATUM_REQUIRE_AVX2").is_none());
            return;
        };
        let mut state = 0xdeadbeef12345678u64;
        for i in 0..200_000u64 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let h = match i {
                0 => 0,
                1 => u64::MAX,
                2 => 0x8000000080000000,
                _ => state,
            };
            let mut actual = [0u32; 8];
            // SAFETY: capability established AVX2; actual provides 32 writable
            // initialized bytes. storeu requires no vector alignment.
            unsafe {
                let vector = vector_masks(h);
                _mm256_storeu_si256(actual.as_mut_ptr().cast(), vector);
            }
            assert_eq!(actual, crate::masks(h), "hash={h:#018x}");
        }
        eprintln!("AVX2_EXERCISED: 200000 exact eight-lane mask comparisons");
    }
}
