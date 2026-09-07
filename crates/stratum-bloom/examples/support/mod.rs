use std::hint::black_box;
use stratum_bloom::Probe;
pub fn paths() -> Vec<Probe> {
    let mut paths = vec![Probe::scalar()];
    if let Some(avx2) = Probe::avx2() {
        paths.push(avx2);
    } else {
        println!(
            "AVX2_UNAVAILABLE: auto={:?}; no scalar/AVX2 speed ratio",
            Probe::auto().kind()
        );
        assert!(
            !std::env::args().any(|a| a == "--require-avx2"),
            "native AVX2 required"
        );
        paths.push(Probe::auto());
    }
    paths
}
pub fn pressure(bytes: &mut [u8]) {
    for byte in bytes.iter_mut().step_by(64) {
        *byte = byte.wrapping_add(1);
    }
    black_box(bytes);
}
pub fn number(name: &str, default: usize, max: usize) -> usize {
    let n = std::env::var(name).map_or(default, |v| v.parse().expect("positive integer"));
    assert!(n > 0 && n <= max, "{name} outside bounds");
    n
}
