use stratum_bloom::{Error, Filter, Probe, ProbeKind, SALTS, hash, masks};

fn selections() -> Vec<Probe> {
    let mut paths = vec![Probe::scalar(), Probe::auto()];
    if let Some(avx2) = Probe::avx2() {
        assert_eq!(avx2.kind(), ProbeKind::Avx2);
        paths.push(avx2);
        eprintln!("AVX2_EXERCISED: explicit path included");
    } else {
        eprintln!("AVX2_UNAVAILABLE: scalar fallback exercised; no native vector claim");
        assert!(std::env::var_os("STRATUM_REQUIRE_AVX2").is_none());
        assert_eq!(Probe::auto().kind(), ProbeKind::Scalar);
    }
    paths
}
fn next(s: &mut u64) -> u64 {
    *s ^= *s << 13;
    *s ^= *s >> 7;
    *s ^= *s << 17;
    *s
}
#[test]
fn same_hash_block_answers_and_unchanged_bytes() {
    let paths = selections();
    let mut comparisons = 0;
    for n in [0, 1, 22, 1000, 10000] {
        let mut f = Filter::new(n).unwrap();
        let mut inserted = Vec::new();
        let mut state = 0xdeadbeef;
        for _ in 0..n {
            let h = next(&mut state);
            inserted.push(h);
            f.insert_hash(h);
        }
        let before = f.encode();
        for h in inserted
            .iter()
            .copied()
            .chain((0..100_000).map(|_| next(&mut state)))
            .chain([0, u64::MAX, 0x8000000000000000, 0x80000000, 0xffffffff])
        {
            let expected = f.contains_hash(h);
            let index = (((h >> 32) * f.block_count() as u64) >> 32) as usize;
            for &p in &paths {
                assert_eq!(f.contains_hash_with(h, p), expected, "h={h:#x} n={n}");
                assert_eq!(
                    p.block_bytes(&before[52 + index * 32..84 + index * 32], h),
                    Ok(expected)
                );
                comparisons += 1;
            }
        }
        for h in inserted {
            for &p in &paths {
                assert!(f.contains_hash_with(h, p), "false negative h={h:#x}");
            }
        }
        assert_eq!(f.encode(), before);
        assert_eq!(Filter::decode(&before).unwrap().encode(), before);
    }
    eprintln!("same_hash_block_comparisons={comparisons} false_negatives=0 byte_changes=0");
}
#[test]
fn inserted_absent_keys_and_unaligned_complete_filter() {
    let paths = selections();
    let mut f = Filter::new(10000).unwrap();
    for i in 0u64..10000 {
        f.insert(&(i * 2).to_be_bytes());
    }
    let encoded = f.encode();
    let mut buf = vec![0; encoded.len() + 64];
    for offset in 0..64 {
        buf[offset..offset + encoded.len()].copy_from_slice(&encoded);
        let decoded = Filter::decode(&buf[offset..offset + encoded.len()]).unwrap();
        for i in 0u64..20000 {
            let key = i.to_be_bytes();
            for &p in &paths {
                assert_eq!(decoded.contains_with(&key, p), f.contains(&key));
                if i % 2 == 0 {
                    assert!(decoded.contains_with(&key, p));
                }
            }
        }
    }
}
#[test]
fn unaligned_all_lanes_overflow_and_negative_control() {
    let paths = selections();
    let mut state = 42;
    let mut comparisons = 0;
    let mut wrong_shift_detected = None;
    // An offset sweep covers every actual address modulo64, including split
    // cache-line loads. The tail case ends exactly at the allocation's end.
    for offset in 0..64 {
        let mut bytes = vec![0; offset + 32];
        for i in 0..2000 {
            let h = if i == 0 { u64::MAX } else { next(&mut state) };
            let expected = masks(h);
            for (lane, mask) in expected.iter().enumerate() {
                bytes[offset + lane * 4..offset + lane * 4 + 4]
                    .copy_from_slice(&mask.to_le_bytes());
            }
            for &p in &paths {
                assert_eq!(p.block_bytes(&bytes[offset..], h), Ok(true));
                for lane in 0..8 {
                    bytes[offset + lane * 4..offset + lane * 4 + 4].fill(0);
                    assert_eq!(
                        p.block_bytes(&bytes[offset..], h),
                        Ok(false),
                        "lane={lane} h={h:#x}"
                    );
                    bytes[offset + lane * 4..offset + lane * 4 + 4]
                        .copy_from_slice(&expected[lane].to_le_bytes());
                    comparisons += 1;
                }
            }
            let wrong = SALTS.map(|s| 1u32 << ((h as u32).wrapping_mul(s) >> 28));
            if !expected.iter().zip(wrong).all(|(a, b)| a & b != 0) {
                wrong_shift_detected.get_or_insert((h, expected, wrong));
            }
        }
    }
    let (h, correct, wrong) = wrong_shift_detected.expect("oracle must detect shift27->28 mutant");
    eprintln!("negative_control hash={h:#018x} correct={correct:08x?} wrong={wrong:08x?}");
    eprintln!("unaligned_lane_comparisons={comparisons} offsets=64");
    for p in paths {
        for n in [0, 1, 31, 33, 64] {
            assert_eq!(p.block_bytes(&vec![0; n], hash(b"a")), Err(Error::Length));
        }
    }
}
