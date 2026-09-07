use stratum_bloom::{Error, Filter, MAX_KEYS, hash, masks};
use stratum_format::crc32;

#[test]
fn empty_one_many_random_sequential_duplicate_set_oracle() {
    for n in [0, 1, 21, 22, 1000, 10000] {
        for seed in [1u64, 424242, 0xdeadbeef] {
            let mut filter = Filter::new(n).unwrap();
            let mut oracle = std::collections::BTreeSet::new();
            let mut random = seed;
            for i in 0..n {
                random ^= random << 13;
                random ^= random >> 7;
                random ^= random << 17;
                let key = if seed == 1 {
                    i.to_le_bytes()
                } else {
                    random.to_le_bytes()
                };
                oracle.insert(key);
                filter.insert(&key);
                filter.insert(&key);
            }
            let decoded = Filter::decode(&filter.encode()).unwrap();
            for key in oracle {
                assert!(decoded.contains(&key));
            }
            assert_eq!(filter.block_count(), (n * 12).div_ceil(256).max(1) as usize);
            if n == 0 {
                assert!(!filter.contains(b""));
            }
        }
    }
    let mut empty_key = Filter::new(1).unwrap();
    empty_key.insert(b"");
    assert!(empty_key.contains(b""));
    assert!(matches!(Filter::new(MAX_KEYS + 1), Err(Error::Limit)));
    assert!(matches!(Filter::new(u64::MAX), Err(Error::Limit)));
    assert_eq!(
        masks(hash(b"a"))
            .iter()
            .map(|m| m.count_ones())
            .sum::<u32>(),
        8
    );
}
#[test]
fn independent_golden_and_corrupt_metadata() {
    let raw = include_str!("fixtures/filter-v1.hex").trim();
    let bytes: Vec<u8> = (0..raw.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&raw[i..i + 2], 16).unwrap())
        .collect();
    let mut f = Filter::new(3).unwrap();
    for key in [b"".as_slice(), b"a", b"aa"] {
        f.insert(key);
    }
    assert_eq!(f.encode(), bytes);
    for end in 0..bytes.len() {
        assert!(Filter::decode(&bytes[..end]).is_err());
    }
    for i in 0..bytes.len() {
        let mut bad = bytes.clone();
        bad[i] ^= 1;
        assert!(Filter::decode(&bad).is_err());
    }
    for (at, value, expected) in [
        (8, 2, Error::Version),
        (12, 2, Error::Version),
        (16, 0, Error::Limit),
        (16, u32::MAX, Error::Limit),
        (16, 2, Error::Length),
        (20, 0, Error::Salts),
    ] {
        let mut bad = bytes.clone();
        bad[at..at + 4].copy_from_slice(&value.to_le_bytes());
        let end = bad.len() - 4;
        let crc = crc32(&bad[..end]);
        bad[end..].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(Filter::decode(&bad).unwrap_err(), expected);
    }
}

#[test]
fn maximum_sizing_and_rounding_boundaries() {
    let filter = Filter::new(MAX_KEYS).unwrap();
    assert_eq!(filter.block_count(), stratum_bloom::MAX_BLOCKS);
    assert_eq!(
        filter.encoded_len(),
        16 * 1024 * 1024 + stratum_bloom::OVERHEAD
    );
    assert_eq!(Filter::new(21).unwrap().block_count(), 1);
    assert_eq!(Filter::new(22).unwrap().block_count(), 2);
}
