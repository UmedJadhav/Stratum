use stratum_format::{
    Codec, Decode, Error, Field, HEADER_BYTES, Limits, MAX_KEY_BYTES, MAX_RECORD_BYTES,
    MAX_VALUE_BYTES, OVERHEAD_BYTES, RecordRef, crc32,
};

fn record<'a>(sequence: u64, key: &'a [u8], value: Option<&'a [u8]>) -> RecordRef<'a> {
    RecordRef {
        sequence,
        key,
        value,
    }
}
fn header_crc(bytes: &mut [u8]) {
    let crc = crc32(&bytes[..28]);
    bytes[28..32].copy_from_slice(&crc.to_le_bytes());
}
fn hex(text: &str) -> Vec<u8> {
    text.split_whitespace()
        .map(|b| u8::from_str_radix(b, 16).unwrap())
        .collect()
}

#[test]
fn ieee_known_vectors_and_independent_non_reflected_oracle() {
    assert_eq!(crc32(b""), 0);
    assert_eq!(crc32(b"123456789"), 0xcbf4_3926);
    assert_eq!(
        crc32(b"The quick brown fox jumps over the lazy dog"),
        0x414f_a339
    );
    // Normal polynomial, MSB-first processing of bit-reflected input.
    fn oracle(bytes: &[u8]) -> u32 {
        let mut state = u32::MAX;
        for b in bytes {
            state ^= u32::from(b.reverse_bits()) << 24;
            for _ in 0..8 {
                let high = state & 0x8000_0000 != 0;
                state <<= 1;
                if high {
                    state ^= 0x04c1_1db7;
                }
            }
        }
        (!state).reverse_bits()
    }
    let bytes: Vec<u8> = (0..=255).collect();
    for prefix in 0..=bytes.len() {
        assert_eq!(crc32(&bytes[..prefix]), oracle(&bytes[..prefix]));
    }
}

#[test]
fn independent_python_zlib_golden_bytes() {
    let codec = Codec::default();
    for (input, fixture) in [
        (
            record(1, b"a", Some(b"1")),
            include_str!("fixtures/put-a.hex"),
        ),
        (
            record(1, b"", Some(b"")),
            include_str!("fixtures/empty-put.hex"),
        ),
        (
            record(1, b"", None),
            include_str!("fixtures/empty-delete.hex"),
        ),
        (
            record(u64::MAX, b"\0\xff", Some(b"\x80\0")),
            include_str!("fixtures/binary-max-sequence.hex"),
        ),
    ] {
        let expected = hex(fixture);
        assert_eq!(codec.encode(input).unwrap(), expected);
        assert_eq!(
            codec.decode(&expected),
            Decode::Complete {
                record: input,
                consumed: expected.len()
            }
        );
    }
}

#[test]
fn roundtrip_every_truncated_prefix_and_borrowed_ranges() {
    let codec = Codec::default();
    for sequence in [1, 2, u64::MAX] {
        for key in [b"".as_slice(), b"\0a\xff"] {
            for value in [None, Some(b"".as_slice()), Some(b"\xffv\0")] {
                let input = record(sequence, key, value);
                let bytes = codec.encode(input).unwrap();
                for end in 0..bytes.len() {
                    assert_eq!(
                        codec.decode(&bytes[..end]),
                        Decode::Incomplete {
                            needed: if end < HEADER_BYTES {
                                HEADER_BYTES
                            } else {
                                bytes.len()
                            },
                        },
                        "cut {end}"
                    );
                }
                let Decode::Complete {
                    record: output,
                    consumed,
                } = codec.decode(&bytes)
                else {
                    panic!()
                };
                assert_eq!(output, input);
                assert_eq!(consumed, bytes.len());
                assert_eq!(output.key.as_ptr(), bytes[HEADER_BYTES..].as_ptr());
                if let Some(value) = output.value {
                    assert_eq!(value.as_ptr(), bytes[HEADER_BYTES + key.len()..].as_ptr());
                }
            }
        }
    }
}

#[test]
fn concatenation_consumes_only_one_record_and_preserves_suffix_errors() {
    let codec = Codec::default();
    let first = record(1, b"a", Some(b""));
    let second = record(2, b"a", None);
    let mut bytes = codec.encode(first).unwrap();
    let split = bytes.len();
    bytes.extend(codec.encode(second).unwrap());
    bytes.extend_from_slice(b"STR");
    assert_eq!(
        codec.decode(&bytes),
        Decode::Complete {
            record: first,
            consumed: split
        }
    );
    let Decode::Complete {
        record: got,
        consumed,
    } = codec.decode(&bytes[split..])
    else {
        panic!()
    };
    assert_eq!(got, second);
    assert_eq!(
        codec.decode(&bytes[split + consumed..]),
        Decode::Incomplete { needed: 32 }
    );
    bytes[split + 4] = 99;
    assert!(matches!(codec.decode(&bytes), Decode::Complete { .. }));
    assert_eq!(
        codec.decode(&bytes[split..]),
        Decode::Invalid(Error::UnknownVersion(99))
    );
}

#[test]
fn every_single_bit_corruption_is_invalid() {
    let codec = Codec::default();
    let original = codec.encode(record(7, b"key", Some(b"payload"))).unwrap();
    for offset in 0..original.len() {
        for bit in 0..8 {
            let mut mutated = original.clone();
            mutated[offset] ^= 1 << bit;
            assert!(
                matches!(codec.decode(&mutated), Decode::Invalid(_)),
                "byte={offset} bit={bit}"
            );
        }
    }
}

#[test]
fn minimal_payload_corruption_is_not_a_valid_record() {
    let codec = Codec::default();
    let mut bytes = codec.encode(record(1, b"", Some(b"x"))).unwrap();
    bytes[32] ^= 1;
    assert_eq!(codec.decode(&bytes), Decode::Invalid(Error::RecordChecksum));
}

#[test]
fn every_length_field_and_extreme_integer_rejected_before_payload() {
    let codec = Codec::default();
    let original = codec.encode(record(1, b"a", Some(b"v"))).unwrap();
    for offset in [8, 20, 24] {
        let original_len = u32::from_le_bytes(original[offset..offset + 4].try_into().unwrap());
        for value in [
            0,
            1,
            35,
            36,
            37,
            38,
            39,
            4096,
            4097,
            1_048_576,
            1_048_577,
            1_056_768,
            1_056_769,
            i32::MAX as u32,
            u32::MAX - 1,
            u32::MAX,
        ] {
            if value == original_len {
                continue;
            }
            let mut bytes = original[..32].to_vec();
            bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
            assert_eq!(codec.decode(&bytes), Decode::Invalid(Error::HeaderChecksum));
            header_crc(&mut bytes); // Exercise semantic checks, not only checksum rejection.
            assert!(
                matches!(codec.decode(&bytes), Decode::Invalid(_)),
                "offset={offset} value={value}"
            );
        }
    }
    let mut bytes = original[..32].to_vec();
    for offset in [8, 20, 24] {
        bytes[offset..offset + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    }
    header_crc(&mut bytes);
    assert!(matches!(
        codec.decode(&bytes),
        Decode::Invalid(Error::TooLarge { .. })
    ));
}

#[test]
fn maximum_fields_fit_and_oversized_encode_is_rejected() {
    let codec = Codec::default();
    let key = vec![0xff; MAX_KEY_BYTES];
    let value = vec![0; MAX_VALUE_BYTES];
    let input = record(u64::MAX, &key, Some(&value));
    let bytes = codec.encode(input).unwrap();
    assert_eq!(bytes.len(), 1_052_708);
    assert!(bytes.len() <= MAX_RECORD_BYTES);
    assert_eq!(
        codec.decode(&bytes),
        Decode::Complete {
            record: input,
            consumed: bytes.len()
        }
    );
    for end in [32, bytes.len() - 1] {
        assert_eq!(
            codec.decode(&bytes[..end]),
            Decode::Incomplete {
                needed: bytes.len()
            }
        );
    }
    assert!(matches!(
        codec.encode(record(1, &vec![0; MAX_KEY_BYTES + 1], None)),
        Err(Error::TooLarge {
            field: Field::Key,
            ..
        })
    ));
    assert!(matches!(
        codec.encode(record(1, b"", Some(&vec![0; MAX_VALUE_BYTES + 1]))),
        Err(Error::TooLarge {
            field: Field::Value,
            ..
        })
    ));
}

#[test]
fn tightened_limits_have_exact_boundaries_and_validate_configuration() {
    let limits = Limits {
        max_key_bytes: 2,
        max_value_bytes: 3,
        max_record_bytes: 40,
    };
    let codec = Codec::new(limits).unwrap();
    assert_eq!(codec.limits(), limits);
    let bytes = codec.encode(record(1, b"ab", Some(b"cd"))).unwrap();
    assert_eq!(bytes.len(), 40);
    assert!(matches!(codec.decode(&bytes), Decode::Complete { .. }));
    assert!(matches!(
        codec.encode(record(1, b"ab", Some(b"cde"))),
        Err(Error::TooLarge {
            field: Field::Record,
            ..
        })
    ));
    for input in [
        record(1, b"abc", None),
        record(1, b"", Some(b"abcd")),
        record(1, b"ab", Some(b"cde")),
    ] {
        let bytes = Codec::default().encode(input).unwrap();
        assert!(matches!(
            codec.decode(&bytes[..32]),
            Decode::Invalid(Error::TooLarge { .. })
        ));
    }
    for limits in [
        Limits {
            max_key_bytes: usize::MAX,
            ..limits
        },
        Limits {
            max_value_bytes: usize::MAX,
            ..limits
        },
        Limits {
            max_record_bytes: usize::MAX,
            ..limits
        },
        Limits {
            max_record_bytes: OVERHEAD_BYTES - 1,
            ..limits
        },
    ] {
        assert!(matches!(Codec::new(limits), Err(Error::InvalidLimits)));
    }
    let codec = Codec::new(Limits {
        max_key_bytes: 0,
        max_value_bytes: 0,
        max_record_bytes: 36,
    })
    .unwrap();
    for value in [None, Some(b"".as_slice())] {
        assert!(codec.encode(record(1, b"", value)).is_ok());
    }
}

#[test]
fn semantic_header_errors_are_distinct_even_with_valid_header_crc() {
    let codec = Codec::default();
    let original = codec.encode(record(1, b"", Some(b"x"))).unwrap();
    for (offset, byte, error) in [
        (0, b'X', Error::BadMagic),
        (4, 255, Error::UnknownVersion(255)),
        (5, 0, Error::UnknownKind(0)),
        (6, 1, Error::ReservedBits),
        (7, 1, Error::ReservedBits),
        (12, 0, Error::ZeroSequence),
        (5, 2, Error::DeleteWithValue),
    ] {
        let mut bytes = original.clone();
        bytes[offset] = byte;
        header_crc(&mut bytes);
        assert_eq!(codec.decode(&bytes), Decode::Invalid(error));
    }
    assert_eq!(codec.encode(record(0, b"", None)), Err(Error::ZeroSequence));
}

#[path = "../examples/support/mod.rs"]
mod support;
#[test]
fn deterministic_corpus_has_no_panic_and_canonical_complete_results() {
    let report = support::run_corpus(424242, 20_000);
    assert!(report.complete > 0 && report.invalid > 0 && report.incomplete > 0);
    assert!(report.max_input_bytes <= 132);
}

#[test]
fn valid_bounded_header_needs_payload_but_zero_header_is_not_eof() {
    let codec = Codec::default();
    let mut header = codec.encode(record(1, b"", Some(b""))).unwrap();
    header.truncate(32);
    // A deliberately forged but internally consistent header stays bounded.
    header[8..12].copy_from_slice(&1_052_708_u32.to_le_bytes());
    header[20..24].copy_from_slice(&4096_u32.to_le_bytes());
    header[24..28].copy_from_slice(&1_048_576_u32.to_le_bytes());
    header_crc(&mut header);
    assert_eq!(
        codec.decode(&header),
        Decode::Incomplete { needed: 1_052_708 }
    );
    assert_eq!(codec.decode(&[0; 32]), Decode::Invalid(Error::BadMagic));
}
