use stratum_format::{Codec, Decode, HEADER_BYTES, Limits, RecordRef, crc32};

#[derive(Debug, Default)]
pub struct Report {
    pub cases: usize,
    pub complete: usize,
    pub incomplete: usize,
    pub invalid: usize,
    pub input_bytes: usize,
    pub max_input_bytes: usize,
}

// Fixed LCG; wrapping is intentional only in this deterministic test generator.
pub fn next(state: &mut u64) -> u64 {
    *state = state
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *state
}

pub fn run_corpus(seed: u64, cases: usize) -> Report {
    let codec = Codec::new(Limits {
        max_key_bytes: 32,
        max_value_bytes: 64,
        max_record_bytes: 132,
    })
    .unwrap();
    let mut state = seed;
    let mut report = Report::default();
    // One bounded reusable input buffer. Setup and checking are part of this
    // correctness corpus, not a throughput benchmark.
    let mut input = Vec::with_capacity(132);
    for index in 0..cases {
        input.clear();
        if index % 6 == 0 {
            let len = (next(&mut state) % 133) as usize;
            for _ in 0..len {
                input.push((next(&mut state) >> 32) as u8);
            }
        } else {
            let key_len = (next(&mut state) % 33) as usize;
            let value_len = (next(&mut state) % 65) as usize;
            let mut key = [0; 32];
            let mut value = [0; 64];
            for b in &mut key {
                *b = (next(&mut state) >> 32) as u8;
            }
            for b in &mut value {
                *b = (next(&mut state) >> 32) as u8;
            }
            let record = RecordRef {
                sequence: next(&mut state).max(1),
                key: &key[..key_len],
                value: if index % 7 == 0 {
                    None
                } else {
                    Some(&value[..value_len])
                },
            };
            let encoded = codec.encode(record).unwrap();
            input.extend_from_slice(&encoded);
            match index % 6 {
                1 => {
                    // Known-valid independently retained input semantics.
                    assert_eq!(
                        codec.decode(&input),
                        Decode::Complete {
                            record,
                            consumed: input.len()
                        }
                    );
                }
                2 => {
                    let len = (next(&mut state) as usize) % input.len();
                    input.truncate(len);
                }
                3 => {
                    let offset = (next(&mut state) as usize) % input.len();
                    input[offset] ^= 1;
                }
                4 => {
                    // Repaired header CRC forces parser beyond checksum checks.
                    let offset = [8, 20, 24][(next(&mut state) % 3) as usize];
                    input[offset..offset + 4]
                        .copy_from_slice(&(next(&mut state) as u32).to_le_bytes());
                    let crc = crc32(&input[..28]);
                    input[28..32].copy_from_slice(&crc.to_le_bytes());
                    input.truncate(HEADER_BYTES);
                }
                _ => {
                    input[4] = 255;
                }
            }
        }
        report.cases += 1;
        report.input_bytes += input.len();
        report.max_input_bytes = report.max_input_bytes.max(input.len());
        match codec.decode(&input) {
            Decode::Complete { record, consumed } => {
                report.complete += 1;
                assert!(consumed <= input.len() && consumed <= 132);
                assert!(record.sequence != 0);
                assert!(record.key.len() <= 32);
                assert!(record.value.is_none_or(|v| v.len() <= 64));
                assert_eq!(codec.encode(record).unwrap(), input[..consumed]);
            }
            Decode::Incomplete { needed } => {
                report.incomplete += 1;
                assert!(needed > input.len() && needed <= 132);
            }
            Decode::Invalid(_) => {
                report.invalid += 1;
            }
        }
    }
    report
}
