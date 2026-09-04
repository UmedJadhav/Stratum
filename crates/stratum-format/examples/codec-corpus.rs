//! Reproducible corpus and equivalent-semantics timing baseline.
mod support;

use std::{hint::black_box, time::Instant};
use stratum_format::{Codec, Decode, RecordRef};

fn main() {
    let codec = Codec::default();
    for (name, value) in [("PUT-empty", Some(b"".as_slice())), ("DELETE", None)] {
        let bytes = codec
            .encode(RecordRef {
                sequence: 1,
                key: b"",
                value,
            })
            .unwrap();
        print!("fixture {name}:");
        for byte in bytes {
            print!(" {byte:02x}");
        }
        println!();
    }
    println!(
        "seed=424242 cases=20000 profile=6-way-random-valid-truncated-bitflip-length-unknown-version"
    );
    println!("{:?}", support::run_corpus(424242, 20_000));
    // Inputs, warmup and result-vector allocation precede timing. Both passes
    // use identical validated records and preserve result observability.
    let key = [0x41; 16];
    let value = [0x5a; 256];
    let record = RecordRef {
        sequence: 7,
        key: &key,
        value: Some(&value),
    };
    let encoded = codec.encode(record).unwrap();
    for _ in 0..1000 {
        black_box(codec.decode(black_box(&encoded)));
    }
    let count = 10_000;
    println!(
        "timing records={count} key_bytes=16 value_bytes=256 encoded_bytes={} repetitions=3 scalar_crc=true",
        encoded.len()
    );
    for repetition in 1..=3 {
        let mut results = Vec::with_capacity(count);
        let start = Instant::now();
        for _ in 0..count {
            results.push(codec.decode(black_box(&encoded)));
        }
        let elapsed = start.elapsed();
        for result in &results {
            assert_eq!(
                *result,
                Decode::Complete {
                    record,
                    consumed: encoded.len()
                }
            );
        }
        println!(
            "repetition={repetition} decode_batch_ns={} operations={count} successes={count} errors=0 encoded_input_bytes={} borrowed_payload_bytes={} ns_per_op={:.1}",
            elapsed.as_nanos(),
            count * encoded.len(),
            count * 272,
            elapsed.as_nanos() as f64 / count as f64
        );
        // Per-call encode timings retain only one output at a time. Validation,
        // allocation, copying and CRC are inside the interval; drop/verification
        // are outside. decode per-call mirrors this instrumentation.
        for operation in ["encode", "decode"] {
            let mut samples = Vec::with_capacity(count);
            for _ in 0..count {
                let start = Instant::now();
                if operation == "encode" {
                    let bytes = codec.encode(black_box(record)).unwrap();
                    let elapsed = start.elapsed().as_nanos();
                    assert_eq!(bytes, encoded);
                    samples.push(elapsed);
                } else {
                    let result = codec.decode(black_box(&encoded));
                    let elapsed = start.elapsed().as_nanos();
                    assert_eq!(
                        result,
                        Decode::Complete {
                            record,
                            consumed: encoded.len()
                        }
                    );
                    samples.push(elapsed);
                }
            }
            samples.sort_unstable();
            println!(
                "repetition={repetition} operation={operation} successes={count} errors=0 p50_ns={} p99_ns={} p999_ns={} max_ns={}",
                samples[count / 2],
                samples[count * 99 / 100],
                samples[count * 999 / 1000],
                samples[count - 1]
            );
        }
    }
    println!(
        "resource decoder_heap_allocations=0_by_source_audit decoder_extra_space=O(1) max_valid_v1_bytes=1052708 max_record_ceiling=1056768 corpus_buffer_capacity=132"
    );
    println!(
        "resource input_encoded_capacity={} record_ref_stack_size={} decode_result_size={} retained_batch_results_bytes={} encode_heap_request_per_op={} allocator_overhead=unmeasured",
        encoded.capacity(),
        std::mem::size_of::<RecordRef<'_>>(),
        std::mem::size_of::<Decode<'_>>(),
        count * std::mem::size_of::<Decode<'_>>(),
        encoded.len()
    );
}
