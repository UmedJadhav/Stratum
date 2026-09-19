use std::{
    fs::{self, File},
    io::{self, Write},
    path::Path,
    time::{Duration, Instant},
};
use stratum_direct_wal::{Backend, Config, FileBackend, Mode, Stage, Writer, inspect};
use stratum_format::{Codec, RecordRef};
fn record(sequence: u64) -> Vec<u8> {
    Codec::default()
        .encode(RecordRef {
            sequence,
            key: &sequence.to_le_bytes(),
            value: Some(&[42; 128]),
        })
        .unwrap()
}
fn pause(name: &str, target: &str) {
    if name == target {
        println!("PAUSE {name}");
        io::stdout().flush().unwrap();
        loop {
            std::thread::park();
        }
    }
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    let command = args.get(1).map(String::as_str).unwrap_or("");
    if command == "inspect" {
        let mut file = File::open(&args[2])?;
        let result = inspect(&mut file, |r| {
            println!(
                "sequence={} key_bytes={} value_bytes={:?}",
                r.sequence,
                r.key.len(),
                r.value.map(<[u8]>::len)
            );
            Ok(())
        })?;
        println!("{result:?}");
        return Ok(());
    }
    if command == "child" {
        let backend = FileBackend::open(
            &args[2],
            if args.get(4).is_some_and(|s| s == "direct") {
                Mode::Direct
            } else {
                Mode::Buffered {
                    group_alignment: 4096,
                }
            },
        )?;
        let mut w = Writer::open(backend, Config::default(), |_| Ok(()))?;
        w.admit(record(1), Duration::ZERO).map_err(|e| e.error)?;
        w.flush()?;
        println!("ACK 1");
        io::stdout().flush()?;
        w.admit(record(2), Duration::ZERO).map_err(|e| e.error)?;
        w.admit(record(3), Duration::ZERO).map_err(|e| e.error)?;
        w.flush_observed(|s| {
            pause(
                match s {
                    Stage::BeforeSubmit => "before-submit",
                    Stage::WriteComplete => "write-complete",
                    Stage::BeforeSync => "before-sync",
                    Stage::AfterSync => "after-sync",
                    Stage::PrefixPublished => "prefix-published",
                },
                &args[3],
            )
        })?;
        println!("ACK 3");
        io::stdout().flush()?;
        pause("returned", &args[3]);
        return Ok(());
    }
    if command != "measure" {
        return Err("usage: direct-wal inspect FILE | measure FRESH_DIR buffered|direct BATCH [COUNT] [BUFFERED_ALIGNMENT] | child FILE BOUNDARY [direct]".into());
    }
    let directory = Path::new(&args[2]);
    fs::create_dir(directory)?;
    let mode = if args[3] == "direct" {
        Mode::Direct
    } else {
        Mode::Buffered {
            group_alignment: args.get(6).map(|s| s.parse()).transpose()?.unwrap_or(4096),
        }
    };
    let batch: usize = args[4].parse()?;
    let count: usize = args.get(5).map(|s| s.parse()).transpose()?.unwrap_or(256);
    if batch == 0 || count == 0 {
        return Err("batch/count must be positive".into());
    }
    let setup = Instant::now();
    let backend = FileBackend::open(directory.join("group.wal"), mode)?;
    println!("mode={} alignment={:?}", args[3], backend.alignment());
    let mut w = Writer::open(
        backend,
        Config {
            records: batch,
            ..Config::default()
        },
        |_| Ok(()),
    )?;
    let setup_us = setup.elapsed().as_micros();
    let frames: Vec<_> = (1..=count as u64).map(record).collect();
    let mut latencies = Vec::with_capacity(count);
    let mut admitted = Vec::with_capacity(batch);
    let start = Instant::now();
    for (index, frame) in frames.into_iter().enumerate() {
        admitted.push(Instant::now());
        w.admit(frame, start.elapsed()).map_err(|e| e.error)?;
        if (index + 1) % batch == 0 {
            w.flush()?;
            let acknowledged = Instant::now();
            for t in admitted.drain(..) {
                latencies.push(acknowledged.duration_since(t).as_nanos());
            }
        }
    }
    w.shutdown()?;
    let end = Instant::now();
    for t in admitted.drain(..) {
        latencies.push(end.duration_since(t).as_nanos());
    }
    let elapsed = end.duration_since(start);
    let metrics = w.metrics();
    drop(w);
    let reopen = Instant::now();
    let mut file = File::open(directory.join("group.wal"))?;
    let mut seen = 0;
    let recovery = inspect(&mut file, |r| {
        seen += 1;
        assert_eq!(r.sequence, seen);
        assert_eq!(r.key, r.sequence.to_le_bytes());
        assert_eq!(r.value, Some([42; 128].as_slice()));
        Ok(())
    })?;
    assert_eq!(seen, count as u64);
    let reopen_us = reopen.elapsed().as_micros();
    latencies.sort_unstable();
    println!(
        "count={count} batch={batch} errors=0 setup_us={setup_us} total_us={} inspect_us={reopen_us} ack_p50_ns={} ack_p95_ns={} ack_p99_ns={}",
        elapsed.as_micros(),
        latencies[(count - 1) * 50 / 100],
        latencies[(count - 1) * 95 / 100],
        latencies[(count - 1) * 99 / 100]
    );
    println!("{metrics:?}\n{recovery:?}");
    Ok(())
}
