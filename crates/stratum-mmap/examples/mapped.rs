//! Equivalent owned point reads, with warm and mapping-refault intervals separate.
use std::{
    fs,
    hint::black_box,
    path::{Path, PathBuf},
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use stratum_mmap::{MappedTable, mapping_work};
use stratum_table::{Options, Record, Table, write_table};
fn faults() -> Option<(u64, u64)> {
    let stat = fs::read_to_string("/proc/self/stat").ok()?;
    let (_, tail) = stat.rsplit_once(')')?;
    let fields: Vec<_> = tail.split_whitespace().collect();
    Some((fields.get(7)?.parse().ok()?, fields.get(9)?.parse().ok()?))
}
fn delta(a: Option<(u64, u64)>, b: Option<(u64, u64)>) -> String {
    match (a, b) {
        (Some(a), Some(b)) => format!("minor_faults={} major_faults={}", b.0 - a.0, b.1 - a.1),
        _ => "minor_faults=unavailable major_faults=unavailable".into(),
    }
}
fn row(n: u64) -> Record {
    Record {
        key: n.to_be_bytes().to_vec(),
        sequence: n + 1,
        value: if n.is_multiple_of(7) {
            None
        } else {
            Some(vec![(n % 256) as u8; 512])
        },
    }
}
fn scratch() -> PathBuf {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
    fs::create_dir_all(&root).unwrap();
    let dir = root.join(format!(
        "mmap-demo-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir(&dir).unwrap();
    dir
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    if args.get(1).is_some_and(|s| s == "inspect") {
        // SAFETY: diagnostic caller supplies a retained immutable fixture.
        let table = unsafe { MappedTable::open(&args[2], Options::default())? };
        for record in table.iter() {
            let record = record?;
            println!(
                "{} {} {}",
                record.sequence,
                hex(record.key),
                record.value.map_or_else(|| "-".into(), hex)
            );
        }
        return Ok(());
    }
    let count = args
        .get(1)
        .map(|n| n.parse())
        .transpose()?
        .unwrap_or(16384u64);
    let queries = args
        .get(2)
        .map(|n| n.parse())
        .transpose()?
        .unwrap_or(2048u64);
    if count == 0 || queries == 0 {
        return Err("counts must be positive".into());
    }
    let dir = scratch();
    let path = dir.join("table.sst");
    // Generator owns only one record at a time; writer's existing streaming API.
    let mut output = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)?;
    let mut writer = stratum_table::TableWriter::new(&mut output, Options::default())?;
    for n in 0..count {
        writer.push(row(n).as_ref())?;
    }
    let stats = writer.finish()?;
    output.sync_all()?;
    drop(output);
    let start = Instant::now();
    let mut buffered = Table::open(&path, Options::default())?;
    let buffered_open = start.elapsed().as_nanos();
    let start = Instant::now();
    // SAFETY: this process owns the private fixture and never changes its inode.
    let mapped = unsafe { MappedTable::open(&path, Options::default())? };
    let mapped_open = start.elapsed().as_nanos();
    let keys: Vec<_> = (0..queries)
        .map(|n| ((n.wrapping_mul(7919)) % count).to_be_bytes())
        .collect();
    // Validate every result before timing. Both paths return owned records, run
    // identical block/record CRC checks, and use the same sparse-index fixture.
    for key in &keys {
        let expected = Some(row(u64::from_be_bytes(*key)));
        assert_eq!(mapped.get(key)?, expected);
        assert_eq!(buffered.get(key)?, expected);
    }
    println!(
        "fixture={} records={count} queries={queries} bytes={} buffered_open_ns={buffered_open} mapped_open_ns={mapped_open} seed=7919",
        path.display(),
        stats.file_bytes
    );
    for trial in 0..3 {
        for mode in if trial % 2 == 0 {
            ["buffered-warm", "mapped-warm"]
        } else {
            ["mapped-warm", "buffered-warm"]
        } {
            let before = faults();
            let start = Instant::now();
            let mut bytes = 0u64;
            for key in &keys {
                let record = if mode == "buffered-warm" {
                    buffered.get(key)?
                } else {
                    mapped.get(key)?
                };
                bytes += record
                    .as_ref()
                    .and_then(|r| r.value.as_ref())
                    .map_or(0, |v| v.len() as u64);
                black_box(record);
            }
            let ns = start.elapsed().as_nanos();
            let after = faults();
            println!(
                "trial={trial} mode={mode} operations={queries} errors=0 value_bytes={bytes} elapsed_ns={ns} {}",
                delta(before, after)
            );
        }
        match mapped.discard_resident_pages() {
            Ok(()) => {
                let before = faults();
                let start = Instant::now();
                let mut bytes = 0u64;
                for key in &keys {
                    let record = mapped.get(key)?;
                    bytes += record
                        .as_ref()
                        .and_then(|r| r.value.as_ref())
                        .map_or(0, |v| v.len() as u64);
                    black_box(record);
                }
                let ns = start.elapsed().as_nanos();
                let after = faults();
                println!(
                    "trial={trial} mode=mapped-file-cache-refault operations={queries} errors=0 value_bytes={bytes} elapsed_ns={ns} {}",
                    delta(before, after)
                );
            }
            Err(e) => println!("trial={trial} mode=mapped-file-cache-refault unprobed={e}"),
        }
    }
    println!("mapping_work_before_drop={:?}", mapping_work());
    drop(mapped);
    println!("mapping_work_after_drop={:?}", mapping_work());
    // A small fixture remains for the independent Python format oracle.
    let golden = dir.join("golden.sst");
    let source = [row(0), row(1), row(2)];
    write_table(
        &golden,
        source.iter().map(Record::as_ref),
        Options::default(),
    )?;
    Ok(())
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
