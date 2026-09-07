//! Runnable inspection and equivalent-query baseline. No timing claims for cold I/O.
use std::{
    collections::BTreeMap,
    error::Error,
    fs,
    hint::black_box,
    path::PathBuf,
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use stratum_table::{Options, Record, Table, write_table};
fn percentiles(label: &str, mut nanos: Vec<u128>) {
    nanos.sort_unstable();
    let total: u128 = nanos.iter().sum();
    println!(
        "{label}: operations={} errors=0 total_ns={total} min_ns={} p50_ns={} p99_ns={} max_ns={}",
        nanos.len(),
        nanos[0],
        nanos[nanos.len() / 2],
        nanos[(nanos.len() - 1) * 99 / 100],
        nanos[nanos.len() - 1]
    );
}
fn linear(table: &mut Table, key: &[u8]) -> Result<Option<Record>, stratum_table::Error> {
    for item in table.iter() {
        let record = item?;
        match record.key.as_slice().cmp(key) {
            std::cmp::Ordering::Equal => return Ok(Some(record)),
            std::cmp::Ordering::Greater => return Ok(None),
            std::cmp::Ordering::Less => {}
        }
    }
    Ok(None)
}
fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().collect();
    if args.get(1).is_some_and(|s| s == "inspect") {
        let path = args.get(2).ok_or("usage: sst inspect PATH")?;
        let mut table = Table::open(path, Options::default())?;
        println!("verified {:?}", table.stats());
        for row in table.iter() {
            let row = row?;
            println!(
                "key={:02x?} sequence={} value={:?}",
                row.key, row.sequence, row.value
            );
        }
        return Ok(());
    }
    if args.len() > 1 && args[1] != "demo" {
        return Err("usage: sst [demo | inspect PATH]".into());
    }
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
    fs::create_dir_all(&root)?;
    let dir = root.join(format!(
        "table-demo-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    ));
    fs::create_dir(&dir)?;
    let path = dir.join("demo.sst");
    let rows: Vec<_> = (0..2000u64)
        .map(|n| Record {
            sequence: n + 1,
            key: n.to_be_bytes().to_vec(),
            value: if n.is_multiple_of(7) {
                None
            } else {
                Some(vec![n as u8; (n % 129) as usize])
            },
        })
        .collect();
    let oracle: BTreeMap<_, _> = rows.iter().map(|r| (r.key.clone(), r.clone())).collect();
    println!(
        "config records=2000 target=4096 queries=200 schedule=(i*37)%2400 seed=none deterministic=true"
    );
    let start = Instant::now();
    let stats = write_table(&path, rows.iter().map(Record::as_ref), Options::default())?;
    println!(
        "create_including_sync_ns={} {:?}",
        start.elapsed().as_nanos(),
        stats
    );
    let start = Instant::now();
    let mut sparse = Table::open(&path, Options::default())?;
    println!("eager_validated_open_ns={}", start.elapsed().as_nanos());
    let start = Instant::now();
    assert_eq!(sparse.iter().collect::<Result<Vec<_>, _>>()?, rows);
    println!(
        "full_iteration_ns={} records={} errors=0",
        start.elapsed().as_nanos(),
        rows.len()
    );
    let mut scan = Table::open(&path, Options::default())?;
    let queries: Vec<_> = (0..200u64)
        .map(|i| ((i * 37) % 2400).to_be_bytes())
        .collect();
    let mut sparse_times = Vec::with_capacity(queries.len());
    let mut linear_times = Vec::with_capacity(queries.len());
    let mut returned_bytes = 0;
    let mut hits = 0;
    let mut misses = 0;
    for (i, key) in queries.iter().enumerate() {
        // Alternate measurement order; correctness checks and setup stay outside intervals.
        let (a, b, ta, tb) = if i % 2 == 0 {
            let t = Instant::now();
            let a = black_box(sparse.get(black_box(key))?);
            let ta = t.elapsed().as_nanos();
            let t = Instant::now();
            let b = black_box(linear(&mut scan, black_box(key))?);
            let tb = t.elapsed().as_nanos();
            (a, b, ta, tb)
        } else {
            let t = Instant::now();
            let b = black_box(linear(&mut scan, black_box(key))?);
            let tb = t.elapsed().as_nanos();
            let t = Instant::now();
            let a = black_box(sparse.get(black_box(key))?);
            let ta = t.elapsed().as_nanos();
            (a, b, ta, tb)
        };
        assert_eq!(a, b);
        assert_eq!(a, oracle.get(key.as_slice()).cloned());
        if let Some(row) = a {
            hits += 1;
            returned_bytes += row.key.len() + row.value.as_ref().map_or(0, Vec::len);
        } else {
            misses += 1;
        }
        sparse_times.push(ta);
        linear_times.push(tb);
    }
    percentiles("sparse", sparse_times);
    percentiles("linear", linear_times);
    println!("hits={hits} misses={misses} returned_key_value_bytes={returned_bytes}");
    println!(
        "logical_index_serialized_bytes={} parsed_entries={} max_block_ceiling={} max_owned_record_payload={} (not RSS)",
        stats.index_bytes,
        stats.blocks,
        stratum_table::MAX_BLOCK_BYTES,
        stratum_format::MAX_KEY_BYTES + stratum_format::MAX_VALUE_BYTES
    );
    println!("output={}", path.display());
    Ok(())
}
