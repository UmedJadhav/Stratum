use std::{fs, path::PathBuf, time::Instant};
use stratum_table::{FilterMode, Options, Record, Table, write_table_with_filter};
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../scratch")
        .join(format!(
            "bloom-demo-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
    fs::create_dir_all(&root)?;
    let path = root.join("filter-v2.sst");
    let records: Vec<_> = (0u64..10000)
        .map(|i| Record {
            sequence: i + 1,
            key: (i * 2).to_be_bytes().to_vec(),
            value: if i % 3 == 0 { None } else { Some(vec![]) },
        })
        .collect();
    let t = Instant::now();
    let stats = write_table_with_filter(
        &path,
        records.iter().map(Record::as_ref),
        Options::default(),
        records.len() as u64,
    )?;
    let write_ns = t.elapsed().as_nanos();
    let t = Instant::now();
    let mut table = Table::open(&path, Options::default())?;
    let open_ns = t.elapsed().as_nanos();
    for record in &records {
        assert_eq!(table.get(&record.key)?, Some(record.clone()));
    }
    println!(
        "file={} records={} bytes={} write_sync_ns={write_ns} eager_open_ns={open_ns}",
        path.display(),
        stats.records,
        stats.file_bytes
    );
    // Every odd query is absent and almost all lie inside candidate block ranges.
    let queries: Vec<_> = (0u64..10000).map(|i| (i * 2 + 1).to_be_bytes()).collect();
    for run in 0..4 {
        let modes = if run % 2 == 0 {
            [FilterMode::Disabled, FilterMode::Enabled]
        } else {
            [FilterMode::Enabled, FilterMode::Disabled]
        };
        for mode in modes {
            table.reset_read_work();
            let t = Instant::now();
            let results: Vec<_> = queries
                .iter()
                .map(|key| table.get_with_filter(key, mode))
                .collect();
            let elapsed = t.elapsed().as_nanos();
            assert!(results.into_iter().all(|r| matches!(r, Ok(None))));
            let work = table.read_work();
            println!(
                "run={run} mode={mode:?} absent={} blocks={} bytes={} get_ns={elapsed}",
                queries.len(),
                work.blocks,
                work.bytes
            );
        }
    }
    Ok(())
}
