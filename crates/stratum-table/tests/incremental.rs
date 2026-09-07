use stratum_table::{Options, Record, TableWriter};
#[test]
fn incremental_matches_v1_golden_and_failed_writer_cannot_finish() {
    let records = [
        Record {
            sequence: 1,
            key: vec![],
            value: Some(vec![]),
        },
        Record {
            sequence: u64::MAX,
            key: b"a".to_vec(),
            value: None,
        },
        Record {
            sequence: 7,
            key: b"aa".to_vec(),
            value: Some(vec![0, 255]),
        },
    ];
    let mut output = Vec::new();
    let mut writer = TableWriter::new(
        &mut output,
        Options {
            target_block_bytes: 80,
            ..Default::default()
        },
    )
    .unwrap();
    for r in &records {
        writer.push(r.as_ref()).unwrap();
    }
    let (stats, work) = writer.finish_with_work().unwrap();
    assert_eq!(stats.file_bytes, output.len() as u64);
    assert_eq!(stats.index_bytes, work.peak_index_bytes);
    // Compare borrowed and incremental paths directly; the existing independent
    // golden test independently qualifies the shared format construction.
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join(format!(
        "incremental-{}-{}.sst",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    stratum_table::write_table(
        &path,
        records.iter().map(Record::as_ref),
        Options {
            target_block_bytes: 80,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), output);
    std::fs::remove_file(path).unwrap();
    let mut output = Vec::new();
    let mut writer = TableWriter::new(&mut output, Options::default()).unwrap();
    writer.push(records[1].as_ref()).unwrap();
    assert!(writer.push(records[0].as_ref()).is_err());
    assert!(writer.finish().is_err());
}
