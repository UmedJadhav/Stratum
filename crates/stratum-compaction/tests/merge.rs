use stratum_compaction::{Error, Merge, Record, Tombstones};
fn record(key: u8, sequence: u64) -> Record {
    Record {
        key: vec![key],
        sequence,
        value: (!sequence.is_multiple_of(7)).then(|| sequence.to_le_bytes().to_vec()),
    }
}
fn oracle(mut records: Vec<Record>, policy: Tombstones) -> Vec<Record> {
    records.sort_by(|a, b| a.key.cmp(&b.key).then(b.sequence.cmp(&a.sequence)));
    records.dedup_by(|a, b| a.key == b.key);
    records.retain(|r| policy == Tombstones::Keep || r.value.is_some());
    records
}
fn run(inputs: Vec<Vec<Record>>, policy: Tombstones) -> (Vec<Record>, stratum_compaction::Stats) {
    let mut merge = Merge::new(
        inputs
            .into_iter()
            .map(|v| v.into_iter().map(Ok::<_, ()>))
            .collect(),
        policy,
    )
    .unwrap();
    let output = merge.by_ref().collect::<Result<Vec<_>, _>>().unwrap();
    (output, merge.stats())
}
#[test]
fn two_inputs_then_every_sequence_permutation() {
    let two = vec![
        vec![record(1, 4), record(3, 9)],
        vec![record(1, 7), record(2, 2)],
    ];
    assert_eq!(
        run(two.clone(), Tombstones::Keep).0,
        oracle(two.concat(), Tombstones::Keep)
    );
    for a in 1..5 {
        for b in 1..5 {
            for c in 1..5 {
                let inputs = vec![vec![record(1, a)], vec![record(1, b)], vec![record(1, c)]];
                assert_eq!(
                    run(inputs.clone(), Tombstones::Keep).0,
                    oracle(inputs.concat(), Tombstones::Keep)
                );
            }
        }
    }
}
#[test]
fn randomized_partitions_match_independent_collect_sort_deduplicate() {
    let mut seed = 0x615eed_u64;
    for case in 0..300 {
        let k = case % 17 + 1;
        let mut maps = vec![std::collections::BTreeMap::new(); k];
        for sequence in 1..=500 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let key = (seed % 101) as u8;
            maps[(seed as usize >> 8) % k].insert(key, record(key, sequence));
        }
        let inputs: Vec<Vec<_>> = maps
            .into_iter()
            .map(|m| m.into_values().collect())
            .collect();
        for policy in [Tombstones::Keep, Tombstones::DropCovered] {
            let (got, stats) = run(inputs.clone(), policy);
            assert_eq!(got, oracle(inputs.concat(), policy), "case={case}");
            assert!(stats.peak_heads <= k);
            assert_eq!(stats.heap_pushes, stats.heap_pops);
            assert_eq!(
                stats.input_records,
                stats.output_records + stats.discarded_versions + stats.discarded_tombstones
            );
        }
    }
}
#[test]
fn empty_and_all_deleted() {
    for inputs in [
        vec![],
        vec![vec![], vec![]],
        vec![vec![record(1, 7)], vec![record(1, 1)]],
    ] {
        assert!(run(inputs, Tombstones::DropCovered).0.is_empty());
    }
}
#[test]
fn midway_failure_and_unsorted_input_are_fused() {
    let input = vec![Ok(record(1, 1)), Ok(record(2, 2)), Err("read fault")];
    let mut merge = Merge::new(vec![input.into_iter()], Tombstones::Keep).unwrap();
    assert_eq!(merge.next().unwrap().unwrap(), record(1, 1));
    assert!(matches!(
        merge.next(),
        Some(Err(Error::Input("read fault")))
    ));
    assert!(merge.next().is_none());
    let mut merge = Merge::new(
        vec![vec![Ok::<_, ()>(record(2, 2)), Ok(record(1, 1))].into_iter()],
        Tombstones::Keep,
    )
    .unwrap();
    assert!(matches!(merge.next(), Some(Err(Error::Order { input: 0 }))));
    assert!(merge.next().is_none());
}
#[test]
fn equal_sequence_conflicts_are_rejected() {
    let a = record(1, 1);
    let mut b = a.clone();
    b.value = None;
    let mut merge = Merge::new(
        vec![vec![Ok::<_, ()>(a)].into_iter(), vec![Ok(b)].into_iter()],
        Tombstones::Keep,
    )
    .unwrap();
    assert!(matches!(
        merge.next(),
        Some(Err(Error::ConflictingSequence { sequence: 1 }))
    ));
}
