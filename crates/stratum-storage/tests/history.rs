#[path = "../examples/support/mod.rs"]
mod support;

use stratum_storage::{Limits, Store};
use support::{History, OPERATIONS, SEED, execute, lab_limits, workload};

#[test]
fn generator_matches_frozen_contract_and_exercises_required_inputs() {
    let fixture = include_str!("../../stratum-lab/fixtures/lab-workload.conf");
    for line in [
        format!("seed={SEED}"),
        format!("history_operations={OPERATIONS}"),
        format!("history_keyspace={}", support::KEYSPACE),
    ] {
        assert!(fixture.lines().any(|candidate| candidate == line));
    }
    let operations = workload(SEED);
    let mut counts = [0; 3];
    for op in &operations {
        counts[match op {
            support::Operation::Put(_, _) => 0,
            support::Operation::Get(_) => 1,
            support::Operation::Delete(_) => 2,
        }] += 1;
    }
    assert_eq!(counts, [4500, 3500, 2000]);
    assert!(operations.iter().any(|op| op.key().is_empty()));
    assert!(operations.iter().any(|op| op.key() == b"a"));
    assert!(operations.iter().any(|op| op.key() == b"a\0"));
    assert!(operations.iter().any(|op| op.key().contains(&0xff)));
    assert!(
        operations
            .iter()
            .any(|op| matches!(op, support::Operation::Put(_, v) if v.is_empty()))
    );
    assert!(
        operations
            .iter()
            .filter(|op| matches!(op, support::Operation::Put(k, _) if k == b"a"))
            .count()
            > 1
    );
}

#[test]
fn ten_thousand_seeded_operations_match_independent_history() {
    let operations = workload(SEED);
    assert_eq!(operations.len(), OPERATIONS);
    let mut store = Store::new(lab_limits());
    let mut oracle = History::new(lab_limits());
    for (index, op) in operations.iter().enumerate() {
        assert_eq!(
            execute(&mut store, op),
            oracle.apply(op),
            "operation index {index}, seed {SEED:#x}"
        );
    }
    oracle.verify(&store).unwrap();
}

#[test]
fn tiny_payload_and_entry_limits_match_independent_admission_model() {
    for limits in [
        Limits {
            max_payload_bytes: 40,
            ..lab_limits()
        },
        Limits {
            max_entries: 2,
            ..lab_limits()
        },
    ] {
        let mut store = Store::new(limits);
        let mut oracle = History::new(limits);
        for op in workload(SEED ^ 1).iter().take(1000) {
            assert_eq!(execute(&mut store, op), oracle.apply(op));
        }
        oracle.verify(&store).unwrap();
    }
}
