// Reuse the independent oracle without maintaining a second model for the fault.
#[allow(dead_code)]
#[path = "../examples/support/mod.rs"]
mod support;

use stratum_storage::Store;
use support::{History, Operation, execute, lab_limits};

fn compare(operations: &[Operation]) {
    let mut store = Store::new(lab_limits());
    let mut oracle = History::new(lab_limits());
    for (index, operation) in operations.iter().enumerate() {
        assert_eq!(
            execute(&mut store, operation),
            oracle.apply(operation),
            "minimal history operation {index}"
        );
    }
    oracle.verify(&store).unwrap();
}

#[test]
fn minimal_repeated_key_history() {
    compare(&[
        Operation::Put(b"a".to_vec(), b"1".to_vec()),
        Operation::Put(b"a".to_vec(), b"2".to_vec()),
        Operation::Get(b"a".to_vec()),
    ]);
}

#[test]
fn minimal_tombstone_history() {
    compare(&[
        Operation::Put(b"a".to_vec(), b"1".to_vec()),
        Operation::Delete(b"a".to_vec()),
        Operation::Get(b"a".to_vec()),
    ]);
}
