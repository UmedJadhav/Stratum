use std::{sync::mpsc, thread, time::Duration};
use stratum_shard::{
    cpu::{self, Cpu},
    routing::*,
};
const WAIT: Duration = Duration::from_secs(5);
fn config() -> Config {
    Config {
        shards: 2,
        ingresses: 2,
        inbox: 2,
        credits: 2,
        connections: 3,
    }
}
fn get(key: &[u8]) -> Operation {
    Operation::Get(key.into())
}
fn token(connection: Connection, request_id: u64) -> Token {
    Token {
        connection,
        request_id,
    }
}

#[test]
fn hash_known_vectors_and_gap_selection() {
    assert_eq!(stable_hash(b""), 0xcbf29ce484222325);
    assert_eq!(stable_hash(b"a"), 0xaf63dc4c8601ec8c);
    assert_eq!(stable_hash(b"foobar"), 0x85944171f73967e8);
    let allowed = cpu::parse_cpu_list("2,7-8,21,7\n").unwrap();
    assert_eq!(allowed, [2, 7, 8, 21]);
    assert_eq!(cpu::select(&allowed, 2, None).unwrap(), [2, 7]);
    let topology = [
        Cpu {
            logical: 2,
            package: 0,
            core: 3,
        },
        Cpu {
            logical: 7,
            package: 0,
            core: 3,
        },
        Cpu {
            logical: 8,
            package: 1,
            core: 3,
        },
        Cpu {
            logical: 21,
            package: 1,
            core: 9,
        },
    ];
    assert_eq!(cpu::select(&allowed, 2, Some(&topology)).unwrap(), [2, 8]);
    assert!(cpu::select(&allowed, 4, Some(&topology)).is_err());
    assert!(cpu::select(&allowed, 1, Some(&topology[..2])).is_err());
    for bad in ["", "1-0", "2-3-4", "1,", "1048576", "-1"] {
        assert!(cpu::parse_cpu_list(bad).is_err());
    }
}
#[test]
fn full_inbox_returns_original_and_does_not_take_credit() {
    let (router, owners) = Router::new(Config {
        inbox: 1,
        ..config()
    })
    .unwrap();
    let a = router.connect(0).unwrap();
    let b = router.connect(1).unwrap();
    router.submit(token(a, 0), get(b"a")).unwrap();
    let rejected = router.submit(token(b, 0), get(b"a")).unwrap_err();
    assert_eq!(rejected.reason, Rejection::Full);
    assert_eq!(rejected.operation, get(b"a"));
    assert_eq!(router.usage().outstanding, 1);
    drop(owners);
    assert!(matches!(
        router.receive(0, WAIT).unwrap().unwrap().outcome,
        Outcome::OwnerFailed
    ));
    assert_eq!(router.usage().outstanding, 0);
}
#[test]
fn credited_completed_reply_bounds_admission_and_orders_connection() {
    let (router, owners) = Router::new(Config {
        credits: 1,
        ..config()
    })
    .unwrap();
    let a = router.connect(0).unwrap();
    let b = router.connect(0).unwrap();
    let workers: Vec<_> = owners
        .into_iter()
        .map(|o| thread::spawn(move || o.run(|_| Outcome::Value(None))))
        .collect();
    router.submit(token(a, 1), get(b"a")).unwrap();
    assert_eq!(
        router.submit(token(a, 2), get(b"b")).unwrap_err().reason,
        Rejection::Busy
    );
    assert_eq!(
        router.submit(token(b, 1), get(b"b")).unwrap_err().reason,
        Rejection::Full
    );
    let first = router.receive(0, WAIT).unwrap().unwrap();
    assert_eq!(first.token, token(a, 1));
    // Repeated IDs are allowed after completion: IDs are not deduplication.
    router.submit(token(a, 1), get(b"b")).unwrap();
    router.stop();
    for worker in workers {
        assert!(worker.join().unwrap());
    }
    assert_eq!(router.usage().outstanding, 1);
    assert_eq!(router.receive(0, WAIT).unwrap().unwrap().token, token(a, 1));
}
#[test]
fn idle_owner_wakes_and_disconnect_retains_running_credit_until_completion() {
    let (router, mut owners) = Router::new(Config {
        shards: 1,
        ingresses: 1,
        connections: 1,
        ..config()
    })
    .unwrap();
    let connection = router.connect(0).unwrap();
    let (started_tx, started_rx) = mpsc::channel();
    let (finish_tx, finish_rx) = mpsc::channel();
    let worker = thread::spawn(move || {
        owners.remove(0).run(|_| {
            started_tx.send(()).unwrap();
            finish_rx.recv().unwrap();
            Outcome::Written(1)
        })
    });
    router.submit(token(connection, 3), get(b"idle")).unwrap();
    started_rx.recv_timeout(WAIT).unwrap(); // Explicit wakeup, no network traffic.
    router.disconnect(connection).unwrap();
    assert_eq!(router.usage().outstanding, 1);
    assert_eq!(router.connect(0).unwrap_err(), Rejection::Full);
    router.stop();
    finish_tx.send(()).unwrap();
    assert!(worker.join().unwrap());
    assert_eq!(router.usage().outstanding, 0);
    assert_eq!(router.usage().retired_replies, 1);
    let next = router.connect(0).unwrap();
    assert!(next.generation > connection.generation);
    assert_eq!(
        router.disconnect(connection).unwrap_err(),
        Rejection::Closed
    );
}
#[test]
fn closed_generation_never_receives_stale_reply_and_shutdown_does_not_wait_for_consumption() {
    let (router, owners) = Router::new(config()).unwrap();
    let a = router.connect(0).unwrap();
    router.submit(token(a, 5), get(b"a")).unwrap();
    router.stop();
    for owner in owners {
        assert!(owner.run(|_| Outcome::Written(5)));
    }
    assert_eq!(router.usage().queued_replies, 1);
    router.disconnect(a).unwrap();
    assert_eq!(router.usage().retired_replies, 1);
    assert_eq!(router.usage().outstanding, 0);
    let next = router.connect(0).unwrap();
    assert_ne!(next.generation, a.generation);
    assert!(router.receive(0, Duration::ZERO).unwrap().is_none());
}
#[test]
fn panic_reports_uncertainty_and_drains_all_accepted_credits() {
    let (router, owners) = Router::new(Config {
        shards: 1,
        ..config()
    })
    .unwrap();
    for i in 0..2 {
        router
            .submit(token(router.connect(i).unwrap(), 1), get(b"hot"))
            .unwrap();
    }
    assert!(
        !owners
            .into_iter()
            .next()
            .unwrap()
            .run(|_| panic!("injected owner failure"))
    );
    for i in 0..2 {
        assert!(matches!(
            router.receive(i, WAIT).unwrap().unwrap().outcome,
            Outcome::OwnerFailed
        ));
    }
    assert_eq!(router.usage().outstanding, 0);
}
#[test]
fn oversized_command_rejected_before_admission() {
    let (router, _owners) = Router::new(config()).unwrap();
    let a = router.connect(0).unwrap();
    let request = Operation::Put(
        b"k".as_slice().into(),
        vec![0; stratum_format::MAX_VALUE_BYTES + 1].into(),
    );
    assert_eq!(
        router.submit(token(a, 0), request).unwrap_err().reason,
        Rejection::Invalid
    );
    assert_eq!(router.usage().outstanding, 0);
    assert_eq!(
        config().payload_bound().unwrap(),
        4 * (4096 + 2 * 1_048_576)
    );
}

#[test]
fn stalled_shard_does_not_hold_global_write_lock() {
    let (router, owners) = Router::new(config()).unwrap();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let mut owners = owners.into_iter();
    let zero = owners.next().unwrap();
    let one = owners.next().unwrap();
    let first = thread::spawn(move || {
        zero.run(|_| {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Outcome::Written(1)
        })
    });
    let second = thread::spawn(move || one.run(|_| Outcome::Written(1)));
    let a = router.connect(0).unwrap();
    let b = router.connect(1).unwrap();
    assert_eq!(router.shard(b"a"), 0);
    assert_eq!(router.shard(b"b"), 1);
    router.submit(token(a, 1), get(b"a")).unwrap();
    started_rx.recv_timeout(WAIT).unwrap();
    router.submit(token(b, 1), get(b"b")).unwrap();
    assert_eq!(router.receive(1, WAIT).unwrap().unwrap().shard, 1);
    router.stop();
    release_tx.send(()).unwrap();
    assert!(first.join().unwrap());
    assert!(second.join().unwrap());
    assert_eq!(router.receive(0, WAIT).unwrap().unwrap().shard, 0);
}

#[test]
fn typed_indeterminate_storage_error_survives_routing_without_retry() {
    let (router, owners) = Router::new(Config {
        shards: 1,
        ..config()
    })
    .unwrap();
    let connection = router.connect(1).unwrap();
    router
        .submit(
            token(connection, 4),
            Operation::Put(b"k".as_slice().into(), b"v".as_slice().into()),
        )
        .unwrap();
    router.stop();
    let mut executions = 0;
    owners.into_iter().next().unwrap().run(|_| {
        executions += 1;
        Outcome::Storage(stratum_background::Error::Engine(
            stratum_engine::Error::Indeterminate(Box::new(stratum_engine::Error::Poisoned)),
        ))
    });
    assert_eq!(executions, 1);
    assert!(matches!(
        router.receive(1, WAIT).unwrap().unwrap().outcome,
        Outcome::Storage(stratum_background::Error::Engine(
            stratum_engine::Error::Indeterminate(_)
        ))
    ));
}
