use std::{
    collections::BTreeMap,
    fs,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use stratum_shard::{durable::Durable, routing::*};
static NEXT: AtomicU64 = AtomicU64::new(0);
fn path(label: &str) -> PathBuf {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
    fs::create_dir_all(&root).unwrap();
    root.join(format!(
        "shard-{label}-{}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
}
fn config() -> Config {
    Config {
        shards: 2,
        ingresses: 2,
        inbox: 2,
        credits: 2,
        connections: 3,
    }
}
fn command(router: &Router, connection: Connection, id: u64, operation: Operation) -> Reply {
    router
        .submit(
            Token {
                connection,
                request_id: id,
            },
            operation,
        )
        .unwrap();
    router
        .receive(connection.ingress, Duration::from_secs(10))
        .unwrap()
        .expect("explicit owner wakeup")
}
#[test]
fn wrong_ingress_hot_skew_order_and_reopen_match_independent_map() {
    let path = path("oracle");
    let service = Durable::open(&path, config(), &[2, 17], 32).unwrap();
    assert_eq!(service.foreground_threads(), 2);
    assert_eq!(service.background_threads(), 2);
    let router = service.router();
    let connections = [router.connect(0).unwrap(), router.connect(1).unwrap()];
    let mut oracle = BTreeMap::new();
    let mut sequence = [0; 2];
    let mut seed = 0x17abcdu64;
    for id in 0..128 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let key = if id % 4 != 0 {
            b"hot".to_vec()
        } else {
            vec![(seed % 16) as u8]
        };
        let owner = router.shard(&key);
        let value = seed.to_le_bytes().to_vec();
        let ingress = 1 - owner;
        let reply = command(
            &router,
            connections[ingress],
            id,
            Operation::Put(key.clone().into(), value.clone().into()),
        );
        match reply.outcome {
            Outcome::Written(s) => {
                sequence[owner] += 1;
                assert_eq!(s, sequence[owner]);
                oracle.insert(key.clone(), value.clone());
            }
            Outcome::Storage(stratum_background::Error::Backpressure) => continue,
            other => panic!("unexpected {other:?}"),
        }
        let read = command(&router, connections[owner], id, Operation::Get(key.into()));
        assert_eq!(read.shard, owner);
        assert!(matches!(read.outcome,Outcome::Value(Some(v)) if v.as_ref() == value));
    }
    for report in service.shutdown().unwrap() {
        assert!(report.healthy);
        assert!(report.storage.failures.is_empty());
    }
    assert_eq!(router.usage().outstanding, 0);
    // CPU placement may change, but count/hash and key ownership remain fixed.
    for _ in 0..2 {
        let service = Durable::open(&path, config(), &[5, 31], 32).unwrap();
        let router = service.router();
        let connections = [router.connect(0).unwrap(), router.connect(1).unwrap()];
        for (id, (key, value)) in oracle.iter().enumerate() {
            let ingress = 1 - router.shard(key);
            assert!(
                matches!(command(&router,connections[ingress],id as u64,Operation::Get(key.clone().into())).outcome, Outcome::Value(Some(v)) if v.as_ref()==value)
            );
        }
        for report in service.shutdown().unwrap() {
            assert!(report.storage.failures.is_empty());
        }
    }
}
#[test]
fn configuration_and_incompatible_reopen_preserve_existing_data() {
    let path = path("identity");
    assert!(Durable::open(&path, config(), &[2, 2], 32).is_err());
    assert!(!path.exists());
    assert!(Durable::open(&path, config(), &[2, 3], 0).is_err());
    assert!(!path.exists());
    let service = Durable::open(&path, config(), &[2, 3], 32).unwrap();
    assert!(Durable::open(&path, config(), &[2, 3], 32).is_err()); // root lease
    let router = service.router();
    let connection = router.connect(0).unwrap();
    assert_eq!(router.shard(b"b"), 1);
    assert!(matches!(
        command(
            &router,
            connection,
            0,
            Operation::Put(
                b"b".as_slice().into(),
                b"preserve-history".as_slice().into()
            )
        )
        .outcome,
        Outcome::Written(1)
    ));
    service.shutdown().unwrap();
    let before = fs::read(path.join("IDENTITY")).unwrap();
    assert!(
        Durable::open(
            &path,
            Config {
                shards: 1,
                ..config()
            },
            &[2],
            32
        )
        .is_err()
    );
    assert_eq!(fs::read(path.join("IDENTITY")).unwrap(), before);
    fs::rename(path.join("shard-1"), path.join("preserved-shard-1")).unwrap();
    assert!(Durable::open(&path, config(), &[2, 3], 32).is_err());
    assert!(!path.join("shard-1").exists());
    fs::rename(path.join("preserved-shard-1"), path.join("shard-1")).unwrap();
    let service = Durable::open(&path, config(), &[2, 3], 32).unwrap();
    let router = service.router();
    let connection = router.connect(0).unwrap();
    assert!(
        matches!(command(&router,connection,0,Operation::Get(b"b".as_slice().into())).outcome,Outcome::Value(Some(v)) if v.as_ref()==b"preserve-history")
    );
    service.shutdown().unwrap();
}
#[test]
fn existing_unknown_directory_is_never_initialized() {
    let path = path("unknown");
    fs::create_dir(&path).unwrap();
    fs::write(path.join("keep"), b"user data").unwrap();
    assert!(Durable::open(&path, config(), &[2, 3], 32).is_err());
    assert_eq!(fs::read(path.join("keep")).unwrap(), b"user data");
    assert!(!path.join("OWNER").exists());
}
#[test]
fn failed_startup_releases_root_lease_without_destroying_siblings() {
    let path = path("failed-start");
    let service = Durable::open(&path, config(), &[2, 3], 32).unwrap();
    service.shutdown().unwrap();
    let catalog = path.join("shard-1/CATALOG");
    let original = fs::read(&catalog).unwrap();
    fs::write(&catalog, b"corrupt").unwrap();
    assert!(Durable::open(&path, config(), &[2, 3], 32).is_err());
    fs::write(&catalog, original).unwrap();
    Durable::open(&path, config(), &[2, 3], 32)
        .unwrap()
        .shutdown()
        .unwrap();
}
#[test]
fn storage_error_is_routed_without_becoming_absence_or_success() {
    let path = path("failure");
    let mut options = stratum_background::Options {
        workers: 1,
        outstanding: 2,
        ..Default::default()
    };
    options.engine.memory.max_payload_bytes = 32;
    let mut storage = stratum_background::Background::open(&path, options).unwrap();
    let (router, owners) = Router::new(Config {
        shards: 1,
        ..config()
    })
    .unwrap();
    let connection = router.connect(1).unwrap();
    let worker = thread::spawn(move || {
        let healthy = owners
            .into_iter()
            .next()
            .unwrap()
            .run(|op| stratum_shard::durable::execute(&mut storage, op));
        (healthy, storage.shutdown())
    });
    let reply = command(
        &router,
        connection,
        9,
        Operation::Put(b"key".as_slice().into(), vec![7; 64].into()),
    );
    assert!(matches!(reply.outcome, Outcome::Storage(_)));
    assert!(matches!(
        command(
            &router,
            connection,
            10,
            Operation::Get(b"key".as_slice().into())
        )
        .outcome,
        Outcome::Value(None)
    ));
    router.stop();
    assert!(worker.join().unwrap().0);
}
#[test]
fn drain_keeps_unconsumed_durable_reply_across_shutdown() {
    let path = path("drain");
    let service = Durable::open(&path, config(), &[2, 3], 32).unwrap();
    let router = service.router();
    let connection = router.connect(1).unwrap();
    router
        .submit(
            Token {
                connection,
                request_id: 42,
            },
            Operation::Put(b"a".as_slice().into(), b"durable".as_slice().into()),
        )
        .unwrap();
    service.shutdown().unwrap();
    assert_eq!(router.usage().outstanding, 1);
    assert!(matches!(
        router.receive(1, Duration::ZERO).unwrap().unwrap().outcome,
        Outcome::Written(1)
    ));
    let service = Durable::open(&path, config(), &[2, 3], 32).unwrap();
    let router = service.router();
    let connection = router.connect(0).unwrap();
    assert!(
        matches!(command(&router,connection,0,Operation::Get(b"a".as_slice().into())).outcome,Outcome::Value(Some(v)) if v.as_ref()==b"durable")
    );
    service.shutdown().unwrap();
}

#[test]
fn maintenance_failure_preserves_previous_ack_and_blocks_new_write() {
    let path = path("maintenance-failure");
    let options = stratum_background::Options {
        workers: 1,
        outstanding: 2,
        ..Default::default()
    };
    let mut storage = stratum_background::Background::open(&path, options).unwrap();
    storage.put(b"key", b"acknowledged").unwrap();
    storage.inject_fault(stratum_background::Fault::FileSync);
    assert!(storage.flush().unwrap());
    storage.drain();
    let (router, owners) = Router::new(Config {
        shards: 1,
        ..config()
    })
    .unwrap();
    let connection = router.connect(1).unwrap();
    let worker = thread::spawn(move || {
        owners
            .into_iter()
            .next()
            .unwrap()
            .run(|op| stratum_shard::durable::execute(&mut storage, op));
        storage.shutdown()
    });
    assert!(matches!(
        command(
            &router,
            connection,
            1,
            Operation::Put(b"key".as_slice().into(), b"unaccepted".as_slice().into())
        )
        .outcome,
        Outcome::Storage(stratum_background::Error::MaintenancePending)
    ));
    assert!(
        matches!(command(&router,connection,2,Operation::Get(b"key".as_slice().into())).outcome,Outcome::Value(Some(v)) if v.as_ref()==b"acknowledged")
    );
    router.stop();
    assert_eq!(worker.join().unwrap().failures.len(), 1);
    let mut reopened = stratum_background::Background::open(&path, options).unwrap();
    assert_eq!(reopened.get(b"key").unwrap().unwrap(), b"acknowledged");
    assert_eq!(reopened.last_sequence(), 1);
    assert!(reopened.shutdown().failures.is_empty());
}
#[test]
fn concurrent_hot_writes_have_one_shard_sequence_authority() {
    let path = path("concurrent-hot");
    let service = Durable::open(&path, config(), &[2, 7], 4096).unwrap();
    let router = service.router();
    let writers: Vec<_> = (0..2)
        .map(|ingress| {
            let router = router.clone();
            thread::spawn(move || {
                let connection = router.connect(ingress).unwrap();
                let mut results = Vec::new();
                for id in 0..32 {
                    let value = format!("writer-{ingress}-{id}").into_bytes();
                    let reply = command(
                        &router,
                        connection,
                        id,
                        Operation::Put(b"hot".as_slice().into(), value.clone().into()),
                    );
                    let Outcome::Written(sequence) = reply.outcome else {
                        panic!("unexpected outcome")
                    };
                    results.push((sequence, value));
                }
                router.disconnect(connection).unwrap();
                results
            })
        })
        .collect();
    let mut outcomes = Vec::new();
    for writer in writers {
        outcomes.extend(writer.join().unwrap());
    }
    outcomes.sort_by_key(|r| r.0);
    assert_eq!(
        outcomes.iter().map(|r| r.0).collect::<Vec<_>>(),
        (1..=64).collect::<Vec<_>>()
    );
    let c = router.connect(1 - router.shard(b"hot")).unwrap();
    assert!(
        matches!(command(&router,c,99,Operation::Get(b"hot".as_slice().into())).outcome,Outcome::Value(Some(v)) if v.as_ref()==outcomes.last().unwrap().1)
    );
    assert!(
        service
            .shutdown()
            .unwrap()
            .iter()
            .all(|r| r.storage.failures.is_empty())
    );
}
#[test]
fn partial_initialization_is_distinct_from_initialized_missing_history() {
    let pending = path("pending-init");
    fs::create_dir(&pending).unwrap();
    fs::write(
        pending.join("IDENTITY"),
        b"STRATUM-SHARDS-v1\nfnv1a64-v1\n2\n",
    )
    .unwrap();
    Durable::open(&pending, config(), &[2, 7], 32)
        .unwrap()
        .shutdown()
        .unwrap();
    assert!(
        fs::read(pending.join("IDENTITY"))
            .unwrap()
            .ends_with(b"READY\n")
    );
    let malformed = path("partial-ready");
    fs::create_dir(&malformed).unwrap();
    fs::write(
        malformed.join("IDENTITY"),
        b"STRATUM-SHARDS-v1\nfnv1a64-v1\n2\nREA",
    )
    .unwrap();
    assert!(Durable::open(&malformed, config(), &[2, 7], 32).is_err());
    assert!(!malformed.join("shard-0").exists());
}
