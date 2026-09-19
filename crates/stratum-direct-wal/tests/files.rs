use std::{
    collections::BTreeMap,
    fs::{self, File},
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use stratum_direct_wal::*;
use stratum_format::{Codec, RecordRef};
fn directory(name: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
    fs::create_dir_all(&root).unwrap();
    let dir = root.join(format!(
        "direct-wal-{name}-{}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir(&dir).unwrap();
    dir
}
fn history(mode: Mode, path: PathBuf) -> Vec<(u64, Vec<u8>, Option<Vec<u8>>)> {
    let mut w = Writer::open(
        FileBackend::open(&path, mode).unwrap(),
        Config::default(),
        |_| Ok(()),
    )
    .unwrap();
    for s in 1..=200 {
        let value = [s as u8; 37];
        let key = [(s % 13) as u8];
        let r = Codec::default()
            .encode(RecordRef {
                sequence: s,
                key: &key,
                value: if s % 5 == 0 { None } else { Some(&value) },
            })
            .unwrap();
        w.admit(r, Duration::ZERO).unwrap();
        if s % 9 == 0 {
            assert_eq!(
                w.flush().unwrap(),
                Some(Ack {
                    first: s - 8,
                    last: s
                })
            );
        }
    }
    assert_eq!(w.shutdown().unwrap().unwrap().last, 200);
    drop(w);
    let mut records = vec![];
    let w = Writer::open(
        FileBackend::open(&path, mode).unwrap(),
        Config::default(),
        |r| {
            records.push((r.sequence, r.key.to_vec(), r.value.map(<[u8]>::to_vec)));
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(w.metrics().durable_sequence, 200);
    drop(w);
    records
}
#[test]
fn buffered_wal_differential_oracle_and_file_lock() {
    let dir = directory("oracle");
    let records = history(
        Mode::Buffered {
            group_alignment: 4096,
        },
        dir.join("group.wal"),
    );
    let mut baseline = stratum_wal::Engine::open_or_recover(
        dir.join("buffered"),
        stratum_storage::Limits::default(),
    )
    .unwrap();
    let mut expected = BTreeMap::new();
    for (s, k, v) in records {
        let seq = if let Some(v) = v {
            let seq = baseline.put(&k, &v).unwrap();
            expected.insert(k, v);
            seq
        } else {
            expected.remove(&k);
            baseline.delete(&k).unwrap()
        };
        assert_eq!(seq.as_u64(), s);
    }
    drop(baseline);
    let baseline = stratum_wal::Engine::open_or_recover(
        dir.join("buffered"),
        stratum_storage::Limits::default(),
    )
    .unwrap();
    for key in 0..13u8 {
        assert_eq!(
            baseline.get(&[key]).unwrap(),
            expected.get([key].as_slice()).cloned()
        );
    }
    let path = dir.join("locked");
    let owner = FileBackend::open(
        &path,
        Mode::Buffered {
            group_alignment: 4096,
        },
    )
    .unwrap();
    assert!(
        FileBackend::open(
            &path,
            Mode::Buffered {
                group_alignment: 4096
            }
        )
        .is_err()
    );
    drop(owner);
}
#[test]
fn actual_direct_probe_and_equivalent_history() {
    let dir = directory("direct");
    let path = dir.join("probe.wal");
    let backend = match FileBackend::open(&path, Mode::Direct) {
        Ok(b) => b,
        Err(e @ Error::Unsupported(_)) => {
            println!("DIRECT_UNSUPPORTED actual probe: {e}");
            assert!(
                std::env::var_os("STRATUM_REQUIRE_DIRECT").is_none(),
                "required direct probe failed: {e}"
            );
            return;
        }
        Err(e) => panic!("direct probe I/O failure: {e}"),
    };
    let a = backend.alignment();
    println!(
        "DIRECT_DISCOVERED memory={} offset={}",
        a.memory(),
        a.offset()
    );
    drop(backend);
    let direct = history(Mode::Direct, path.clone());
    let buffered = history(
        Mode::Buffered {
            group_alignment: a.offset(),
        },
        dir.join("buffered.wal"),
    );
    assert_eq!(direct, buffered);
    let r = inspect(&mut File::open(&path).unwrap(), |_| Ok(())).unwrap();
    println!("DIRECT_TESTED {r:?}");
}
#[test]
fn pending_drop_never_writes_and_reopen_append() {
    let dir = directory("drop");
    let path = dir.join("group.wal");
    let mode = Mode::Buffered {
        group_alignment: 512,
    };
    let mut w = Writer::open(
        FileBackend::open(&path, mode).unwrap(),
        Config::default(),
        |_| Ok(()),
    )
    .unwrap();
    w.admit(
        Codec::default()
            .encode(RecordRef {
                sequence: 1,
                key: b"k",
                value: None,
            })
            .unwrap(),
        Duration::ZERO,
    )
    .unwrap();
    drop(w);
    assert_eq!(fs::metadata(&path).unwrap().len(), 0);
    for sequence in 1..=3 {
        let mut w = Writer::open(
            FileBackend::open(&path, mode).unwrap(),
            Config::default(),
            |_| Ok(()),
        )
        .unwrap();
        assert_eq!(w.metrics().durable_sequence, sequence - 1);
        w.admit(
            Codec::default()
                .encode(RecordRef {
                    sequence,
                    key: b"k",
                    value: None,
                })
                .unwrap(),
            Duration::ZERO,
        )
        .unwrap();
        w.shutdown().unwrap();
    }
    assert_eq!(fs::metadata(path).unwrap().len(), 1536);
}
