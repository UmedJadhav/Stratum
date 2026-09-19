use std::{
    fs::{self, File},
    io::{BufRead, BufReader, Write},
    path::PathBuf,
    process::{Command, Stdio},
    sync::mpsc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use stratum_direct_wal::*;
use stratum_format::{Codec, RecordRef};
#[test]
fn process_kill_ack_ledger_and_restart_twice() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../scratch")
        .join(format!(
            "direct-wal-kills-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
    fs::create_dir_all(&root).unwrap();
    for direct in [false, true] {
        let mode = if direct {
            Mode::Direct
        } else {
            Mode::Buffered {
                group_alignment: 4096,
            }
        };
        if direct {
            match FileBackend::open(root.join("probe"), mode) {
                Ok(b) => drop(b),
                Err(Error::Unsupported(e)) => {
                    println!("DIRECT_KILLS_UNSUPPORTED {e}");
                    continue;
                }
                Err(e) => panic!("direct probe failed: {e}"),
            }
        }
        for boundary in [
            "before-submit",
            "write-complete",
            "before-sync",
            "after-sync",
            "prefix-published",
            "returned",
        ] {
            let path = root.join(format!("{direct}-{boundary}.wal"));
            let mut ledger =
                File::create_new(root.join(format!("{direct}-{boundary}.acks"))).unwrap();
            let mut child = Command::new(env!("CARGO_BIN_EXE_direct-wal"))
                .arg("child")
                .arg(&path)
                .arg(boundary)
                .arg(if direct { "direct" } else { "buffered" })
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap();
            let out = child.stdout.take().unwrap();
            let (tx, rx) = mpsc::channel();
            let reader = std::thread::spawn(move || {
                for line in BufReader::new(out).lines() {
                    if tx.send(line.unwrap()).is_err() {
                        break;
                    }
                }
            });
            let mut acknowledged = 0;
            loop {
                let line = match rx.recv_timeout(Duration::from_secs(20)) {
                    Ok(line) => line,
                    Err(e) => {
                        let _ = child.kill();
                        let _ = child.wait();
                        panic!("child did not pause: {e}")
                    }
                };
                if let Some(s) = line.strip_prefix("ACK ") {
                    acknowledged = s.parse::<u64>().unwrap();
                    writeln!(ledger, "{acknowledged}").unwrap();
                    ledger.sync_all().unwrap();
                }
                if line.starts_with("PAUSE ") {
                    break;
                }
            }
            child.kill().unwrap();
            child.wait().unwrap();
            reader.join().unwrap();
            let mut recovered = 0;
            for _ in 0..2 {
                let mut records = vec![];
                let w = Writer::open(
                    FileBackend::open(&path, mode).unwrap(),
                    Config::default(),
                    |r| {
                        records.push(r.sequence);
                        assert_eq!(r.key, r.sequence.to_le_bytes());
                        assert_eq!(r.value, Some([42; 128].as_slice()));
                        Ok(())
                    },
                )
                .unwrap();
                recovered = w.metrics().durable_sequence;
                assert!(recovered >= acknowledged);
                assert!(recovered == 1 || recovered == 3);
                assert_eq!(records, (1..=recovered).collect::<Vec<_>>());
            }
            let mut w = Writer::open(
                FileBackend::open(&path, mode).unwrap(),
                Config::default(),
                |_| Ok(()),
            )
            .unwrap();
            let next = recovered + 1;
            w.admit(
                Codec::default()
                    .encode(RecordRef {
                        sequence: next,
                        key: b"after-restart",
                        value: None,
                    })
                    .unwrap(),
                Duration::ZERO,
            )
            .unwrap();
            assert_eq!(w.shutdown().unwrap().unwrap().last, next);
            drop(w);
            let w = Writer::open(
                FileBackend::open(&path, mode).unwrap(),
                Config::default(),
                |_| Ok(()),
            )
            .unwrap();
            assert_eq!(w.metrics().durable_sequence, next);
            println!(
                "PROCESS_KILL direct={direct} boundary={boundary} ack={acknowledged} recovered={recovered} appended={next}"
            );
        }
    }
    println!("LEDGERS {}", root.display());
}
