use std::fs;
use std::io::{BufRead, BufReader, Write};
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;
use std::time::{SystemTime, UNIX_EPOCH};

struct Scratch(PathBuf);

impl Scratch {
    fn new(label: &str) -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let parent =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scratch/replicated-process");
        fs::create_dir_all(&parent).expect("scratch parent");
        let path = parent.join(format!(
            "stratum-replicated-process-{label}-{}-{nonce}",
            std::process::id()
        ));
        fs::create_dir(&path).expect("scratch");
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn run(mode: &str, root: &Path) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_replicated-crash"))
        .arg(mode)
        .arg(root)
        .output()
        .expect("run child")
}

fn success(mode: &str, root: &Path) -> String {
    let output = run(mode, root);
    assert!(
        output.status.success(),
        "{mode}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).expect("UTF-8 output")
}

fn kill_at_boundary(mode: &str, root: &Path, expected: &str) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_replicated-crash"))
        .arg(mode)
        .arg(root)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn crash child");
    let stdout = child.stdout.take().expect("child stdout");
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let result = reader.read_line(&mut line).map(|_| line);
        let _ = sender.send(result);
    });
    let received = match receiver.recv_timeout(Duration::from_secs(15)) {
        Ok(received) => received,
        Err(error) => {
            kill_and_reap(&mut child);
            panic!("bounded wait for crash boundary failed: {error}");
        }
    };
    let line = match received {
        Ok(line) => line,
        Err(error) => {
            kill_and_reap(&mut child);
            panic!("read boundary failed: {error}");
        }
    };
    if line.trim() != format!("BOUNDARY {expected}") {
        kill_and_reap(&mut child);
        panic!("wrong boundary signal: {line:?}");
    }
    child.kill().expect("SIGKILL child at boundary");
    let status = child.wait().expect("reap killed child");
    #[cfg(unix)]
    assert_eq!(status.signal(), Some(9), "child was not killed by SIGKILL");
    #[cfg(not(unix))]
    assert!(!status.success(), "child unexpectedly exited successfully");
}

fn kill_and_reap(child: &mut std::process::Child) {
    let _ = child.kill();
    let _ = child.wait();
}

fn publish_ack_oracle(root: &Path, seed_output: &str) {
    let index = seed_output
        .trim()
        .strip_prefix("seed_ack_index=")
        .expect("seed index");
    let path = root.join("ack-oracle");
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .expect("create ACK oracle");
    writeln!(file, "{index}:737461626c65").expect("write ACK oracle");
    file.sync_all().expect("sync ACK oracle");
    fs::File::open(root)
        .expect("open oracle parent")
        .sync_all()
        .expect("sync oracle parent");
}

#[test]
fn kill_after_lsm_sync_replays_from_file_raft_and_deduplicates_after_leader_change() {
    let scratch = Scratch::new("apply");
    let seed = success("seed", &scratch.0);
    assert!(seed.contains("seed_ack_index="));
    publish_ack_oracle(&scratch.0, &seed);
    kill_at_boundary(
        "crash-apply",
        &scratch.0,
        "after-lsm-sync-before-checkpoint",
    );
    let recovered = success("verify-apply", &scratch.0);
    assert!(recovered.contains("recovered_ack_index="));
}

#[test]
fn kill_at_both_snapshot_publication_boundaries_never_overlays_old_state() {
    for boundary in ["crash-snapshot-generation", "crash-snapshot-current"] {
        let scratch = Scratch::new(boundary);
        success("seed-snapshot", &scratch.0);
        let expected = if boundary == "crash-snapshot-generation" {
            "after-generation-before-current"
        } else {
            "after-current-before-cleanup"
        };
        kill_at_boundary(boundary, &scratch.0, expected);
        let recovered = success("verify-snapshot", &scratch.0);
        assert!(recovered.contains("snapshot_index="));
    }
}
