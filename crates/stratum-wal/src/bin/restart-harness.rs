//! External acknowledged-history ledger with forced process termination.
use std::{
    error::Error,
    fs::{self, File},
    io::{BufRead, BufReader, Write},
    path::Path,
    process::{Child, Command, Stdio},
    sync::mpsc,
    time::{Duration, Instant},
};
use stratum_storage::Limits;
use stratum_wal::{Engine, Stage};
type Result<T> = std::result::Result<T, Box<dyn Error>>;
const STAGES: [&str; 8] = [
    "prepared",
    "append-start",
    "append-complete",
    "sync-start",
    "sync-complete",
    "publish-start",
    "published",
    "acknowledged",
];
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("worker") => worker(Path::new(&args[2]), &args[3]),
        Some("matrix") => matrix(Path::new(
            args.get(2).ok_or("matrix requires a fresh output path")?,
        )),
        Some("lock-probe") => {
            if !matches!(
                Engine::open_or_recover(&args[2], Limits::default()),
                Err(stratum_wal::Error::Locked)
            ) {
                return Err("lock exclusion failed".into());
            }
            Ok(())
        }
        _ => Err("usage: restart-harness matrix <fresh-path>".into()),
    }
}
fn line(text: &str) {
    println!("{text}");
    std::io::stdout().flush().expect("flush diagnostic pipe");
}
fn pause(stage: &str) -> ! {
    line(&format!("BOUNDARY {stage}"));
    loop {
        std::thread::park();
    }
}
fn worker(path: &Path, target: &str) -> Result<()> {
    let mut e = Engine::open_or_recover(path, Limits::default())?;
    e.put(b"a", b"one")?;
    line("ACK 1");
    e.put(b"b", b"")?;
    line("ACK 2");
    e.delete(b"a")?;
    line("ACK 3");
    e.mutate_observed(b"c", Some(b"three"), |s: Stage| {
        if s.name() == target {
            pause(target);
        }
    })?;
    line("ACK 4");
    if target == "acknowledged" {
        pause(target);
    }
    Err("worker did not reach requested boundary".into())
}
struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn matrix(root: &Path) -> Result<()> {
    // Fresh, never silently overwrite an earlier experiment or database.
    fs::create_dir(root)?;
    let exe = std::env::current_exe()?;
    println!(
        "stage,acknowledged,recovered_sequence,recovered_records,truncated_bytes,kill_to_recover_us"
    );
    for stage in STAGES {
        let path = root.join(stage);
        let mut ledger = File::create_new(root.join(format!("{stage}.acks")))?;
        let child = Command::new(&exe)
            .arg("worker")
            .arg(&path)
            .arg(stage)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()?;
        let mut child = ChildGuard(child);
        let stdout = child.0.stdout.take().ok_or("missing child stdout")?;
        let (tx, rx) = mpsc::channel();
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        let mut acks = vec![];
        loop {
            let line = rx.recv_timeout(Duration::from_secs(20))??;
            if let Some(id) = line.strip_prefix("ACK ") {
                let id: u64 = id.parse()?;
                if id != acks.len() as u64 + 1 {
                    return Err("noncontiguous acknowledgment ledger".into());
                }
                acks.push(id);
                writeln!(ledger, "{id}")?;
                ledger.sync_all()?;
            } else if line == format!("BOUNDARY {stage}") {
                break;
            } else {
                return Err(format!("unexpected worker output: {line}").into());
            }
        }
        let started = Instant::now();
        child.0.kill()?;
        let status = child.0.wait()?;
        if status.success() {
            return Err("worker exited successfully instead of being killed".into());
        }
        reader.join().map_err(|_| "reader panicked")?;
        let e = Engine::open_or_recover(&path, Limits::default())?;
        let elapsed = started.elapsed().as_micros();
        let seq = e.last_sequence().as_u64();
        let expected_ack = if stage == "acknowledged" { 4 } else { 3 };
        if acks.len() != expected_ack {
            return Err("wrong acknowledgment count".into());
        }
        if seq < expected_ack as u64 || seq > 4 {
            return Err("recovery violated acknowledgment prefix".into());
        }
        if e.get(b"a")?.is_some()
            || e.get(b"b")? != Some(vec![])
            || e.get(b"c")?
                != if seq == 4 {
                    Some(b"three".to_vec())
                } else {
                    None
                }
        {
            return Err("recovered state differs from operation history".into());
        }
        if e.iter()?.count() != if seq == 4 { 3 } else { 2 } {
            return Err("invented key".into());
        }
        let report = e.recovery();
        // A separate process must also fail to acquire ownership while this owner lives.
        let locked = Command::new(&exe).arg("lock-probe").arg(&path).status()?;
        if !locked.success() {
            return Err("subprocess lock probe failed".into());
        }
        drop(e);
        let mut e = Engine::open_or_recover(&path, Limits::default())?;
        if e.last_sequence().as_u64() != seq || e.recovery().truncated_bytes != 0 {
            return Err("second recovery changed prefix".into());
        }
        if e.put(b"after", b"restart")?.as_u64() != seq + 1 {
            return Err("append did not resume above prefix".into());
        }
        drop(e);
        let e = Engine::open_or_recover(&path, Limits::default())?;
        if e.get(b"after")? != Some(b"restart".to_vec()) {
            return Err("post-recovery append lost".into());
        }
        println!(
            "{stage},{},{seq},{},{},{elapsed}",
            acks.len(),
            report.records,
            report.truncated_bytes
        );
    }
    Ok(())
}
