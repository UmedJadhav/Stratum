//! Child-process crash driver for replicated recovery testing.

use std::io::{self, Write};
use std::path::{Path, PathBuf};

use stratum_consensus::{Command, NodeId, RequestId};
use stratum_engine::Options;
use stratum_replicated::{ApplyStage, ReplicatedCluster, SnapshotStage};

fn main() {
    if let Err(error) = run() {
        eprintln!("replicated-crash: {error}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut arguments = std::env::args_os().skip(1);
    let mode = arguments.next().ok_or("missing mode")?;
    let base = PathBuf::from(arguments.next().ok_or("missing root")?);
    if arguments.next().is_some() {
        return Err("unexpected argument".into());
    }
    if !base.exists() {
        std::fs::create_dir(&base)?;
    }
    match mode.to_str().ok_or("mode is not UTF-8")? {
        "seed" => seed(&base),
        "crash-apply" => crash_apply(&base),
        "verify-apply" => verify_apply(&base),
        "seed-snapshot" => seed_snapshot(&base),
        "crash-snapshot-generation" => crash_snapshot(&base, SnapshotStage::GenerationPublished),
        "crash-snapshot-current" => crash_snapshot(&base, SnapshotStage::CurrentPublished),
        "verify-snapshot" => verify_snapshot(&base),
        _ => Err("unknown mode".into()),
    }
}

fn roots(base: &Path) -> ([PathBuf; 3], [PathBuf; 3]) {
    (
        [base.join("c0"), base.join("c1"), base.join("c2")],
        [base.join("a0"), base.join("a1"), base.join("a2")],
    )
}

fn open(base: &Path) -> Result<ReplicatedCluster, Box<dyn std::error::Error>> {
    let (consensus, application) = roots(base);
    Ok(ReplicatedCluster::open(
        [&consensus[0], &consensus[1], &consensus[2]],
        [&application[0], &application[1], &application[2]],
        0x27,
        256,
        64,
        Options::default(),
    )?)
}

fn node(raw: u8) -> Result<NodeId, Box<dyn std::error::Error>> {
    Ok(NodeId::new(raw)?)
}

fn request(serial: u64) -> Result<RequestId, Box<dyn std::error::Error>> {
    Ok(RequestId::new(0x27, serial)?)
}

fn seed(base: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let mut cluster = open(base)?;
    cluster.elect(node(0)?)?;
    let ack = cluster.mutate(
        node(0)?,
        request(1)?,
        Command::Put(b"seed".to_vec(), b"stable".to_vec()),
    )?;
    println!("seed_ack_index={}", ack.index.0);
    Ok(())
}

fn crash_apply(base: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let mut cluster = open(base)?;
    cluster.elect(node(0)?)?;
    let _ = cluster.mutate_observed(
        node(0)?,
        request(2)?,
        Command::Put(vec![0, 255], Vec::new()),
        |stage| {
            if stage == ApplyStage::EngineSynced {
                signal_boundary("after-lsm-sync-before-checkpoint");
            }
        },
    )?;
    Err("crash boundary was not reached".into())
}

fn verify_apply(base: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let mut cluster = open(base)?;
    cluster.elect(node(1)?)?;
    let oracle = std::fs::read_to_string(base.join("ack-oracle"))?;
    let (index, expected_hex) = oracle.trim().split_once(':').ok_or("bad ACK oracle")?;
    let original = cluster.mutate(
        node(1)?,
        request(1)?,
        Command::Put(b"seed".to_vec(), b"stable".to_vec()),
    )?;
    if original.index.0 != index.parse::<u64>()? || expected_hex != "737461626c65" {
        return Err("durable ACK oracle did not match deduplicated result".into());
    }
    let ack = cluster.mutate(
        node(1)?,
        request(2)?,
        Command::Put(vec![0, 255], Vec::new()),
    )?;
    if cluster.read(node(1)?, &[0, 255])? != Some(Vec::new()) {
        return Err("binary empty value was not recovered".into());
    }
    if cluster.read(node(1)?, b"seed")? != Some(b"stable".to_vec()) {
        return Err("previous acknowledged value was lost".into());
    }
    println!(
        "recovered_ack_index={} local_sequence={}",
        ack.index.0, ack.local_sequence
    );
    Ok(())
}

fn seed_snapshot(base: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let mut cluster = open(base)?;
    cluster.elect(node(0)?)?;
    cluster.mutate(
        node(0)?,
        request(10)?,
        Command::Put(b"removed".to_vec(), b"old".to_vec()),
    )?;
    cluster.mutate(
        node(0)?,
        request(11)?,
        Command::Put(b"empty".to_vec(), Vec::new()),
    )?;
    Ok(())
}

fn crash_snapshot(
    base: &Path,
    target_boundary: SnapshotStage,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut cluster = open(base)?;
    cluster.elect(node(2)?)?;
    cluster.mutate(node(2)?, request(12)?, Command::Delete(b"removed".to_vec()))?;
    let _ = cluster.compact_observed(node(2)?, |stage| {
        if stage == target_boundary {
            signal_boundary(match stage {
                SnapshotStage::GenerationPublished => "after-generation-before-current",
                SnapshotStage::CurrentPublished => "after-current-before-cleanup",
            });
        }
    })?;
    Err("snapshot crash boundary was not reached".into())
}

fn signal_boundary(name: &str) -> ! {
    println!("BOUNDARY {name}");
    io::stdout().flush().expect("flush boundary signal");
    loop {
        std::thread::park();
    }
}

fn verify_snapshot(base: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let mut cluster = open(base)?;
    cluster.elect(node(2)?)?;
    if cluster.read(node(2)?, b"removed")?.is_some() {
        return Err("snapshot overlay resurrected deleted key".into());
    }
    if cluster.read(node(2)?, b"empty")? != Some(Vec::new()) {
        return Err("snapshot lost exact empty value".into());
    }
    let checkpoint = cluster.store_mut(node(2)?).checkpoint();
    if checkpoint.snapshot_identity == 0 {
        return Err("snapshot identity was not published".into());
    }
    println!(
        "snapshot_index={} identity={} generation={}",
        checkpoint.index.0, checkpoint.snapshot_identity, checkpoint.generation
    );
    Ok(())
}
