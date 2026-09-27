//! One process-owned Raft member plus real LSM for the loopback cluster.

use std::net::SocketAddr;
use std::path::PathBuf;

use stratum_consensus::NodeId;
use stratum_engine::Options;
use stratum_replicated::process::{ProcessConfig, run};

fn main() {
    if let Err(error) = execute() {
        eprintln!("replicated-node: {error}");
        std::process::exit(1);
    }
}

fn execute() -> Result<(), Box<dyn std::error::Error>> {
    let mut arguments = std::env::args().skip(1);
    let node = NodeId::new(parse(&mut arguments, "node ID")?)?;
    let cluster = parse(&mut arguments, "cluster ID")?;
    let peers: [SocketAddr; 3] = [
        parse(&mut arguments, "peer 0 address")?,
        parse(&mut arguments, "peer 1 address")?,
        parse(&mut arguments, "peer 2 address")?,
    ];
    let consensus_root = PathBuf::from(arguments.next().ok_or("missing consensus root")?);
    let application_root = PathBuf::from(arguments.next().ok_or("missing application root")?);
    if arguments.next().is_some() {
        return Err("unexpected argument".into());
    }
    run(ProcessConfig {
        cluster,
        node,
        peers,
        consensus_root,
        application_root,
        snapshot_chunk_bytes: 64,
        engine: Options::default(),
    })?;
    Ok(())
}

fn parse<T: std::str::FromStr>(
    arguments: &mut impl Iterator<Item = String>,
    name: &'static str,
) -> Result<T, Box<dyn std::error::Error>>
where
    T::Err: std::error::Error + 'static,
{
    Ok(arguments.next().ok_or(name)?.parse()?)
}
