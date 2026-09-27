#![forbid(unsafe_code)]
use std::{net::TcpListener, path::PathBuf};
use stratum_demo::{Config, Demo, ReplicationConfig, serve};
fn main() {
    if let Err(error) = run() {
        eprintln!("stratum-demo: {error}");
        std::process::exit(1);
    }
}
fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut root = None;
    let mut port = None;
    let mut origin = None;
    let mut replica_cluster = None;
    let mut replica_peers = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--data-dir" if root.is_none() => {
                root = Some(PathBuf::from(
                    args.next().ok_or("--data-dir needs an absolute path")?,
                ))
            }
            "--port" if port.is_none() => {
                port = Some(args.next().ok_or("--port needs a number")?.parse::<u16>()?)
            }
            "--allow-origin" if origin.is_none() => {
                origin = Some(
                    args.next()
                        .ok_or("--allow-origin needs exact local http origin")?,
                )
            }
            "--replica-cluster" if replica_cluster.is_none() => {
                let value = args.next().ok_or("--replica-cluster needs decimal ID")?;
                if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
                    return Err("--replica-cluster must be unsigned ASCII decimal".into());
                }
                replica_cluster = Some(value.parse::<u64>()?);
            }
            "--replica-peers" if replica_peers.is_none() => {
                let value = args
                    .next()
                    .ok_or("--replica-peers needs three comma-separated socket addresses")?;
                if value.split(',').any(|address| {
                    address.rsplit(':').next().is_none_or(|port| {
                        port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit())
                    })
                }) {
                    return Err("replica ports must be ASCII decimal".into());
                }
                let peers = value
                    .split(',')
                    .map(str::parse::<std::net::SocketAddr>)
                    .collect::<Result<Vec<_>, _>>()?;
                replica_peers = Some(
                    <[std::net::SocketAddr; 3]>::try_from(peers)
                        .map_err(|_| "exactly three replica addresses required")?,
                );
            }
            "--help" => {
                println!(
                    "stratum-demo --data-dir /absolute/new-or-marked-root [--port 7878] [--allow-origin http://localhost:5173] [--replica-cluster ID --replica-peers ADDR0,ADDR1,ADDR2]"
                );
                return Ok(());
            }
            _ => return Err(format!("unknown/duplicate argument: {arg}").into()),
        }
    }
    let root = root.ok_or("explicit --data-dir required; existing unmarked roots are refused")?;
    let config = Config {
        bind: ([127, 0, 0, 1], port.unwrap_or(7878)).into(),
        allow_origin: origin,
    };
    config.validate()?;
    let replication = match (replica_cluster, replica_peers) {
        (None, None) => None,
        (Some(cluster), Some(peers)) => Some(ReplicationConfig::new(cluster, peers)?),
        _ => return Err("--replica-cluster and --replica-peers must be supplied together".into()),
    };
    if let Some(replication) = &replication {
        replication.validate_listener(config.bind)?;
    }
    let listener = TcpListener::bind(config.bind)?;
    if let Some(replication) = &replication {
        replication.validate_listener(listener.local_addr()?)?;
    }
    let demo = Demo::open(&root)?.with_replication(replication);
    println!(
        "stratum-demo ready http://{} data={} mode=portable_serialized_background",
        listener.local_addr()?,
        root.display()
    );
    serve(listener, config, demo)?;
    Ok(())
}
