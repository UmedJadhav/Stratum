use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::PathBuf;

use stratum_replica::{AckPolicy, run_fixed_follower, run_fixed_leader};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let role = args.next().ok_or("usage: replica-node ROLE ...")?;
    match role.to_str() {
        Some("follower") => {
            let root = PathBuf::from(args.next().ok_or("missing follower root")?);
            let bind = parse_address(args.next(), "missing follower bind address")?;
            let cluster = parse_cluster(args.next())?;
            let dedup = parse_nonzero(args.next(), "missing follower dedup capacity")?;
            if args.next().is_some() {
                return Err("unexpected follower argument".into());
            }
            run_fixed_follower(root, bind, cluster, dedup)?;
        }
        Some("leader") => {
            let root = PathBuf::from(args.next().ok_or("missing leader root")?);
            let bind = parse_address(args.next(), "missing leader bind address")?;
            let follower = parse_address(args.next(), "missing follower address")?;
            let cluster = parse_cluster(args.next())?;
            let policy = match args
                .next()
                .and_then(|value| value.into_string().ok())
                .as_deref()
            {
                Some("leader") => AckPolicy::LeaderDurable,
                Some("all") => AckPolicy::AllReplicasDurable,
                _ => return Err("policy must be leader or all".into()),
            };
            let backlog = parse_nonzero(args.next(), "missing backlog capacity")?;
            let dedup = parse_nonzero(args.next(), "missing leader dedup capacity")?;
            if args.next().is_some() {
                return Err("unexpected leader argument".into());
            }
            run_fixed_leader(root, bind, follower, cluster, dedup, backlog, policy)?;
        }
        _ => return Err("role must be leader or follower".into()),
    }
    Ok(())
}

fn parse_cluster(value: Option<std::ffi::OsString>) -> Result<u64, Box<dyn std::error::Error>> {
    let cluster = value
        .ok_or("missing cluster ID")?
        .into_string()
        .map_err(|_| "cluster ID is not UTF-8")?
        .parse()?;
    if cluster == 0 {
        return Err("cluster ID must be non-zero".into());
    }
    Ok(cluster)
}

fn parse_address(
    value: Option<std::ffi::OsString>,
    missing: &'static str,
) -> Result<SocketAddr, Box<dyn std::error::Error>> {
    Ok(value
        .ok_or(missing)?
        .into_string()
        .map_err(|_| "address is not UTF-8")?
        .parse()?)
}

fn parse_nonzero(
    value: Option<std::ffi::OsString>,
    missing: &'static str,
) -> Result<NonZeroUsize, Box<dyn std::error::Error>> {
    let parsed: usize = value
        .ok_or(missing)?
        .into_string()
        .map_err(|_| "capacity is not UTF-8")?
        .parse()?;
    NonZeroUsize::new(parsed).ok_or_else(|| "capacity must be non-zero".into())
}
