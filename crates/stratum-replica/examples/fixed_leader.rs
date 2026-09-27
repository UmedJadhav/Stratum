use std::num::{NonZeroU16, NonZeroUsize};
use std::path::PathBuf;

use stratum_replica::{
    AckPolicy, ClientId, Cluster, Config, Operation, RequestId, SimulatedTransport,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = std::env::args_os()
        .nth(1)
        .map(PathBuf::from)
        .ok_or("usage: fixed_leader NEW_OR_EXISTING_DATABASE_DIRECTORY")?;
    let config = Config {
        followers: NonZeroU16::new(2).ok_or("followers must be non-zero")?,
        backlog_records: NonZeroUsize::new(8).ok_or("backlog must be non-zero")?,
        dedup_records_per_client: NonZeroUsize::new(8).ok_or("dedup window must be non-zero")?,
        ack_policy: AckPolicy::AllReplicasDurable,
    };
    let mut cluster = Cluster::open(
        root,
        config,
        SimulatedTransport::new(NonZeroUsize::new(64).ok_or("transport must be non-zero")?),
    )?;
    let request = RequestId::new(ClientId(1), 1)?;
    let operation = Operation::Put {
        key: b"lesson".to_vec(),
        value: b"ordered-and-durable".to_vec(),
    };
    println!("submit: {:?}", cluster.submit(request, operation.clone())?);
    while cluster.step()? {}
    println!("after delivery: {:?}", cluster.poll(request, &operation)?);
    println!("leader read: {:?}", cluster.read_leader(b"lesson"));
    println!(
        "failover attempt: {:?}",
        cluster.promote(stratum_replica::ReplicaId(1))
    );
    Ok(())
}
