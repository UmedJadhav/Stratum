use stratum_consensus::{Cluster, Command, NodeId, RequestId, Role};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let leader = NodeId::new(0)?;
    let replacement = NodeId::new(1)?;
    let mut cluster = Cluster::new(128, 16)?;

    cluster.start_election(leader)?;
    cluster.drain()?;
    println!("term={} leader={:?}", cluster.node(leader).term().0, leader);

    let request = RequestId::new(42, 1)?;
    println!(
        "proposal={:?}",
        cluster.propose(
            leader,
            request,
            Command::Put(b"lesson".to_vec(), b"majority-before-ack".to_vec()),
        )?
    );
    cluster.drain()?;
    println!(
        "committed={} value={:?}",
        cluster.node(leader).commit_index().0,
        cluster
            .node(leader)
            .value(b"lesson")
            .map(String::from_utf8_lossy)
    );

    // The original leader becomes a minority. Nodes 1 and 2 replace it.
    cluster.isolate(leader);
    cluster.start_election(replacement)?;
    cluster.drain()?;
    assert_eq!(cluster.node(replacement).role(), Role::Leader);
    println!(
        "replacement_term={} leader={:?} retained={:?}",
        cluster.node(replacement).term().0,
        replacement,
        cluster
            .node(replacement)
            .value(b"lesson")
            .map(String::from_utf8_lossy)
    );

    // Retry the identity whose client reply might have been lost: no new entry.
    println!(
        "retry={:?}",
        cluster.propose(
            replacement,
            request,
            Command::Put(b"lesson".to_vec(), b"majority-before-ack".to_vec()),
        )?
    );

    let token = cluster.begin_read(replacement)?;
    cluster.drain()?;
    println!(
        "barrier_read={:?}",
        cluster.node_mut(replacement).read(&token, b"lesson")?
    );
    Ok(())
}
