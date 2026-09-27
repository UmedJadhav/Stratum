//! Fixed read-only observation of separate native peers; never engine routing.
use crate::http::{Response, json};
use std::{io, net::SocketAddr, thread};
use stratum_consensus::NodeId;
use stratum_replicated::process::{self, ClientRequest, ClientResponse, ProcessStatus};

/// Validated startup-only targets. HTTP input cannot change this configuration.
#[derive(Clone, Debug)]
pub struct ReplicationConfig {
    cluster: u64,
    peers: [SocketAddr; 3],
}
impl ReplicationConfig {
    /// Require exactly three distinct fixed loopback ports.
    pub fn new(cluster: u64, peers: [SocketAddr; 3]) -> io::Result<Self> {
        if peers.iter().any(|p| !p.ip().is_loopback() || p.port() == 0)
            || peers[0] == peers[1]
            || peers[0] == peers[2]
            || peers[1] == peers[2]
        {
            return Err(io::Error::other(
                "replicas require three distinct fixed loopback addresses",
            ));
        }
        Ok(Self { cluster, peers })
    }
    /// Reject the HTTP listener as a peer before binding or adopting storage.
    pub fn validate_listener(&self, address: SocketAddr) -> io::Result<()> {
        if self.peers.contains(&address) {
            return Err(io::Error::other("replica target is the HTTP listener"));
        }
        Ok(())
    }
}
pub(crate) fn observe(config: Option<&ReplicationConfig>) -> Response {
    let Some(config) = config else {
        return Response::ok("\"configured\":false,\"mode\":\"fixed_three_member_loopback\",\"election_control\":\"manual\",\"cluster_id\":null,\"peers\":[]".into());
    };
    // All children join before returning. The serial HTTP owner cannot enqueue
    // another sample while these run. A sample never retries a peer.
    let peers = thread::scope(|scope| {
        let jobs = config
            .peers
            .iter()
            .enumerate()
            .map(|(index, &address)| {
                let node = NodeId::new(u8::try_from(index).expect("three fixed nodes"))
                    .expect("node in 0..3");
                let job = thread::Builder::new()
                    .name(format!("replica-status-{index}"))
                    .spawn_scoped(scope, move || {
                        match process::request(
                            address,
                            config.cluster,
                            node,
                            &ClientRequest::Status,
                        ) {
                            Ok(ClientResponse::Status(status)) => Ok(status),
                            Ok(_) => Err("unexpected non-status response".into()),
                            Err(error) => {
                                Err(error.to_string().chars().take(256).collect::<String>())
                            }
                        }
                    });
                (index, address, job)
            })
            .collect::<Vec<_>>();
        jobs.into_iter().map(|(index, address, job)| {
            let outcome = match job {
                Ok(job) => job.join().unwrap_or_else(|_| Err("status worker panicked".into())),
                Err(_) => Err("status worker unavailable".into()),
            };
            let (available, observation, error) = match outcome {
                Ok(status) => (true, observation(status), "null".into()),
                Err(error) => (false, "null".into(), json(&error)),
            };
            format!("{{\"node\":{index},\"address\":{},\"available\":{available},\"observation\":{observation},\"error\":{error}}}", json(&address.to_string()))
        }).collect::<Vec<_>>().join(",")
    });
    Response::ok(format!(
        "\"configured\":true,\"mode\":\"fixed_three_member_loopback\",\"election_control\":\"manual\",\"cluster_id\":{},\"peers\":[{peers}]",
        json(&config.cluster.to_string())
    ))
}
fn observation(status: ProcessStatus) -> String {
    format!(
        "{{\"role\":{},\"leader\":{},\"term\":{},\"commit\":{},\"applied\":{},\"application\":{},\"pending_messages\":{}}}",
        json(&format!("{:?}", status.role)),
        status
            .leader
            .map_or_else(|| "null".into(), |n| n.get().to_string()),
        json(&status.term.0.to_string()),
        json(&status.commit.0.to_string()),
        json(&status.applied.0.to_string()),
        json(&status.application.0.to_string()),
        json(&status.pending_messages.to_string())
    )
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn config_and_lossless_observation() {
        let addresses =
            ["127.0.0.1:4001", "127.0.0.1:4002", "127.0.0.1:4003"].map(|s| s.parse().unwrap());
        assert!(ReplicationConfig::new(0, addresses).is_ok());
        assert!(ReplicationConfig::new(1, [addresses[0]; 3]).is_err());
        for invalid in ["127.0.0.1:0", "192.0.2.1:4000"] {
            let mut peers = addresses;
            peers[0] = invalid.parse().unwrap();
            assert!(ReplicationConfig::new(1, peers).is_err());
        }
        assert!(
            ReplicationConfig::new(1, addresses)
                .unwrap()
                .validate_listener(addresses[0])
                .is_err()
        );
        let output = observation(ProcessStatus {
            role: stratum_consensus::Role::Follower,
            leader: None,
            term: stratum_consensus::Term(u64::MAX),
            commit: stratum_consensus::LogIndex(u64::MAX),
            applied: stratum_consensus::LogIndex(0),
            application: stratum_consensus::LogIndex(0),
            pending_messages: 0,
        });
        assert!(output.contains("\"term\":\"18446744073709551615\""));
        assert!(output.contains("\"leader\":null"));
        assert!(observe(None).body.contains("\"peers\":[]"));
    }
}
