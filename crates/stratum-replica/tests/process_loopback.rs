use std::fs;
use std::io::{BufRead, BufReader, Read};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use stratum_replica::{
    AckPolicy, ClientId, ClientMutation, Operation, RequestId, Sequence, send_get, send_mutation,
    send_mutation_without_reply, send_status,
};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(1);
static PROCESS_TEST_LOCK: Mutex<()> = Mutex::new(());

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn create(name: &str) -> Self {
        let ordinal = NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed);
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../scratch/replica-process-tests")
            .join(format!("{name}-{}-{ordinal}", std::process::id()));
        fs::create_dir_all(root.parent().expect("test root has parent"))
            .expect("create process-test parent");
        assert!(!root.exists());
        fs::create_dir(&root).expect("create fresh fixture container");
        Self(root)
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        if self.0.exists() {
            fs::remove_dir_all(&self.0).expect("remove test-owned process roots");
        }
    }
}

struct NodeProcess {
    child: Child,
}

impl NodeProcess {
    fn spawn(args: &[String], expected_role: &str) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_replica-node"))
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn node process");
        let stdout = child.stdout.take().expect("capture node stdout");
        let (ready_tx, ready_rx) = mpsc::sync_channel(1);
        let reader = thread::spawn(move || {
            let mut stdout = BufReader::new(stdout);
            let mut ready = String::new();
            let result = stdout.read_line(&mut ready).map(|_| ready);
            let _ = ready_tx.send(result);
        });
        let mut process = Self { child };
        let ready = match ready_rx.recv_timeout(Duration::from_secs(5)) {
            Ok(Ok(ready)) => ready,
            Ok(Err(error)) => panic!("read readiness failed: {error}"),
            Err(_) => {
                let _ = process.child.kill();
                let _ = process.child.wait();
                panic!("node readiness timed out");
            }
        };
        reader.join().expect("readiness reader joins");
        if ready.is_empty() {
            let status = process.child.wait().expect("wait failed node");
            let mut stderr = String::new();
            process
                .child
                .stderr
                .take()
                .expect("capture node stderr")
                .read_to_string(&mut stderr)
                .expect("read node stderr");
            panic!("node exited before readiness: {status}; stderr={stderr}");
        }
        assert!(
            ready.starts_with(&format!("READY {expected_role} ")),
            "unexpected readiness: {ready:?}"
        );
        process
    }

    fn kill_abrupt(&mut self) {
        self.child.kill().expect("abruptly kill node");
        self.child.wait().expect("wait for killed node");
    }
}

impl Drop for NodeProcess {
    fn drop(&mut self) {
        if self.child.try_wait().expect("query child").is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn free_address() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("reserve loopback address");
    let address = listener.local_addr().expect("read reserved address");
    drop(listener);
    address
}

fn follower_args(root: &Path, address: SocketAddr, cluster: u64) -> Vec<String> {
    vec![
        "follower".into(),
        root.display().to_string(),
        address.to_string(),
        cluster.to_string(),
        "64".into(),
    ]
}

fn leader_args(
    root: &Path,
    address: SocketAddr,
    follower: SocketAddr,
    cluster: u64,
    policy: &str,
) -> Vec<String> {
    vec![
        "leader".into(),
        root.display().to_string(),
        address.to_string(),
        follower.to_string(),
        cluster.to_string(),
        policy.into(),
        "4".into(),
        "64".into(),
    ]
}

fn wait_for_position(leader: SocketAddr, expected: Sequence) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(status) = send_status(leader)
            && status.leader == Some(expected)
            && status.follower == Some(expected)
        {
            return;
        }
        assert!(Instant::now() < deadline, "replication did not catch up");
        thread::sleep(Duration::from_millis(20));
    }
}

fn wait_for_ack(
    leader: SocketAddr,
    request: RequestId,
    operation: Operation,
    expected: ClientMutation,
) -> ClientMutation {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match send_mutation(leader, request, operation.clone()) {
            Ok(value @ ClientMutation::Acknowledged { .. }) => {
                assert_eq!(value, expected);
                return value;
            }
            Ok(ClientMutation::Rejected { code, .. }) => {
                panic!("request was definitely rejected with code {code}")
            }
            Ok(ClientMutation::Uncertain { .. }) | Err(_) => {}
        }
        assert!(Instant::now() < deadline, "same-ID retry did not reach ACK");
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn abrupt_process_restart_preserves_ack_dedup_and_follower_catchup() {
    let _serial = PROCESS_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let directory = TestDirectory::create("restart-catchup");
    let leader_root = directory.0.join("leader");
    let follower_root = directory.0.join("follower");
    let leader_address = free_address();
    let follower_address = free_address();
    let cluster_id = 20_001;

    let mut follower = NodeProcess::spawn(
        &follower_args(&follower_root, follower_address, cluster_id),
        "follower",
    );
    let mut leader = NodeProcess::spawn(
        &leader_args(
            &leader_root,
            leader_address,
            follower_address,
            cluster_id,
            "leader",
        ),
        "leader",
    );

    let request_one = RequestId::new(ClientId(41), 1).expect("valid request");
    let operation_one = Operation::Put {
        key: b"exact-key".to_vec(),
        value: b"before-leader-kill".to_vec(),
    };
    let acknowledged = wait_for_ack(
        leader_address,
        request_one,
        operation_one.clone(),
        ClientMutation::Acknowledged {
            request: request_one,
            sequence: Sequence(1),
            policy: AckPolicy::LeaderDurable,
        },
    );
    assert_eq!(
        acknowledged,
        ClientMutation::Acknowledged {
            request: request_one,
            sequence: Sequence(1),
            policy: AckPolicy::LeaderDurable,
        }
    );
    wait_for_position(leader_address, Sequence(1));

    // External ledger retained before the actual abrupt process death.
    let retained = (request_one, operation_one.clone(), Sequence(1));
    leader.kill_abrupt();
    let mut leader = NodeProcess::spawn(
        &leader_args(
            &leader_root,
            leader_address,
            follower_address,
            cluster_id,
            "leader",
        ),
        "leader",
    );
    assert_eq!(
        wait_for_ack(
            leader_address,
            retained.0,
            retained.1,
            ClientMutation::Acknowledged {
                request: retained.0,
                sequence: retained.2,
                policy: AckPolicy::LeaderDurable,
            },
        ),
        ClientMutation::Acknowledged {
            request: retained.0,
            sequence: retained.2,
            policy: AckPolicy::LeaderDurable,
        }
    );
    assert_eq!(
        send_get(leader_address, b"exact-key")
            .expect("read recovered leader")
            .value,
        Some(b"before-leader-kill".to_vec())
    );

    follower.kill_abrupt();
    let request_two = RequestId::new(ClientId(41), 2).expect("valid request");
    let operation_two = Operation::Put {
        key: b"exact-key".to_vec(),
        value: b"while-follower-dead".to_vec(),
    };
    assert_eq!(
        wait_for_ack(
            leader_address,
            request_two,
            operation_two,
            ClientMutation::Acknowledged {
                request: request_two,
                sequence: Sequence(2),
                policy: AckPolicy::LeaderDurable,
            },
        ),
        ClientMutation::Acknowledged {
            request: request_two,
            sequence: Sequence(2),
            policy: AckPolicy::LeaderDurable,
        }
    );
    let mut follower = NodeProcess::spawn(
        &follower_args(&follower_root, follower_address, cluster_id),
        "follower",
    );
    wait_for_position(leader_address, Sequence(2));
    assert_eq!(
        send_get(leader_address, b"exact-key").expect("read caught-up value"),
        stratum_replica::ReadResult {
            value: Some(b"while-follower-dead".to_vec()),
            applied_through: Some(Sequence(2)),
        }
    );

    let request_three = RequestId::new(ClientId(41), 3).expect("valid request");
    let operation_three = Operation::Put {
        key: b"lost-reply".to_vec(),
        value: b"same-id-retry".to_vec(),
    };
    assert!(matches!(
        send_mutation_without_reply(
            leader_address,
            request_three,
            operation_three.clone()
        ),
        Err(stratum_replica::ClientFailure::Uncertain { request }) if request == request_three
    ));
    assert_eq!(
        wait_for_ack(
            leader_address,
            request_three,
            operation_three,
            ClientMutation::Acknowledged {
                request: request_three,
                sequence: Sequence(3),
                policy: AckPolicy::LeaderDurable,
            },
        ),
        ClientMutation::Acknowledged {
            request: request_three,
            sequence: Sequence(3),
            policy: AckPolicy::LeaderDurable,
        }
    );

    // These final kills are also abrupt; earlier simulator tests cover orderly reopen.
    follower.kill_abrupt();
    leader.kill_abrupt();
}

#[test]
fn same_sequence_with_different_follower_prefix_never_satisfies_all_replica_ack() {
    let _serial = PROCESS_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let directory = TestDirectory::create("prefix-mismatch");
    let cluster_id = 20_002;

    let original_leader_root = directory.0.join("original-leader");
    let unavailable_follower = free_address();
    let original_address = free_address();
    let mut original = NodeProcess::spawn(
        &leader_args(
            &original_leader_root,
            original_address,
            unavailable_follower,
            cluster_id,
            "all",
        ),
        "leader",
    );
    let original_request = RequestId::new(ClientId(1), 1).expect("valid request");
    let original_operation = Operation::Put {
        key: b"key".to_vec(),
        value: b"authoritative".to_vec(),
    };
    assert_eq!(
        send_mutation(
            original_address,
            original_request,
            original_operation.clone()
        )
        .expect("uncertain original response"),
        ClientMutation::Uncertain {
            request: original_request,
            sequence: Some(Sequence(1)),
        }
    );
    original.kill_abrupt();

    let divergent_follower_root = directory.0.join("divergent-follower");
    let divergent_leader_root = directory.0.join("divergent-leader");
    let follower_address = free_address();
    let divergent_leader_address = free_address();
    let mut follower = NodeProcess::spawn(
        &follower_args(&divergent_follower_root, follower_address, cluster_id),
        "follower",
    );
    let mut divergent = NodeProcess::spawn(
        &leader_args(
            &divergent_leader_root,
            divergent_leader_address,
            follower_address,
            cluster_id,
            "all",
        ),
        "leader",
    );
    let divergent_request = RequestId::new(ClientId(9), 1).expect("valid request");
    assert_eq!(
        wait_for_ack(
            divergent_leader_address,
            divergent_request,
            Operation::Put {
                key: b"key".to_vec(),
                value: b"different".to_vec(),
            },
            ClientMutation::Acknowledged {
                request: divergent_request,
                sequence: Sequence(1),
                policy: AckPolicy::AllReplicasDurable,
            },
        ),
        ClientMutation::Acknowledged {
            request: divergent_request,
            sequence: Sequence(1),
            policy: AckPolicy::AllReplicasDurable,
        }
    );
    wait_for_position(divergent_leader_address, Sequence(1));
    divergent.kill_abrupt();

    let mut original = NodeProcess::spawn(
        &leader_args(
            &original_leader_root,
            original_address,
            follower_address,
            cluster_id,
            "all",
        ),
        "leader",
    );
    assert_eq!(
        send_mutation(original_address, original_request, original_operation)
            .expect("mismatched follower produces explicit uncertainty"),
        ClientMutation::Uncertain {
            request: original_request,
            sequence: Some(Sequence(1)),
        }
    );
    assert_eq!(
        send_status(original_address).expect("status").follower,
        None
    );

    original.kill_abrupt();
    follower.kill_abrupt();
}
