#![cfg(unix)]

use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use stratum_consensus::{LogIndex, NodeId, RequestId, Role};
use stratum_replicated::process::{self, ClientRequest, ClientResponse, ProcessStatus};

const CLUSTER: u64 = 0x2702;
const LIMIT: Duration = Duration::from_secs(20);

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let parent =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scratch/replicated-network");
        fs::create_dir_all(&parent).expect("scratch parent");
        let parent = parent.canonicalize().expect("normalized scratch parent");
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let path = parent.join(format!("run-{}-{nonce}", std::process::id()));
        fs::create_dir(&path).expect("scratch");
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Children {
    values: [Option<Child>; 3],
}

impl Children {
    fn new() -> Self {
        Self {
            values: [None, None, None],
        }
    }

    fn start(&mut self, raw: u8, addresses: &[SocketAddr; 3], root: &Path) {
        let slot = usize::from(raw);
        assert!(self.values[slot].is_none());
        let mut command = Command::new(env!("CARGO_BIN_EXE_replicated-node"));
        command
            .arg(raw.to_string())
            .arg(CLUSTER.to_string())
            .args(addresses.iter().map(ToString::to_string))
            .arg(root.join(format!("c{raw}")))
            .arg(root.join(format!("a{raw}")))
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        self.values[slot] = Some(command.spawn().expect("start node"));
    }

    fn wait_ready(&mut self, raw: u8, addresses: &[SocketAddr; 3]) {
        let deadline = Instant::now() + LIMIT;
        loop {
            if matches!(
                call(addresses, raw, &ClientRequest::Status),
                Ok(ClientResponse::Status(_))
            ) {
                return;
            }
            let child = self.values[usize::from(raw)].as_mut().expect("child");
            if let Some(status) = child.try_wait().expect("child status") {
                let mut stderr = String::new();
                if let Some(mut pipe) = child.stderr.take() {
                    pipe.read_to_string(&mut stderr).expect("child stderr");
                }
                panic!("node {raw} exited during startup ({status}): {stderr}");
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                let mut stderr = String::new();
                if let Some(mut pipe) = child.stderr.take() {
                    pipe.read_to_string(&mut stderr).expect("child stderr");
                }
                panic!("node {raw} startup timeout: {stderr}");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn kill(&mut self, raw: u8) {
        let mut child = self.values[usize::from(raw)].take().expect("live child");
        child.kill().expect("SIGKILL node");
        let status = child.wait().expect("reap killed node");
        assert_eq!(status.signal(), Some(9));
    }

    fn shutdown_all(&mut self, addresses: &[SocketAddr; 3]) {
        for raw in 0..3_u8 {
            if self.values[usize::from(raw)].is_some() {
                let _ = call(addresses, raw, &ClientRequest::Shutdown);
            }
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        for child in self.values.iter_mut().flatten() {
            loop {
                if child.try_wait().expect("wait node").is_some() {
                    break;
                }
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }
}

impl Drop for Children {
    fn drop(&mut self) {
        for child in self.values.iter_mut().flatten() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn node(raw: u8) -> NodeId {
    NodeId::new(raw).expect("node")
}

fn addresses() -> [SocketAddr; 3] {
    let listeners = [
        TcpListener::bind("127.0.0.1:0").expect("port"),
        TcpListener::bind("127.0.0.1:0").expect("port"),
        TcpListener::bind("127.0.0.1:0").expect("port"),
    ];
    listeners.map(|listener| listener.local_addr().expect("address"))
}

fn call(
    addresses: &[SocketAddr; 3],
    raw: u8,
    request: &ClientRequest,
) -> Result<ClientResponse, process::ProcessError> {
    process::request(addresses[usize::from(raw)], CLUSTER, node(raw), request)
}

fn wait_status(
    addresses: &[SocketAddr; 3],
    raw: u8,
    predicate: impl Fn(ProcessStatus) -> bool,
) -> ProcessStatus {
    let deadline = Instant::now() + LIMIT;
    loop {
        if let Ok(ClientResponse::Status(status)) = call(addresses, raw, &ClientRequest::Status)
            && predicate(status)
        {
            return status;
        }
        assert!(Instant::now() < deadline, "status timeout for node {raw}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn elect(addresses: &[SocketAddr; 3], raw: u8) {
    assert!(matches!(
        call(addresses, raw, &ClientRequest::Elect),
        Ok(ClientResponse::Accepted)
    ));
    wait_status(addresses, raw, |status| status.role == Role::Leader);
}

fn mutate(addresses: &[SocketAddr; 3], raw: u8, request: ClientRequest) -> (LogIndex, u64) {
    let deadline = Instant::now() + LIMIT;
    loop {
        match call(addresses, raw, &request) {
            Ok(ClientResponse::Acknowledged {
                index,
                local_sequence,
            }) => return (index, local_sequence),
            Ok(ClientResponse::Pending(_) | ClientResponse::Retry)
            | Err(process::ProcessError::Io(_))
            | Err(process::ProcessError::Timeout)
            | Err(process::ProcessError::Protocol("truncated frame")) => {
                let _ = call(addresses, raw, &ClientRequest::Tick);
            }
            other => panic!("unexpected mutation response: {other:?}"),
        }
        assert!(Instant::now() < deadline, "mutation timeout");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn read(addresses: &[SocketAddr; 3], raw: u8, read_id: u64, key: Vec<u8>) -> Option<Vec<u8>> {
    let deadline = Instant::now() + LIMIT;
    let request = ClientRequest::Read { read_id, key };
    loop {
        match call(addresses, raw, &request) {
            Ok(ClientResponse::Value(value)) => return value,
            Ok(ClientResponse::Retry) => {
                let _ = call(addresses, raw, &ClientRequest::Tick);
            }
            Err(process::ProcessError::Io(_))
            | Err(process::ProcessError::Timeout)
            | Err(process::ProcessError::Protocol("truncated frame")) => {}
            other => panic!("unexpected read response: {other:?}"),
        }
        assert!(Instant::now() < deadline, "read timeout");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn three_process_quorum_recovery_snapshot_and_simultaneous_sends() {
    let scratch = Scratch::new();
    let addresses = addresses();
    let mut children = Children::new();
    for raw in 0..3 {
        children.start(raw, &addresses, &scratch.0);
    }
    for raw in 0..3 {
        children.wait_ready(raw, &addresses);
    }

    // A malformed external member identity is a rejected frame, not a reason to
    // terminate or poison the process that owns durable state.
    let mut malformed = TcpStream::connect(addresses[0]).expect("malformed connection");
    malformed
        .set_read_timeout(Some(Duration::from_millis(500)))
        .expect("timeout");
    let mut header = [0_u8; 32];
    header[..4].copy_from_slice(b"SR27");
    header[4] = 1;
    header[5] = 1;
    header[8..12].copy_from_slice(&1_u32.to_le_bytes());
    header[12..20].copy_from_slice(&CLUSTER.to_le_bytes());
    header[20] = u8::MAX;
    header[21] = 0;
    malformed.write_all(&header).expect("malformed header");
    malformed.write_all(&[2]).expect("malformed body");
    let mut byte = [0_u8; 1];
    assert_eq!(
        malformed.read(&mut byte).expect("closed malformed frame"),
        0
    );
    wait_status(&addresses, 0, |_| true);

    // Simultaneous elections force peers to originate frames while receiving;
    // the capacity-one transport workers must leave each owner loop responsive.
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let _ = call(&addresses, 0, &ClientRequest::Elect);
        });
        scope.spawn(|| {
            let _ = call(&addresses, 1, &ClientRequest::Elect);
        });
    });
    std::thread::sleep(Duration::from_millis(200));
    elect(&addresses, 2);

    let stable = RequestId::new(77, 1).expect("request");
    let (ack_index, _) = mutate(
        &addresses,
        2,
        ClientRequest::Put {
            request: stable,
            key: vec![0, 255],
            value: Vec::new(),
        },
    );
    let oracle = scratch.0.join("ack-oracle");
    let mut oracle_file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&oracle)
        .expect("oracle");
    writeln!(oracle_file, "{}:00ff:", ack_index.0).expect("oracle write");
    oracle_file.sync_all().expect("oracle sync");
    fs::File::open(&scratch.0)
        .expect("oracle parent")
        .sync_all()
        .expect("oracle parent sync");
    assert_eq!(read(&addresses, 2, 1, vec![0, 255]), Some(Vec::new()));

    let deleted = vec![1, 0, 255];
    mutate(
        &addresses,
        2,
        ClientRequest::Put {
            request: RequestId::new(77, 2).expect("request"),
            key: deleted.clone(),
            value: b"gone".to_vec(),
        },
    );
    mutate(
        &addresses,
        2,
        ClientRequest::Delete {
            request: RequestId::new(77, 3).expect("request"),
            key: deleted.clone(),
        },
    );
    assert_eq!(read(&addresses, 2, 2, deleted), None);

    // Keep node 0 down while history advances and the leader compacts.
    children.kill(0);
    for serial in 4..=7 {
        mutate(
            &addresses,
            2,
            ClientRequest::Put {
                request: RequestId::new(77, serial).expect("request"),
                key: vec![u8::try_from(serial).expect("small serial")],
                value: vec![u8::try_from(serial).expect("small serial")],
            },
        );
    }
    let snapshot_index = match call(&addresses, 2, &ClientRequest::Compact).expect("compact") {
        ClientResponse::Snapshot { index, .. } => index,
        other => panic!("unexpected compact response: {other:?}"),
    };
    children.start(0, &addresses, &scratch.0);
    children.wait_ready(0, &addresses);
    let deadline = Instant::now() + LIMIT;
    loop {
        let _ = call(&addresses, 2, &ClientRequest::Tick);
        let caught = matches!(
            call(&addresses, 0, &ClientRequest::Status),
            Ok(ClientResponse::Status(status)) if status.application >= snapshot_index
        );
        if caught {
            break;
        }
        assert!(Instant::now() < deadline, "snapshot catch-up timeout");
        std::thread::sleep(Duration::from_millis(20));
    }

    // With both followers stopped, neither mutation nor read may silently use a
    // one-node contract. The same mutation identity resolves after quorum returns.
    children.kill(0);
    children.kill(1);
    let isolated_request = ClientRequest::Put {
        request: RequestId::new(77, 50).expect("request"),
        key: b"needs-quorum".to_vec(),
        value: b"safe".to_vec(),
    };
    let no_quorum_deadline = Instant::now() + Duration::from_millis(700);
    while Instant::now() < no_quorum_deadline {
        assert!(matches!(
            call(&addresses, 2, &isolated_request),
            Ok(ClientResponse::Pending(_) | ClientResponse::Retry)
                | Err(process::ProcessError::Io(_))
                | Err(process::ProcessError::Timeout)
                | Err(process::ProcessError::Protocol("truncated frame"))
        ));
        assert!(!matches!(
            call(
                &addresses,
                2,
                &ClientRequest::Read {
                    read_id: 50,
                    key: b"needs-quorum".to_vec(),
                },
            ),
            Ok(ClientResponse::Value(_))
        ));
        std::thread::sleep(Duration::from_millis(20));
    }
    children.start(1, &addresses, &scratch.0);
    children.wait_ready(1, &addresses);
    let (isolated_index, _) = mutate(&addresses, 2, isolated_request);
    assert_eq!(
        read(&addresses, 2, 51, b"needs-quorum".to_vec()),
        Some(b"safe".to_vec())
    );
    children.start(0, &addresses, &scratch.0);
    children.wait_ready(0, &addresses);
    wait_status(&addresses, 0, |status| {
        let _ = call(&addresses, 2, &ClientRequest::Tick);
        status.application >= isolated_index
    });

    children.kill(2);
    elect(&addresses, 1);
    let (retried_index, _) = mutate(
        &addresses,
        1,
        ClientRequest::Put {
            request: stable,
            key: vec![0, 255],
            value: Vec::new(),
        },
    );
    assert_eq!(retried_index, ack_index);
    assert_eq!(
        fs::read_to_string(oracle).expect("oracle"),
        format!("{}:00ff:\n", retried_index.0)
    );

    children.start(2, &addresses, &scratch.0);
    children.wait_ready(2, &addresses);
    let replacement_term = wait_status(&addresses, 1, |status| status.role == Role::Leader).term;
    let deadline = Instant::now() + LIMIT;
    loop {
        let _ = call(&addresses, 1, &ClientRequest::Tick);
        if let Ok(ClientResponse::Status(status)) = call(&addresses, 2, &ClientRequest::Status)
            && status.role == Role::Follower
            && status.term >= replacement_term
        {
            break;
        }
        assert!(Instant::now() < deadline, "old leader fence timeout");
        std::thread::sleep(Duration::from_millis(20));
    }
    let stale_write = ClientRequest::Put {
        request: RequestId::new(77, 99).expect("request"),
        key: b"stale".to_vec(),
        value: b"unsafe".to_vec(),
    };
    let deadline = Instant::now() + LIMIT;
    loop {
        match call(&addresses, 2, &stale_write) {
            Ok(ClientResponse::NotLeader(_)) => break,
            Ok(ClientResponse::Acknowledged { .. } | ClientResponse::Pending(_)) => {
                panic!("restarted stale leader accepted a new write")
            }
            Ok(ClientResponse::Retry)
            | Err(process::ProcessError::Io(_))
            | Err(process::ProcessError::Timeout)
            | Err(process::ProcessError::Protocol("truncated frame")) => {}
            other => panic!("unexpected stale-leader response: {other:?}"),
        }
        assert!(Instant::now() < deadline, "stale-leader refusal timeout");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(read(&addresses, 1, 3, vec![0, 255]), Some(Vec::new()));
    children.shutdown_all(&addresses);
}
