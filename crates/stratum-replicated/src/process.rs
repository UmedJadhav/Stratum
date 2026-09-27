//! Bounded versioned loopback transport for the separate-process learning demo.

use std::collections::{BTreeMap, VecDeque};
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::path::{Component, Path};
use std::sync::mpsc::{self, SyncSender, TryRecvError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use stratum_consensus::{
    Command, Entry, Envelope, FileStorage, LogIndex, MAX_KEY_BYTES, MAX_LOG_ENTRIES,
    MAX_SNAPSHOT_BYTES, MAX_VALUE_BYTES, Message, Node, NodeId, ProposeResult, ReadToken,
    RequestId, Role, Term,
};
use stratum_engine::Options;

use crate::{Error as ApplicationError, ReplicaStore};

const MAGIC: &[u8; 4] = b"SR27";
const VERSION: u8 = 1;
const HEADER_BYTES: usize = 32;
const MAX_FRAME_BYTES: usize = 32 * 1024 * 1024;
const MAX_PENDING_MESSAGES: usize = 512;
const ACTION_RESERVE: usize = 256;
const ACCEPT_BUDGET: usize = 8;
const MAX_ERROR_BYTES: usize = 1024;
const IO_TIMEOUT: Duration = Duration::from_millis(750);
const IDLE_SLEEP: Duration = Duration::from_millis(2);
const CLIENT_ID: u8 = u8::MAX;

/// Static configuration for one process-owned member.
#[derive(Clone, Debug)]
pub struct ProcessConfig {
    /// Cluster correlation carried by every frame and application checkpoint.
    pub cluster: u64,
    /// This process's fixed member ID.
    pub node: NodeId,
    /// Fixed loopback address for each member indexed by ID.
    pub peers: [SocketAddr; 3],
    /// Native file-backed Raft root owned by this process.
    pub consensus_root: PathBuf,
    /// Real LSM application root owned by this process.
    pub application_root: PathBuf,
    /// Consensus snapshot chunk bound.
    pub snapshot_chunk_bytes: usize,
    /// Engine options for this process's application root.
    pub engine: Options,
}

/// Client command accepted by one process node.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ClientRequest {
    /// Return protocol/application progress.
    Status,
    /// Explicitly start an election.
    Elect,
    /// Explicit leader replication/heartbeat tick.
    Tick,
    /// Propose or retry an exact PUT.
    Put {
        /// Stable client request identity.
        request: RequestId,
        /// Binary key.
        key: Vec<u8>,
        /// Binary value, including empty.
        value: Vec<u8>,
    },
    /// Propose or retry an exact DELETE.
    Delete {
        /// Stable client request identity.
        request: RequestId,
        /// Binary key.
        key: Vec<u8>,
    },
    /// Begin or retry a quorum-barrier GET.
    Read {
        /// Client-chosen nonzero read correlation.
        read_id: u64,
        /// Binary key.
        key: Vec<u8>,
    },
    /// Create a local consensus snapshot and matching fresh LSM generation.
    Compact,
    /// Gracefully stop this demo process.
    Shutdown,
}

/// One node's process status.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProcessStatus {
    /// Current volatile role.
    pub role: Role,
    /// Known leader, if any.
    pub leader: Option<NodeId>,
    /// Durable current term.
    pub term: Term,
    /// Volatile locally known commit point.
    pub commit: LogIndex,
    /// Volatile consensus apply point.
    pub applied: LogIndex,
    /// Durable real-LSM application checkpoint.
    pub application: LogIndex,
    /// Bounded outbound messages awaiting transport ACK.
    pub pending_messages: usize,
}

/// Versioned client response. Only `Acknowledged` is a mutation success.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ClientResponse {
    /// Command was accepted but carries no mutation acknowledgement.
    Accepted,
    /// Proposal has a durable leader-log position but lacks proven ACK conditions.
    Pending(LogIndex),
    /// Request is quorum committed and durably applied by this leader.
    Acknowledged {
        /// Original authoritative Raft index.
        index: LogIndex,
        /// Diagnostic local WAL sequence.
        local_sequence: u64,
    },
    /// Quorum-barrier read result; `None` is missing/deleted.
    Value(Option<Vec<u8>>),
    /// Current process status.
    Status(ProcessStatus),
    /// Target is not leader; hint is diagnostic only.
    NotLeader(Option<NodeId>),
    /// Finite queue or read barrier is not ready; retry without weakening quorum.
    Retry,
    /// Snapshot publication result.
    Snapshot {
        /// Consensus snapshot identity.
        identity: u64,
        /// Included authoritative index.
        index: LogIndex,
    },
    /// Durable mutation may have occurred; only retry the identical request ID/bytes.
    Uncertain(String),
    /// Definite malformed/conflicting request or poisoned-node failure.
    Error(String),
}

#[derive(Debug)]
struct PendingRead {
    token: ReadToken,
    key: Vec<u8>,
}

#[derive(Clone, Debug)]
struct Frame {
    kind: u8,
    cluster: u64,
    from: u8,
    to: u8,
    body: Vec<u8>,
}

#[derive(Debug)]
struct OutboundJob {
    address: SocketAddr,
    cluster: u64,
    envelope: Envelope,
}

#[derive(Debug)]
struct OutboundResult {
    envelope: Envelope,
    result: Result<(), ProcessError>,
}

/// Validates configuration, binds first, then opens roots and runs one owner loop.
pub fn run(config: ProcessConfig) -> Result<(), ProcessError> {
    validate_config(&config)?;
    let listener = TcpListener::bind(config.peers[usize::from(config.node.get())])?;
    listener.set_nonblocking(true)?;
    let mut node = stratum_consensus::open_file_node(
        config.node,
        &config.consensus_root,
        config.snapshot_chunk_bytes,
    )?;
    let mut application = ReplicaStore::open(
        &config.application_root,
        config.cluster,
        config.node,
        config.engine,
    )?;
    application.sync_from_node(&node)?;
    let mut pending = VecDeque::new();
    let mut reads = BTreeMap::new();
    let mut shutdown = false;
    let (outbound, completed, worker) = start_outbound_worker();
    let mut outbound_inflight = false;

    while !shutdown {
        match completed.try_recv() {
            Ok(completion) => {
                outbound_inflight = false;
                if completion.result.is_err() {
                    pending.push_back(completion.envelope);
                }
            }
            Err(TryRecvError::Empty) => {}
            Err(TryRecvError::Disconnected) => {
                return Err(ProcessError::Protocol("outbound worker stopped"));
            }
        }
        for _ in 0..ACCEPT_BUDGET {
            let (stream, _) = match listener.accept() {
                Ok(pair) => pair,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) => return Err(error.into()),
            };
            let result = handle_connection(
                stream,
                &config,
                &mut node,
                &mut application,
                &mut reads,
                pending.len() + usize::from(outbound_inflight),
                &mut shutdown,
            );
            if let Err(error) = result
                && matches!(
                    error,
                    ProcessError::Application(_) | ProcessError::Consensus(_)
                )
            {
                return Err(error);
            }
            collect_outbox(&mut node, &mut pending)?;
        }
        if !outbound_inflight && let Some(envelope) = pending.pop_front() {
            let address = config.peers[usize::from(envelope.to.get())];
            outbound
                .send(OutboundJob {
                    address,
                    cluster: config.cluster,
                    envelope,
                })
                .map_err(|_| ProcessError::Protocol("outbound worker stopped"))?;
            outbound_inflight = true;
        }
        std::thread::sleep(IDLE_SLEEP);
    }
    drop(outbound);
    worker
        .join()
        .map_err(|_| ProcessError::Protocol("outbound worker panicked"))?;
    Ok(())
}

fn start_outbound_worker() -> (
    SyncSender<OutboundJob>,
    mpsc::Receiver<OutboundResult>,
    JoinHandle<()>,
) {
    let (jobs, receive_jobs) = mpsc::sync_channel::<OutboundJob>(1);
    let (results, receive_results) = mpsc::sync_channel::<OutboundResult>(1);
    let worker = std::thread::spawn(move || {
        while let Ok(job) = receive_jobs.recv() {
            let result = send_peer(job.address, job.cluster, &job.envelope);
            if results
                .send(OutboundResult {
                    envelope: job.envelope,
                    result,
                })
                .is_err()
            {
                break;
            }
        }
    });
    (jobs, receive_results, worker)
}

/// Sends one bounded client frame and waits for its whole-frame response.
pub fn request(
    address: SocketAddr,
    cluster: u64,
    node: NodeId,
    request: &ClientRequest,
) -> Result<ClientResponse, ProcessError> {
    if !address.ip().is_loopback() {
        return Err(ProcessError::InvalidConfig(
            "client address is not loopback",
        ));
    }
    let body = encode_client_request(request)?;
    let frame = Frame {
        kind: 2,
        cluster,
        from: CLIENT_ID,
        to: node.get(),
        body,
    };
    let mut stream = TcpStream::connect_timeout(&address, IO_TIMEOUT)?;
    stream.set_nodelay(true)?;
    write_frame(&mut stream, &frame, Instant::now() + IO_TIMEOUT)?;
    let response = read_frame(&mut stream, Instant::now() + IO_TIMEOUT)?;
    if response.kind != 3
        || response.cluster != cluster
        || response.from != node.get()
        || response.to != CLIENT_ID
    {
        return Err(ProcessError::Protocol("response envelope mismatch"));
    }
    decode_client_response(&response.body)
}

/// Process-transport failure. A request may be uncertain after a successful write.
#[derive(Debug)]
#[non_exhaustive]
pub enum ProcessError {
    /// Socket or filesystem operation failed.
    Io(io::Error),
    /// Consensus rejected or poisoned the operation.
    Consensus(stratum_consensus::Error),
    /// Real application storage failed or became uncertain.
    Application(ApplicationError),
    /// Configuration violates the fixed loopback contract.
    InvalidConfig(&'static str),
    /// Frame or nested payload is malformed or oversized.
    Protocol(&'static str),
    /// Whole-frame deadline expired.
    Timeout,
}

impl std::fmt::Display for ProcessError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(formatter, "process transport I/O failed: {error}"),
            Self::Consensus(error) => write!(formatter, "process consensus failed: {error}"),
            Self::Application(error) => write!(formatter, "process application failed: {error}"),
            Self::InvalidConfig(reason) => write!(formatter, "invalid process config: {reason}"),
            Self::Protocol(reason) => write!(formatter, "invalid process frame: {reason}"),
            Self::Timeout => formatter.write_str("whole-frame deadline expired"),
        }
    }
}

impl std::error::Error for ProcessError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Consensus(error) => Some(error),
            Self::Application(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for ProcessError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<stratum_consensus::Error> for ProcessError {
    fn from(value: stratum_consensus::Error) -> Self {
        Self::Consensus(value)
    }
}

impl From<ApplicationError> for ProcessError {
    fn from(value: ApplicationError) -> Self {
        Self::Application(value)
    }
}

fn validate_config(config: &ProcessConfig) -> Result<(), ProcessError> {
    if config.snapshot_chunk_bytes == 0 || config.snapshot_chunk_bytes > MAX_SNAPSHOT_BYTES {
        return Err(ProcessError::InvalidConfig("snapshot chunk bound"));
    }
    for (index, address) in config.peers.iter().enumerate() {
        if !address.ip().is_loopback() {
            return Err(ProcessError::InvalidConfig("peer address is not loopback"));
        }
        if config.peers[..index].contains(address) {
            return Err(ProcessError::InvalidConfig("duplicate peer address"));
        }
        if address.port() == 0 {
            return Err(ProcessError::InvalidConfig("peer port is zero"));
        }
    }
    validate_root_shape(&config.consensus_root, "consensus")?;
    validate_root_shape(&config.application_root, "application")?;
    if config.consensus_root == config.application_root
        || config.consensus_root.starts_with(&config.application_root)
        || config.application_root.starts_with(&config.consensus_root)
    {
        return Err(ProcessError::InvalidConfig("roots overlap"));
    }
    if config.consensus_root.exists()
        && config.application_root.exists()
        && config.consensus_root.canonicalize()? == config.application_root.canonicalize()?
    {
        return Err(ProcessError::InvalidConfig("roots alias"));
    }
    preflight_existing_root(&config.consensus_root, "IDENTITY")?;
    preflight_existing_root(&config.application_root, "CURRENT")?;
    Ok(())
}

fn validate_root_shape(path: &Path, _kind: &'static str) -> Result<(), ProcessError> {
    if !path.is_absolute()
        || path
            .components()
            .any(|component| matches!(component, Component::CurDir | Component::ParentDir))
    {
        return Err(ProcessError::InvalidConfig(
            "root must be absolute and normalized",
        ));
    }
    let parent = path
        .parent()
        .ok_or(ProcessError::InvalidConfig("root has no parent"))?;
    if !parent.exists() || !std::fs::symlink_metadata(parent)?.file_type().is_dir() {
        return Err(ProcessError::InvalidConfig(
            "root parent is not a directory",
        ));
    }
    if path.exists() && !std::fs::symlink_metadata(path)?.file_type().is_dir() {
        return Err(ProcessError::InvalidConfig("root is not a directory"));
    }
    Ok(())
}

fn preflight_existing_root(path: &Path, identity: &'static str) -> Result<(), ProcessError> {
    if !path.exists() {
        return Ok(());
    }
    for name in ["OWNER", identity] {
        let entry = path.join(name);
        if !entry.exists() || !std::fs::symlink_metadata(entry)?.file_type().is_file() {
            return Err(ProcessError::InvalidConfig(
                "existing root is unmarked or incomplete",
            ));
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn handle_connection(
    mut stream: TcpStream,
    config: &ProcessConfig,
    node: &mut Node<FileStorage>,
    application: &mut ReplicaStore,
    reads: &mut BTreeMap<u64, PendingRead>,
    pending_messages: usize,
    shutdown: &mut bool,
) -> Result<(), ProcessError> {
    stream.set_nodelay(true)?;
    let frame = read_frame(&mut stream, Instant::now() + IO_TIMEOUT)?;
    if frame.cluster != config.cluster || frame.to != config.node.get() {
        return Err(ProcessError::Protocol("cluster or recipient mismatch"));
    }
    let response = match frame.kind {
        1 => {
            if pending_messages > MAX_PENDING_MESSAGES - ACTION_RESERVE {
                ClientResponse::Retry
            } else {
                let from = wire_node(frame.from)?;
                let envelope = decode_envelope(from, config.node, &frame.body)?;
                node.handle(envelope.from, envelope.message)?;
                application.sync_from_node(node)?;
                ClientResponse::Accepted
            }
        }
        2 if frame.from == CLIENT_ID => {
            let request = decode_client_request(&frame.body)?;
            handle_client(
                request,
                node,
                application,
                reads,
                pending_messages,
                shutdown,
            )
        }
        _ => return Err(ProcessError::Protocol("unexpected frame kind")),
    };
    let response_frame = Frame {
        kind: 3,
        cluster: config.cluster,
        from: config.node.get(),
        to: frame.from,
        body: encode_client_response(&response)?,
    };
    write_frame(&mut stream, &response_frame, Instant::now() + IO_TIMEOUT)
}

fn handle_client(
    request: ClientRequest,
    node: &mut Node<FileStorage>,
    application: &mut ReplicaStore,
    reads: &mut BTreeMap<u64, PendingRead>,
    pending_messages: usize,
    shutdown: &mut bool,
) -> ClientResponse {
    if request == ClientRequest::Status {
        return status(node, application, pending_messages);
    }
    if pending_messages > MAX_PENDING_MESSAGES - ACTION_RESERVE {
        return ClientResponse::Retry;
    }
    match request {
        ClientRequest::Status => unreachable!("handled above"),
        ClientRequest::Elect => match node.start_election() {
            Ok(()) => ClientResponse::Accepted,
            Err(error) => ClientResponse::Uncertain(error.to_string()),
        },
        ClientRequest::Tick => match node.replicate() {
            Ok(()) => ClientResponse::Accepted,
            Err(stratum_consensus::Error::NotLeader) => ClientResponse::NotLeader(node.leader()),
            Err(error) => ClientResponse::Uncertain(error.to_string()),
        },
        ClientRequest::Put {
            request,
            key,
            value,
        } => mutate(node, application, request, Command::Put(key, value)),
        ClientRequest::Delete { request, key } => {
            mutate(node, application, request, Command::Delete(key))
        }
        ClientRequest::Read { read_id, key } => read(node, application, reads, read_id, key),
        ClientRequest::Compact => match node.compact() {
            Ok(snapshot) => match application.sync_from_node(node) {
                Ok(()) => ClientResponse::Snapshot {
                    identity: snapshot.identity,
                    index: snapshot.last_index,
                },
                Err(error) => ClientResponse::Uncertain(error.to_string()),
            },
            Err(error) => ClientResponse::Uncertain(error.to_string()),
        },
        ClientRequest::Shutdown => {
            *shutdown = true;
            ClientResponse::Accepted
        }
    }
}

fn mutate(
    node: &mut Node<FileStorage>,
    application: &mut ReplicaStore,
    request: RequestId,
    command: Command,
) -> ClientResponse {
    let result = match node.propose(request, command) {
        Ok(result) => result,
        Err(stratum_consensus::Error::NotLeader) => {
            return ClientResponse::NotLeader(node.leader());
        }
        Err(error) => return ClientResponse::Uncertain(error.to_string()),
    };
    if let Err(error) = application.sync_from_node(node) {
        return ClientResponse::Uncertain(error.to_string());
    }
    match result {
        ProposeResult::Pending(index) => ClientResponse::Pending(index),
        ProposeResult::Committed(commit) => {
            let checkpoint = application.checkpoint();
            if checkpoint.index < commit.index {
                ClientResponse::Retry
            } else {
                ClientResponse::Acknowledged {
                    index: commit.index,
                    local_sequence: checkpoint.local_sequence,
                }
            }
        }
    }
}

fn read(
    node: &mut Node<FileStorage>,
    application: &mut ReplicaStore,
    reads: &mut BTreeMap<u64, PendingRead>,
    read_id: u64,
    key: Vec<u8>,
) -> ClientResponse {
    if read_id == 0 {
        return ClientResponse::Error("read ID must be nonzero".to_owned());
    }
    if let Some(existing) = reads.get(&read_id)
        && existing.key != key
    {
        return ClientResponse::Error("read ID reused for another key".to_owned());
    }
    if !reads.contains_key(&read_id) {
        if reads.len() >= stratum_consensus::MAX_READ_BARRIERS {
            return ClientResponse::Retry;
        }
        let token = match node.begin_read() {
            Ok(token) => token,
            Err(stratum_consensus::Error::NotLeader) => {
                return ClientResponse::NotLeader(node.leader());
            }
            Err(stratum_consensus::Error::ReadNotReady) => return ClientResponse::Retry,
            Err(error) => return response_error(error),
        };
        reads.insert(read_id, PendingRead { token, key });
        return ClientResponse::Retry;
    }
    let pending = reads.remove(&read_id).expect("checked read exists");
    match application.read_after_barrier(node, &pending.token, &pending.key) {
        Ok(value) => ClientResponse::Value(value),
        Err(ApplicationError::Consensus(stratum_consensus::Error::ReadNotReady)) => {
            reads.insert(read_id, pending);
            ClientResponse::Retry
        }
        Err(error) => ClientResponse::Error(error.to_string()),
    }
}

fn status(
    node: &Node<FileStorage>,
    application: &ReplicaStore,
    pending_messages: usize,
) -> ClientResponse {
    ClientResponse::Status(ProcessStatus {
        role: node.role(),
        leader: node.leader(),
        term: node.term(),
        commit: node.commit_index(),
        applied: node.last_applied(),
        application: application.checkpoint().index,
        pending_messages,
    })
}

fn response_error(error: stratum_consensus::Error) -> ClientResponse {
    ClientResponse::Error(error.to_string())
}

fn collect_outbox(
    node: &mut Node<FileStorage>,
    pending: &mut VecDeque<Envelope>,
) -> Result<(), ProcessError> {
    let outbox = node.take_outbox();
    if pending.len().saturating_add(outbox.len()) > MAX_PENDING_MESSAGES {
        return Err(ProcessError::Protocol("outbound retry queue exceeded"));
    }
    pending.extend(outbox);
    Ok(())
}

fn send_peer(address: SocketAddr, cluster: u64, envelope: &Envelope) -> Result<(), ProcessError> {
    let body = encode_envelope(envelope)?;
    let frame = Frame {
        kind: 1,
        cluster,
        from: envelope.from.get(),
        to: envelope.to.get(),
        body,
    };
    let mut stream = TcpStream::connect_timeout(&address, IO_TIMEOUT)?;
    stream.set_nodelay(true)?;
    write_frame(&mut stream, &frame, Instant::now() + IO_TIMEOUT)?;
    let response = read_frame(&mut stream, Instant::now() + IO_TIMEOUT)?;
    if response.kind != 3
        || response.cluster != cluster
        || response.from != envelope.to.get()
        || response.to != envelope.from.get()
    {
        return Err(ProcessError::Protocol("peer ACK envelope mismatch"));
    }
    match decode_client_response(&response.body)? {
        ClientResponse::Accepted => Ok(()),
        ClientResponse::Retry => Err(ProcessError::Io(io::Error::new(
            io::ErrorKind::WouldBlock,
            "peer queue is full",
        ))),
        _ => Err(ProcessError::Protocol(
            "peer returned non-transport response",
        )),
    }
}

fn write_frame(
    stream: &mut TcpStream,
    frame: &Frame,
    deadline: Instant,
) -> Result<(), ProcessError> {
    if frame.body.len() > MAX_FRAME_BYTES {
        return Err(ProcessError::Protocol("frame exceeds bound"));
    }
    let body_len = u32::try_from(frame.body.len())
        .map_err(|_| ProcessError::Protocol("frame length conversion"))?;
    let mut header = [0_u8; HEADER_BYTES];
    header[..4].copy_from_slice(MAGIC);
    header[4] = VERSION;
    header[5] = frame.kind;
    header[8..12].copy_from_slice(&body_len.to_le_bytes());
    header[12..20].copy_from_slice(&frame.cluster.to_le_bytes());
    header[20] = frame.from;
    header[21] = frame.to;
    write_all_deadline(stream, &header, deadline)?;
    write_all_deadline(stream, &frame.body, deadline)
}

fn read_frame(stream: &mut TcpStream, deadline: Instant) -> Result<Frame, ProcessError> {
    let mut header = [0_u8; HEADER_BYTES];
    read_exact_deadline(stream, &mut header, deadline)?;
    if &header[..4] != MAGIC
        || header[4] != VERSION
        || !matches!(header[5], 1..=3)
        || header[6..8].iter().any(|byte| *byte != 0)
        || header[22..].iter().any(|byte| *byte != 0)
    {
        return Err(ProcessError::Protocol("frame header"));
    }
    let mut raw_len = [0_u8; 4];
    raw_len.copy_from_slice(&header[8..12]);
    let length = usize::try_from(u32::from_le_bytes(raw_len))
        .map_err(|_| ProcessError::Protocol("frame length conversion"))?;
    if length > MAX_FRAME_BYTES {
        return Err(ProcessError::Protocol("frame exceeds bound"));
    }
    let mut raw_cluster = [0_u8; 8];
    raw_cluster.copy_from_slice(&header[12..20]);
    let mut body = vec![0_u8; length];
    read_exact_deadline(stream, &mut body, deadline)?;
    Ok(Frame {
        kind: header[5],
        cluster: u64::from_le_bytes(raw_cluster),
        from: header[20],
        to: header[21],
        body,
    })
}

fn write_all_deadline(
    stream: &mut TcpStream,
    mut bytes: &[u8],
    deadline: Instant,
) -> Result<(), ProcessError> {
    while !bytes.is_empty() {
        let remaining = remaining(deadline)?;
        stream.set_write_timeout(Some(remaining))?;
        match stream.write(bytes) {
            Ok(0) => return Err(ProcessError::Protocol("zero-length frame write")),
            Ok(written) => bytes = &bytes[written..],
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                ) =>
            {
                return Err(ProcessError::Timeout);
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

fn read_exact_deadline(
    stream: &mut TcpStream,
    mut bytes: &mut [u8],
    deadline: Instant,
) -> Result<(), ProcessError> {
    while !bytes.is_empty() {
        let remaining = remaining(deadline)?;
        stream.set_read_timeout(Some(remaining))?;
        match stream.read(bytes) {
            Ok(0) => return Err(ProcessError::Protocol("truncated frame")),
            Ok(read) => {
                let rest = bytes;
                bytes = &mut rest[read..];
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                ) =>
            {
                return Err(ProcessError::Timeout);
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

fn remaining(deadline: Instant) -> Result<Duration, ProcessError> {
    let duration = deadline
        .checked_duration_since(Instant::now())
        .ok_or(ProcessError::Timeout)?;
    if duration.is_zero() {
        Err(ProcessError::Timeout)
    } else {
        Ok(duration)
    }
}

fn encode_envelope(envelope: &Envelope) -> Result<Vec<u8>, ProcessError> {
    let mut bytes = Vec::new();
    encode_message(&mut bytes, &envelope.message)?;
    Ok(bytes)
}

fn decode_envelope(from: NodeId, to: NodeId, bytes: &[u8]) -> Result<Envelope, ProcessError> {
    let mut cursor = Cursor::new(bytes);
    let message = decode_message(&mut cursor)?;
    cursor.finish()?;
    Ok(Envelope { from, to, message })
}

fn encode_message(bytes: &mut Vec<u8>, message: &Message) -> Result<(), ProcessError> {
    match message {
        Message::RequestVote {
            term,
            candidate,
            last_index,
            last_term,
        } => {
            bytes.push(1);
            push_u64(bytes, term.0);
            bytes.push(candidate.get());
            push_u64(bytes, last_index.0);
            push_u64(bytes, last_term.0);
        }
        Message::VoteResponse { term, granted } => {
            bytes.push(2);
            push_u64(bytes, term.0);
            bytes.push(u8::from(*granted));
        }
        Message::AppendEntries {
            term,
            leader,
            prev_index,
            prev_term,
            entries,
            leader_commit,
            read_context,
        } => {
            if entries.len() > MAX_LOG_ENTRIES {
                return Err(ProcessError::Protocol("entry count exceeds bound"));
            }
            bytes.push(3);
            push_u64(bytes, term.0);
            bytes.push(leader.get());
            push_u64(bytes, prev_index.0);
            push_u64(bytes, prev_term.0);
            push_u32(bytes, entries.len())?;
            for entry in entries {
                encode_entry(bytes, entry)?;
            }
            push_u64(bytes, leader_commit.0);
            push_option_u64(bytes, *read_context);
        }
        Message::AppendResponse {
            term,
            success,
            match_index,
            conflict_index,
            read_context,
        } => {
            bytes.push(4);
            push_u64(bytes, term.0);
            bytes.push(u8::from(*success));
            push_u64(bytes, match_index.0);
            push_u64(bytes, conflict_index.0);
            push_option_u64(bytes, *read_context);
        }
        Message::InstallSnapshot {
            term,
            leader,
            last_index,
            last_term,
            identity,
            offset,
            data,
            done,
        } => {
            if data.len() > MAX_SNAPSHOT_BYTES {
                return Err(ProcessError::Protocol("snapshot chunk exceeds bound"));
            }
            bytes.push(5);
            push_u64(bytes, term.0);
            bytes.push(leader.get());
            push_u64(bytes, last_index.0);
            push_u64(bytes, last_term.0);
            push_u64(bytes, *identity);
            push_u64(
                bytes,
                u64::try_from(*offset).map_err(|_| ProcessError::Protocol("offset"))?,
            );
            push_vec(bytes, data)?;
            bytes.push(u8::from(*done));
        }
        Message::SnapshotResponse {
            term,
            identity,
            next_offset,
            installed,
        } => {
            bytes.push(6);
            push_u64(bytes, term.0);
            push_u64(bytes, *identity);
            push_u64(
                bytes,
                u64::try_from(*next_offset)
                    .map_err(|_| ProcessError::Protocol("snapshot offset"))?,
            );
            bytes.push(u8::from(*installed));
        }
    }
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(ProcessError::Protocol("encoded message exceeds frame"));
    }
    Ok(())
}

fn decode_message(cursor: &mut Cursor<'_>) -> Result<Message, ProcessError> {
    Ok(match cursor.u8()? {
        1 => Message::RequestVote {
            term: Term(cursor.u64()?),
            candidate: wire_node(cursor.u8()?)?,
            last_index: LogIndex(cursor.u64()?),
            last_term: Term(cursor.u64()?),
        },
        2 => Message::VoteResponse {
            term: Term(cursor.u64()?),
            granted: cursor.boolean()?,
        },
        3 => {
            let term = Term(cursor.u64()?);
            let leader = wire_node(cursor.u8()?)?;
            let prev_index = LogIndex(cursor.u64()?);
            let prev_term = Term(cursor.u64()?);
            let count = cursor.count(MAX_LOG_ENTRIES)?;
            let mut entries = Vec::with_capacity(count);
            for _ in 0..count {
                entries.push(decode_entry(cursor)?);
            }
            Message::AppendEntries {
                term,
                leader,
                prev_index,
                prev_term,
                entries,
                leader_commit: LogIndex(cursor.u64()?),
                read_context: cursor.option_u64()?,
            }
        }
        4 => Message::AppendResponse {
            term: Term(cursor.u64()?),
            success: cursor.boolean()?,
            match_index: LogIndex(cursor.u64()?),
            conflict_index: LogIndex(cursor.u64()?),
            read_context: cursor.option_u64()?,
        },
        5 => Message::InstallSnapshot {
            term: Term(cursor.u64()?),
            leader: wire_node(cursor.u8()?)?,
            last_index: LogIndex(cursor.u64()?),
            last_term: Term(cursor.u64()?),
            identity: cursor.u64()?,
            offset: usize::try_from(cursor.u64()?)
                .map_err(|_| ProcessError::Protocol("snapshot offset"))?,
            data: cursor.vec(MAX_SNAPSHOT_BYTES)?,
            done: cursor.boolean()?,
        },
        6 => Message::SnapshotResponse {
            term: Term(cursor.u64()?),
            identity: cursor.u64()?,
            next_offset: usize::try_from(cursor.u64()?)
                .map_err(|_| ProcessError::Protocol("snapshot offset"))?,
            installed: cursor.boolean()?,
        },
        _ => return Err(ProcessError::Protocol("unknown consensus message")),
    })
}

fn encode_entry(bytes: &mut Vec<u8>, entry: &Entry) -> Result<(), ProcessError> {
    push_u64(bytes, entry.term.0);
    match entry.request {
        Some(request) => {
            bytes.push(1);
            push_u64(bytes, request.client);
            push_u64(bytes, request.serial);
        }
        None => bytes.push(0),
    }
    match &entry.command {
        Command::Put(key, value) => {
            bytes.push(1);
            push_bounded_vec(bytes, key, MAX_KEY_BYTES)?;
            push_bounded_vec(bytes, value, MAX_VALUE_BYTES)?;
        }
        Command::Delete(key) => {
            bytes.push(2);
            push_bounded_vec(bytes, key, MAX_KEY_BYTES)?;
        }
        Command::Noop => bytes.push(3),
    }
    Ok(())
}

fn decode_entry(cursor: &mut Cursor<'_>) -> Result<Entry, ProcessError> {
    let term = Term(cursor.u64()?);
    let request = match cursor.u8()? {
        0 => None,
        1 => Some(wire_request(cursor.u64()?, cursor.u64()?)?),
        _ => return Err(ProcessError::Protocol("entry request tag")),
    };
    let command = match cursor.u8()? {
        1 => Command::Put(cursor.vec(MAX_KEY_BYTES)?, cursor.vec(MAX_VALUE_BYTES)?),
        2 => Command::Delete(cursor.vec(MAX_KEY_BYTES)?),
        3 => Command::Noop,
        _ => return Err(ProcessError::Protocol("entry command tag")),
    };
    Ok(Entry {
        term,
        request,
        command,
    })
}

fn encode_client_request(request: &ClientRequest) -> Result<Vec<u8>, ProcessError> {
    let mut bytes = Vec::new();
    match request {
        ClientRequest::Status => bytes.push(1),
        ClientRequest::Elect => bytes.push(2),
        ClientRequest::Tick => bytes.push(3),
        ClientRequest::Put {
            request,
            key,
            value,
        } => {
            bytes.push(4);
            encode_request_id(&mut bytes, *request);
            push_bounded_vec(&mut bytes, key, MAX_KEY_BYTES)?;
            push_bounded_vec(&mut bytes, value, MAX_VALUE_BYTES)?;
        }
        ClientRequest::Delete { request, key } => {
            bytes.push(5);
            encode_request_id(&mut bytes, *request);
            push_bounded_vec(&mut bytes, key, MAX_KEY_BYTES)?;
        }
        ClientRequest::Read { read_id, key } => {
            bytes.push(6);
            push_u64(&mut bytes, *read_id);
            push_bounded_vec(&mut bytes, key, MAX_KEY_BYTES)?;
        }
        ClientRequest::Compact => bytes.push(7),
        ClientRequest::Shutdown => bytes.push(8),
    }
    Ok(bytes)
}

fn decode_client_request(bytes: &[u8]) -> Result<ClientRequest, ProcessError> {
    let mut cursor = Cursor::new(bytes);
    let request = match cursor.u8()? {
        1 => ClientRequest::Status,
        2 => ClientRequest::Elect,
        3 => ClientRequest::Tick,
        4 => ClientRequest::Put {
            request: decode_request_id(&mut cursor)?,
            key: cursor.vec(MAX_KEY_BYTES)?,
            value: cursor.vec(MAX_VALUE_BYTES)?,
        },
        5 => ClientRequest::Delete {
            request: decode_request_id(&mut cursor)?,
            key: cursor.vec(MAX_KEY_BYTES)?,
        },
        6 => ClientRequest::Read {
            read_id: cursor.u64()?,
            key: cursor.vec(MAX_KEY_BYTES)?,
        },
        7 => ClientRequest::Compact,
        8 => ClientRequest::Shutdown,
        _ => return Err(ProcessError::Protocol("unknown client request")),
    };
    cursor.finish()?;
    Ok(request)
}

fn encode_client_response(response: &ClientResponse) -> Result<Vec<u8>, ProcessError> {
    let mut bytes = Vec::new();
    match response {
        ClientResponse::Accepted => bytes.push(1),
        ClientResponse::Pending(index) => {
            bytes.push(2);
            push_u64(&mut bytes, index.0);
        }
        ClientResponse::Acknowledged {
            index,
            local_sequence,
        } => {
            bytes.push(3);
            push_u64(&mut bytes, index.0);
            push_u64(&mut bytes, *local_sequence);
        }
        ClientResponse::Value(value) => {
            bytes.push(4);
            match value {
                Some(value) => {
                    bytes.push(1);
                    push_bounded_vec(&mut bytes, value, MAX_VALUE_BYTES)?;
                }
                None => bytes.push(0),
            }
        }
        ClientResponse::Status(status) => {
            bytes.push(5);
            bytes.push(match status.role {
                Role::Follower => 1,
                Role::Candidate => 2,
                Role::Leader => 3,
            });
            bytes.push(status.leader.map_or(CLIENT_ID, NodeId::get));
            push_u64(&mut bytes, status.term.0);
            push_u64(&mut bytes, status.commit.0);
            push_u64(&mut bytes, status.applied.0);
            push_u64(&mut bytes, status.application.0);
            push_u64(
                &mut bytes,
                u64::try_from(status.pending_messages)
                    .map_err(|_| ProcessError::Protocol("pending count"))?,
            );
        }
        ClientResponse::NotLeader(leader) => {
            bytes.push(6);
            bytes.push(leader.map_or(CLIENT_ID, NodeId::get));
        }
        ClientResponse::Retry => bytes.push(7),
        ClientResponse::Snapshot { identity, index } => {
            bytes.push(8);
            push_u64(&mut bytes, *identity);
            push_u64(&mut bytes, index.0);
        }
        ClientResponse::Error(message) => {
            bytes.push(9);
            push_bounded_vec(&mut bytes, message.as_bytes(), MAX_ERROR_BYTES)?;
        }
        ClientResponse::Uncertain(message) => {
            bytes.push(10);
            push_bounded_vec(&mut bytes, message.as_bytes(), MAX_ERROR_BYTES)?;
        }
    }
    Ok(bytes)
}

fn decode_client_response(bytes: &[u8]) -> Result<ClientResponse, ProcessError> {
    let mut cursor = Cursor::new(bytes);
    let response = match cursor.u8()? {
        1 => ClientResponse::Accepted,
        2 => ClientResponse::Pending(LogIndex(cursor.u64()?)),
        3 => ClientResponse::Acknowledged {
            index: LogIndex(cursor.u64()?),
            local_sequence: cursor.u64()?,
        },
        4 => match cursor.u8()? {
            0 => ClientResponse::Value(None),
            1 => ClientResponse::Value(Some(cursor.vec(MAX_VALUE_BYTES)?)),
            _ => return Err(ProcessError::Protocol("value presence tag")),
        },
        5 => {
            let role = match cursor.u8()? {
                1 => Role::Follower,
                2 => Role::Candidate,
                3 => Role::Leader,
                _ => return Err(ProcessError::Protocol("status role")),
            };
            let leader = decode_optional_node(cursor.u8()?)?;
            ClientResponse::Status(ProcessStatus {
                role,
                leader,
                term: Term(cursor.u64()?),
                commit: LogIndex(cursor.u64()?),
                applied: LogIndex(cursor.u64()?),
                application: LogIndex(cursor.u64()?),
                pending_messages: usize::try_from(cursor.u64()?)
                    .map_err(|_| ProcessError::Protocol("pending count"))?,
            })
        }
        6 => ClientResponse::NotLeader(decode_optional_node(cursor.u8()?)?),
        7 => ClientResponse::Retry,
        8 => ClientResponse::Snapshot {
            identity: cursor.u64()?,
            index: LogIndex(cursor.u64()?),
        },
        9 => {
            let message = cursor.vec(MAX_ERROR_BYTES)?;
            ClientResponse::Error(
                String::from_utf8(message)
                    .map_err(|_| ProcessError::Protocol("error is not UTF-8"))?,
            )
        }
        10 => {
            let message = cursor.vec(MAX_ERROR_BYTES)?;
            ClientResponse::Uncertain(
                String::from_utf8(message)
                    .map_err(|_| ProcessError::Protocol("uncertainty is not UTF-8"))?,
            )
        }
        _ => return Err(ProcessError::Protocol("unknown client response")),
    };
    cursor.finish()?;
    Ok(response)
}

fn decode_optional_node(raw: u8) -> Result<Option<NodeId>, ProcessError> {
    if raw == CLIENT_ID {
        Ok(None)
    } else {
        Ok(Some(wire_node(raw)?))
    }
}

fn encode_request_id(bytes: &mut Vec<u8>, request: RequestId) {
    push_u64(bytes, request.client);
    push_u64(bytes, request.serial);
}

fn decode_request_id(cursor: &mut Cursor<'_>) -> Result<RequestId, ProcessError> {
    wire_request(cursor.u64()?, cursor.u64()?)
}

fn wire_node(raw: u8) -> Result<NodeId, ProcessError> {
    NodeId::new(raw).map_err(|_| ProcessError::Protocol("node ID outside membership"))
}

fn wire_request(client: u64, serial: u64) -> Result<RequestId, ProcessError> {
    RequestId::new(client, serial).map_err(|_| ProcessError::Protocol("invalid request ID"))
}

fn push_bounded_vec(bytes: &mut Vec<u8>, value: &[u8], maximum: usize) -> Result<(), ProcessError> {
    if value.len() > maximum {
        return Err(ProcessError::Protocol("field exceeds bound"));
    }
    push_vec(bytes, value)
}

fn push_vec(bytes: &mut Vec<u8>, value: &[u8]) -> Result<(), ProcessError> {
    push_u32(bytes, value.len())?;
    bytes.extend_from_slice(value);
    Ok(())
}

fn push_u32(bytes: &mut Vec<u8>, value: usize) -> Result<(), ProcessError> {
    let value = u32::try_from(value).map_err(|_| ProcessError::Protocol("u32 length"))?;
    bytes.extend_from_slice(&value.to_le_bytes());
    Ok(())
}

fn push_u64(bytes: &mut Vec<u8>, value: u64) {
    bytes.extend_from_slice(&value.to_le_bytes());
}

fn push_option_u64(bytes: &mut Vec<u8>, value: Option<u64>) {
    match value {
        Some(value) => {
            bytes.push(1);
            push_u64(bytes, value);
        }
        None => bytes.push(0),
    }
}

struct Cursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn u8(&mut self) -> Result<u8, ProcessError> {
        let value = *self
            .bytes
            .get(self.offset)
            .ok_or(ProcessError::Protocol("truncated field"))?;
        self.offset += 1;
        Ok(value)
    }

    fn boolean(&mut self) -> Result<bool, ProcessError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(ProcessError::Protocol("boolean field")),
        }
    }

    fn u32(&mut self) -> Result<u32, ProcessError> {
        let mut raw = [0_u8; 4];
        raw.copy_from_slice(self.take(4)?);
        Ok(u32::from_le_bytes(raw))
    }

    fn u64(&mut self) -> Result<u64, ProcessError> {
        let mut raw = [0_u8; 8];
        raw.copy_from_slice(self.take(8)?);
        Ok(u64::from_le_bytes(raw))
    }

    fn count(&mut self, maximum: usize) -> Result<usize, ProcessError> {
        let count =
            usize::try_from(self.u32()?).map_err(|_| ProcessError::Protocol("count conversion"))?;
        if count > maximum {
            return Err(ProcessError::Protocol("count exceeds bound"));
        }
        Ok(count)
    }

    fn vec(&mut self, maximum: usize) -> Result<Vec<u8>, ProcessError> {
        let length = self.count(maximum)?;
        Ok(self.take(length)?.to_vec())
    }

    fn option_u64(&mut self) -> Result<Option<u64>, ProcessError> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.u64()?)),
            _ => Err(ProcessError::Protocol("option field")),
        }
    }

    fn take(&mut self, length: usize) -> Result<&'a [u8], ProcessError> {
        let end = self
            .offset
            .checked_add(length)
            .ok_or(ProcessError::Protocol("field length overflow"))?;
        let value = self
            .bytes
            .get(self.offset..end)
            .ok_or(ProcessError::Protocol("truncated field"))?;
        self.offset = end;
        Ok(value)
    }

    fn finish(&self) -> Result<(), ProcessError> {
        if self.offset == self.bytes.len() {
            Ok(())
        } else {
            Err(ProcessError::Protocol("trailing frame bytes"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consensus_message_round_trip_preserves_binary_and_empty_bytes() {
        let envelope = Envelope {
            from: NodeId::new(0).expect("from"),
            to: NodeId::new(1).expect("to"),
            message: Message::AppendEntries {
                term: Term(7),
                leader: NodeId::new(0).expect("leader"),
                prev_index: LogIndex(8),
                prev_term: Term(6),
                entries: vec![Entry {
                    term: Term(7),
                    request: Some(RequestId::new(9, 1).expect("request")),
                    command: Command::Put(vec![0, 255], Vec::new()),
                }],
                leader_commit: LogIndex(8),
                read_context: Some(4),
            },
        };
        let encoded = encode_envelope(&envelope).expect("encode");
        assert_eq!(
            decode_envelope(envelope.from, envelope.to, &encoded).expect("decode"),
            envelope
        );
    }

    #[test]
    fn oversized_nested_length_is_rejected_before_allocation() {
        let mut bytes = vec![4];
        push_u64(&mut bytes, 1);
        push_u64(&mut bytes, 1);
        bytes.extend_from_slice(&u32::MAX.to_le_bytes());
        assert!(matches!(
            decode_client_request(&bytes),
            Err(ProcessError::Protocol("count exceeds bound"))
        ));
    }

    #[test]
    fn config_refuses_non_loopback_and_duplicate_addresses() {
        let parent = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .canonicalize()
            .expect("manifest directory");
        let base = ProcessConfig {
            cluster: 1,
            node: NodeId::new(0).expect("node"),
            peers: [
                "127.0.0.1:40001".parse().expect("address"),
                "127.0.0.1:40002".parse().expect("address"),
                "127.0.0.1:40003".parse().expect("address"),
            ],
            consensus_root: parent.join("unused-process-consensus-root"),
            application_root: parent.join("unused-process-application-root"),
            snapshot_chunk_bytes: 64,
            engine: Options::default(),
        };
        assert!(validate_config(&base).is_ok());
        let mut duplicate = base.clone();
        duplicate.peers[2] = duplicate.peers[1];
        assert!(matches!(
            validate_config(&duplicate),
            Err(ProcessError::InvalidConfig("duplicate peer address"))
        ));
        let mut remote = base;
        remote.peers[1] = "192.0.2.1:40002".parse().expect("address");
        assert!(matches!(
            validate_config(&remote),
            Err(ProcessError::InvalidConfig("peer address is not loopback"))
        ));
    }
}
