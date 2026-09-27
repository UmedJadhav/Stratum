//! Trusted-loopback fixed-leader process runner.

use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::num::{NonZeroUsize, TryFromIntError};
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use crate::journal::{Journal, checksum, encode_record_payload};
use crate::wire::{Message, MutationResult, read_message, write_message};
use crate::{
    AckPolicy, ClientId, ClientWindow, Error, Operation, ReadResult, Record, RequestId, Sequence,
    lookup_dedup, remember_dedup,
};

const OWNER_MARKER: &[u8] = b"STRPROC2";
const IDENTITY_LIMIT: u64 = 256;
const SOCKET_TIMEOUT: Duration = Duration::from_millis(250);
const FRAME_DEADLINE: Duration = Duration::from_secs(1);
const RETRY_PAUSE: Duration = Duration::from_millis(10);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Role {
    Leader,
    Follower,
}

impl Role {
    fn name(self) -> &'static str {
        match self {
            Self::Leader => "leader",
            Self::Follower => "follower",
        }
    }
}

#[derive(Debug)]
struct ProcessStore {
    _lease: File,
    cluster_id: u64,
    role: Role,
    journal: Journal,
    state: BTreeMap<Vec<u8>, Vec<u8>>,
    dedup: BTreeMap<ClientId, ClientWindow>,
    dedup_capacity: usize,
    applied: Option<Sequence>,
}

impl ProcessStore {
    fn open(
        root: &Path,
        role: Role,
        cluster_id: u64,
        dedup_capacity: NonZeroUsize,
        policy: Option<AckPolicy>,
    ) -> Result<Self, Error> {
        if cluster_id == 0 {
            return Err(Error::InvalidRoot("process cluster ID must be non-zero"));
        }
        if (role == Role::Leader) != policy.is_some() {
            return Err(Error::InvalidRoot(
                "leader policy configuration is incomplete",
            ));
        }
        let (lease, fresh) = open_process_root(root, role, cluster_id, dedup_capacity, policy)?;
        let journal = Journal::open(&root.join("data"), fresh)?;
        let mut store = Self {
            _lease: lease,
            cluster_id,
            role,
            journal,
            state: BTreeMap::new(),
            dedup: BTreeMap::new(),
            dedup_capacity: dedup_capacity.get(),
            applied: None,
        };
        for record in store.journal.records().to_vec() {
            store.apply(&record);
            remember_dedup(&mut store.dedup, store.dedup_capacity, &record)?;
        }
        if fresh {
            publish_ready(root)?;
        }
        Ok(store)
    }

    fn apply(&mut self, record: &Record) {
        match &record.operation {
            Operation::Put { key, value } => {
                self.state.insert(key.clone(), value.clone());
            }
            Operation::Delete { key } => {
                self.state.remove(key);
            }
        }
        self.applied = Some(record.sequence);
    }

    fn last_sequence(&self) -> Option<Sequence> {
        self.journal.last_sequence()
    }

    fn record(&self, sequence: Sequence) -> Result<&Record, Error> {
        self.journal
            .record(sequence)
            .ok_or(Error::CorruptJournal("process backlog record missing"))
    }

    fn lookup(&self, request: RequestId, operation: &Operation) -> Result<Option<Sequence>, Error> {
        lookup_dedup(&self.dedup, request, operation)
    }

    fn append_leader(
        &mut self,
        request: RequestId,
        operation: Operation,
    ) -> Result<Sequence, Error> {
        if self.role != Role::Leader {
            return Err(Error::FailoverUnsupported);
        }
        let next = match self.journal.last_sequence() {
            None => 1,
            Some(sequence) => sequence.0.checked_add(1).ok_or(Error::SequenceExhausted)?,
        };
        let record = Record {
            sequence: Sequence(next),
            request,
            operation,
        };
        self.journal.append(&record)?;
        self.apply(&record);
        remember_dedup(&mut self.dedup, self.dedup_capacity, &record)?;
        Ok(record.sequence)
    }

    fn persist_follower(&mut self, record: &Record) -> Result<(), Error> {
        if self.role != Role::Follower {
            return Err(Error::FailoverUnsupported);
        }
        let expected = match self.journal.last_sequence() {
            None => Sequence(1),
            Some(sequence) => Sequence(sequence.0.checked_add(1).ok_or(Error::SequenceExhausted)?),
        };
        if record.sequence == expected {
            self.journal.append(record)?;
            self.apply(record);
            remember_dedup(&mut self.dedup, self.dedup_capacity, record)?;
            return Ok(());
        }
        if record.sequence.0 < expected.0 {
            let known = self.record(record.sequence)?;
            return if known == record {
                Ok(())
            } else {
                Err(Error::SequenceConflict {
                    follower: crate::ReplicaId(1),
                    sequence: record.sequence,
                })
            };
        }
        Err(Error::SequenceGap {
            follower: crate::ReplicaId(1),
            expected,
            received: record.sequence,
        })
    }

    fn read(&self, key: &[u8]) -> ReadResult {
        ReadResult {
            value: self.state.get(key).cloned(),
            applied_through: self.applied,
        }
    }

    fn prefix_digest(&self, through: Option<Sequence>) -> Result<u64, Error> {
        let end = through.map_or(0, |value| value.0);
        let mut digest = checksum(b"STRATUM-PREFIX-v1");
        for raw in 1..=end {
            let payload = encode_record_payload(self.record(Sequence(raw))?)?;
            let mut chained = Vec::with_capacity(8 + payload.len());
            chained.extend_from_slice(&digest.to_le_bytes());
            chained.extend_from_slice(&payload);
            digest = checksum(&chained);
        }
        Ok(digest)
    }
}

/// Result returned by the real loopback mutation client.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ClientMutation {
    /// The selected durability boundary completed.
    Acknowledged {
        /// Request whose exact durable outcome is known.
        request: RequestId,
        /// Original leader sequence.
        sequence: Sequence,
        /// Durability boundary completed before reply.
        policy: AckPolicy,
    },
    /// Leader durability may have completed, but the selected outcome is unknown.
    Uncertain {
        /// Request that must be retried unchanged.
        request: RequestId,
        /// Leader sequence when known, otherwise `None`.
        sequence: Option<Sequence>,
    },
    /// The leader definitely rejected the request before mutation.
    Rejected {
        /// Request definitely not applied by this attempt.
        request: RequestId,
        /// Finite protocol rejection code.
        code: u16,
    },
}

/// Leader and last confirmed follower positions reported by the process server.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClientStatus {
    /// Leader durable tail.
    pub leader: Option<Sequence>,
    /// Follower position confirmed by a persistence response.
    pub follower: Option<Sequence>,
}

/// Client/server process-boundary error.
#[derive(Debug)]
#[non_exhaustive]
pub enum ClientFailure {
    /// Socket or filesystem operation failed.
    Io(io::Error),
    /// Durable storage contract failed.
    Storage(Error),
    /// The peer returned a valid frame of the wrong semantic kind.
    Protocol(&'static str),
    /// The connection ended without a mutation result; retry the same ID.
    Uncertain {
        /// Request that must be retried byte-identically.
        request: RequestId,
    },
}

impl fmt::Display for ClientFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "process I/O failed: {error}"),
            Self::Storage(error) => write!(f, "process storage failed: {error}"),
            Self::Protocol(message) => write!(f, "process protocol failed: {message}"),
            Self::Uncertain { request } => {
                write!(f, "request {request:?} has an uncertain outcome")
            }
        }
    }
}

impl std::error::Error for ClientFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Storage(error) => Some(error),
            Self::Protocol(_) | Self::Uncertain { .. } => None,
        }
    }
}

impl From<io::Error> for ClientFailure {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<Error> for ClientFailure {
    fn from(error: Error) -> Self {
        Self::Storage(error)
    }
}

/// Runs a fixed follower process on a trusted loopback address.
///
/// The function prints one `READY follower ADDRESS` line after binding and then
/// serves until the process is terminated or durable storage fails.
///
/// # Errors
///
/// Returns root, socket, codec, ordering, or durable journal errors.
pub fn run_fixed_follower(
    root: impl AsRef<Path>,
    bind: SocketAddr,
    cluster_id: u64,
    dedup_capacity: NonZeroUsize,
) -> Result<(), ClientFailure> {
    require_loopback(bind)?;
    let listener = TcpListener::bind(bind)?;
    let mut store = ProcessStore::open(
        root.as_ref(),
        Role::Follower,
        cluster_id,
        dedup_capacity,
        None,
    )?;
    let address = listener.local_addr()?;
    println!("READY follower {address}");
    io::stdout().flush()?;
    for accepted in listener.incoming() {
        let mut stream = accepted?;
        configure(&stream)?;
        match follower_connection(&mut store, &mut stream) {
            Ok(()) => {}
            Err(ConnectionFailure::Io) => {}
            Err(ConnectionFailure::Storage(error)) => return Err(error.into()),
        }
    }
    Ok(())
}

/// Runs one fixed leader process and one client listener on trusted loopback.
///
/// The function prints `READY leader ADDRESS` after durable open and binding.
/// It reconnects to the one configured follower and retransmits its missing
/// authoritative suffix. No follower can become leader.
///
/// # Errors
///
/// Returns root, listener, or unrecoverable durable journal errors.
pub fn run_fixed_leader(
    root: impl AsRef<Path>,
    bind: SocketAddr,
    follower: SocketAddr,
    cluster_id: u64,
    dedup_capacity: NonZeroUsize,
    backlog_records: NonZeroUsize,
    policy: AckPolicy,
) -> Result<(), ClientFailure> {
    require_loopback(bind)?;
    require_loopback(follower)?;
    require_nonzero_port(follower)?;
    let listener = TcpListener::bind(bind)?;
    listener.set_nonblocking(true)?;
    let mut store = ProcessStore::open(
        root.as_ref(),
        Role::Leader,
        cluster_id,
        dedup_capacity,
        Some(policy),
    )?;
    let address = listener.local_addr()?;
    println!("READY leader {address}");
    io::stdout().flush()?;
    let mut peer = FollowerPeer {
        address: follower,
        stream: None,
        confirmed: None,
    };
    loop {
        let _ = peer.catch_up(&store);
        match listener.accept() {
            Ok((mut stream, _)) => {
                configure(&stream)?;
                let _ = serve_client(
                    &mut store,
                    &mut peer,
                    &mut stream,
                    backlog_records.get(),
                    policy,
                );
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(RETRY_PAUSE);
            }
            Err(error) => return Err(error.into()),
        }
    }
}

/// Sends one mutation to the fixed leader.
///
/// # Errors
///
/// Socket EOF or reply loss returns [`ClientFailure::Uncertain`]; callers must
/// retry the byte-identical operation with the same request ID.
pub fn send_mutation(
    address: SocketAddr,
    request: RequestId,
    operation: Operation,
) -> Result<ClientMutation, ClientFailure> {
    require_loopback(address)?;
    require_nonzero_port(address)?;
    let mut stream = connect(address)?;
    write_socket(&mut stream, &Message::Mutate { request, operation })
        .map_err(|_| ClientFailure::Uncertain { request })?;
    let message = read_socket(&mut stream).map_err(|_| ClientFailure::Uncertain { request })?;
    match message {
        Message::MutationResult(MutationResult::Acknowledged {
            request: returned,
            sequence,
            policy,
        }) if returned == request => Ok(ClientMutation::Acknowledged {
            request: returned,
            sequence,
            policy,
        }),
        Message::MutationResult(MutationResult::Uncertain {
            request: returned,
            sequence,
        }) if returned == request => Ok(ClientMutation::Uncertain {
            request: returned,
            sequence,
        }),
        Message::MutationResult(MutationResult::Rejected {
            request: returned,
            code,
        }) if returned == request => Ok(ClientMutation::Rejected {
            request: returned,
            code,
        }),
        _ => Err(ClientFailure::Uncertain { request }),
    }
}

/// Sends a complete mutation frame and deliberately discards the reply.
///
/// This is a deterministic lost-reply teaching hook. The returned outcome is
/// always [`ClientFailure::Uncertain`]; retry the identical operation and request
/// ID through [`send_mutation`] to learn its durable result.
///
/// # Errors
///
/// Always returns uncertainty after the frame may have reached the leader.
pub fn send_mutation_without_reply(
    address: SocketAddr,
    request: RequestId,
    operation: Operation,
) -> Result<ClientMutation, ClientFailure> {
    require_loopback(address)?;
    require_nonzero_port(address)?;
    let mut stream = connect(address).map_err(|_| ClientFailure::Uncertain { request })?;
    write_socket(&mut stream, &Message::Mutate { request, operation })
        .map_err(|_| ClientFailure::Uncertain { request })?;
    let _ = stream.shutdown(Shutdown::Both);
    Err(ClientFailure::Uncertain { request })
}

/// Reads current state from the fixed leader only.
///
/// # Errors
///
/// Returns socket or protocol errors.
pub fn send_get(address: SocketAddr, key: &[u8]) -> Result<ReadResult, ClientFailure> {
    require_loopback(address)?;
    require_nonzero_port(address)?;
    let mut stream = connect(address)?;
    write_socket(&mut stream, &Message::Read { key: key.to_vec() })?;
    match read_socket(&mut stream)? {
        Message::ReadResult { applied, value } => Ok(ReadResult {
            value,
            applied_through: applied,
        }),
        _ => Err(ClientFailure::Protocol("expected read result")),
    }
}

/// Fetches leader and confirmed-follower durable positions.
///
/// # Errors
///
/// Returns socket or protocol errors.
pub fn send_status(address: SocketAddr) -> Result<ClientStatus, ClientFailure> {
    require_loopback(address)?;
    require_nonzero_port(address)?;
    let mut stream = connect(address)?;
    write_socket(&mut stream, &Message::Status)?;
    match read_socket(&mut stream)? {
        Message::StatusResult { leader, follower } => Ok(ClientStatus { leader, follower }),
        _ => Err(ClientFailure::Protocol("expected status result")),
    }
}

struct FollowerPeer {
    address: SocketAddr,
    stream: Option<TcpStream>,
    confirmed: Option<Sequence>,
}

impl FollowerPeer {
    fn catch_up(&mut self, store: &ProcessStore) -> io::Result<()> {
        if self.stream.is_none() {
            // A new socket must re-prove both identity and exact durable prefix.
            // Do not carry confirmation across an unvalidated reconnect.
            self.confirmed = None;
            let mut stream = connect(self.address)?;
            let hello = read_socket(&mut stream)?;
            let Message::Hello {
                cluster_id,
                last_sequence,
                prefix_digest,
            } = hello
            else {
                return Err(protocol("follower did not send hello"));
            };
            if cluster_id != store.cluster_id {
                return Err(protocol("follower cluster identity mismatch"));
            }
            if last_sequence.map_or(0, |value| value.0)
                > store.last_sequence().map_or(0, |value| value.0)
            {
                return Err(protocol("follower is ahead of fixed leader"));
            }
            if store
                .prefix_digest(last_sequence)
                .map_err(io::Error::other)?
                != prefix_digest
            {
                return Err(protocol("follower authoritative prefix mismatch"));
            }
            self.confirmed = last_sequence;
            self.stream = Some(stream);
        }
        let result = self.send_suffix(store);
        if result.is_err() {
            self.stream = None;
        }
        result
    }

    fn send_suffix(&mut self, store: &ProcessStore) -> io::Result<()> {
        let target = store.last_sequence().map_or(0, |value| value.0);
        let mut next = self
            .confirmed
            .map_or(1, |value| value.0.checked_add(1).unwrap_or(0));
        while next != 0 && next <= target {
            let sequence = Sequence(next);
            let record = store.record(sequence).map_err(io::Error::other)?.clone();
            let stream = self
                .stream
                .as_mut()
                .ok_or_else(|| protocol("follower disconnected"))?;
            write_socket(stream, &Message::Append(record))?;
            match read_socket(stream)? {
                Message::Persisted(value) if value == sequence => self.confirmed = Some(sequence),
                _ => return Err(protocol("invalid follower persistence response")),
            }
            next = next
                .checked_add(1)
                .ok_or_else(|| protocol("sequence exhausted"))?;
        }
        Ok(())
    }
}

fn follower_connection(
    store: &mut ProcessStore,
    stream: &mut TcpStream,
) -> Result<(), ConnectionFailure> {
    let last_sequence = store.last_sequence();
    write_socket(
        stream,
        &Message::Hello {
            cluster_id: store.cluster_id,
            last_sequence,
            prefix_digest: store.prefix_digest(last_sequence)?,
        },
    )?;
    loop {
        match read_socket(stream) {
            Ok(Message::Append(record)) => {
                store.persist_follower(&record)?;
                write_socket(stream, &Message::Persisted(record.sequence))?;
            }
            Ok(_) => {
                return Err(ConnectionFailure::Io);
            }
            Err(_error) => return Err(ConnectionFailure::Io),
        }
    }
}

fn serve_client(
    store: &mut ProcessStore,
    peer: &mut FollowerPeer,
    stream: &mut TcpStream,
    backlog: usize,
    policy: AckPolicy,
) -> Result<(), ClientFailure> {
    match read_socket(stream)? {
        Message::Mutate { request, operation } => {
            let result = match store.lookup(request, &operation) {
                Ok(Some(sequence)) => mutation_outcome(peer, store, request, sequence, policy),
                Ok(None) => {
                    let leader = store.last_sequence().map_or(0, |value| value.0);
                    let follower = peer.confirmed.map_or(0, |value| value.0);
                    let lag = leader
                        .checked_sub(follower)
                        .ok_or(ClientFailure::Protocol("follower ahead"))?;
                    if usize::try_from(lag).unwrap_or(usize::MAX) >= backlog {
                        MutationResult::Rejected { request, code: 4 }
                    } else {
                        match store.append_leader(request, operation) {
                            Ok(sequence) => {
                                mutation_outcome(peer, store, request, sequence, policy)
                            }
                            Err(
                                error @ (Error::InvalidRequestId
                                | Error::ConflictingRequestId { .. }
                                | Error::DedupHistoryExpired { .. }
                                | Error::RecordTooLarge),
                            ) => MutationResult::Rejected {
                                request,
                                code: rejection_code(&error),
                            },
                            Err(_) => MutationResult::Uncertain {
                                request,
                                sequence: None,
                            },
                        }
                    }
                }
                Err(
                    error @ (Error::InvalidRequestId
                    | Error::ConflictingRequestId { .. }
                    | Error::DedupHistoryExpired { .. }
                    | Error::RecordTooLarge),
                ) => MutationResult::Rejected {
                    request,
                    code: rejection_code(&error),
                },
                Err(_) => MutationResult::Uncertain {
                    request,
                    sequence: None,
                },
            };
            write_socket(stream, &Message::MutationResult(result))?;
        }
        Message::Read { key } => {
            let read = store.read(&key);
            write_socket(
                stream,
                &Message::ReadResult {
                    applied: read.applied_through,
                    value: read.value,
                },
            )?;
        }
        Message::Status => {
            write_socket(
                stream,
                &Message::StatusResult {
                    leader: store.last_sequence(),
                    follower: peer.confirmed,
                },
            )?;
        }
        _ => return Err(ClientFailure::Protocol("unsupported client message")),
    }
    Ok(())
}

fn mutation_outcome(
    peer: &mut FollowerPeer,
    store: &ProcessStore,
    request: RequestId,
    sequence: Sequence,
    policy: AckPolicy,
) -> MutationResult {
    if policy == AckPolicy::AllReplicasDurable {
        let _ = peer.catch_up(store);
        if peer.confirmed.map_or(0, |value| value.0) < sequence.0 {
            return MutationResult::Uncertain {
                request,
                sequence: Some(sequence),
            };
        }
    }
    MutationResult::Acknowledged {
        request,
        sequence,
        policy,
    }
}

fn rejection_code(error: &Error) -> u16 {
    match error {
        Error::InvalidRequestId => 1,
        Error::ConflictingRequestId { .. } => 2,
        Error::DedupHistoryExpired { .. } => 3,
        Error::RecordTooLarge => 5,
        _ => 255,
    }
}

enum ConnectionFailure {
    Io,
    Storage(Error),
}

impl From<io::Error> for ConnectionFailure {
    fn from(_error: io::Error) -> Self {
        Self::Io
    }
}

impl From<Error> for ConnectionFailure {
    fn from(error: Error) -> Self {
        Self::Storage(error)
    }
}

fn connect(address: SocketAddr) -> io::Result<TcpStream> {
    let stream = TcpStream::connect_timeout(&address, SOCKET_TIMEOUT)?;
    configure(&stream)?;
    Ok(stream)
}

fn configure(stream: &TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(SOCKET_TIMEOUT))?;
    stream.set_write_timeout(Some(SOCKET_TIMEOUT))
}

fn require_loopback(address: SocketAddr) -> Result<(), ClientFailure> {
    if !address.ip().is_loopback() {
        return Err(ClientFailure::Protocol(
            "only loopback addresses are supported",
        ));
    }
    Ok(())
}

fn require_nonzero_port(address: SocketAddr) -> Result<(), ClientFailure> {
    if address.port() == 0 {
        return Err(ClientFailure::Protocol("peer port must be non-zero"));
    }
    Ok(())
}

fn read_socket(stream: &mut TcpStream) -> io::Result<Message> {
    let mut bounded = DeadlineStream::new(stream, FRAME_DEADLINE);
    read_message(&mut bounded)
}

fn write_socket(stream: &mut TcpStream, message: &Message) -> io::Result<()> {
    let mut bounded = DeadlineStream::new(stream, FRAME_DEADLINE);
    write_message(&mut bounded, message)
}

struct DeadlineStream<'a> {
    stream: &'a mut TcpStream,
    deadline: Instant,
}

impl<'a> DeadlineStream<'a> {
    fn new(stream: &'a mut TcpStream, duration: Duration) -> Self {
        Self {
            stream,
            deadline: Instant::now() + duration,
        }
    }

    fn remaining(&self) -> io::Result<Duration> {
        self.deadline
            .checked_duration_since(Instant::now())
            .filter(|duration| !duration.is_zero())
            .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "whole-frame deadline elapsed"))
    }
}

impl Read for DeadlineStream<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.stream.set_read_timeout(Some(self.remaining()?))?;
        self.stream.read(buffer)
    }
}

impl Write for DeadlineStream<'_> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.stream.set_write_timeout(Some(self.remaining()?))?;
        self.stream.write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.set_write_timeout(Some(self.remaining()?))?;
        self.stream.flush()
    }
}

fn protocol(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn open_process_root(
    root: &Path,
    role: Role,
    cluster_id: u64,
    dedup: NonZeroUsize,
    policy: Option<AckPolicy>,
) -> Result<(File, bool), Error> {
    let fresh = match fs::create_dir(root) {
        Ok(()) => true,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => false,
        Err(error) => return Err(error.into()),
    };
    if !fresh && !fs::symlink_metadata(root)?.file_type().is_dir() {
        return Err(Error::InvalidRoot("process root is not a directory"));
    }
    if fresh {
        sync_parent(root)?;
    }
    let owner_path = root.join("OWNER");
    let mut owner = if fresh {
        OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&owner_path)?
    } else {
        require_regular(&owner_path)?;
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(&owner_path)?
    };
    owner.try_lock().map_err(|error| match error {
        TryLockError::WouldBlock => Error::Locked,
        TryLockError::Error(error) => Error::Io(error),
    })?;
    if fresh {
        owner.write_all(OWNER_MARKER)?;
        owner.sync_all()?;
    } else {
        let mut marker = [0_u8; OWNER_MARKER.len()];
        if owner.metadata()?.len() != u64::try_from(OWNER_MARKER.len()).map_err(int_root)? {
            return Err(Error::InvalidRoot("bad process owner marker length"));
        }
        owner.read_exact(&mut marker)?;
        if marker != OWNER_MARKER {
            return Err(Error::InvalidRoot("unsupported process owner marker"));
        }
    }
    let policy_name = match policy {
        Some(AckPolicy::LeaderDurable) => "leader",
        Some(AckPolicy::AllReplicasDurable) => "all",
        None => "none",
    };
    let expected = format!(
        "STRATUM-PROCESS-v1\nrole={}\ncluster={}\ndedup={}\nack={}\n",
        role.name(),
        cluster_id,
        dedup,
        policy_name
    );
    let identity_path = root.join("IDENTITY");
    if fresh {
        let mut identity = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(identity_path)?;
        identity.write_all(expected.as_bytes())?;
        identity.sync_all()?;
        File::open(root)?.sync_all()?;
    } else {
        require_regular(&identity_path)?;
        if fs::metadata(&identity_path)?.len() > IDENTITY_LIMIT {
            return Err(Error::InvalidRoot("process identity exceeds limit"));
        }
        let mut ready = expected.into_bytes();
        ready.extend_from_slice(b"READY\n");
        if fs::read(identity_path)? != ready {
            return Err(Error::InvalidRoot(
                "incompatible or incomplete process identity",
            ));
        }
        if fs::read_dir(root)?.count() != 3 {
            return Err(Error::InvalidRoot(
                "unknown or missing process-root entries",
            ));
        }
    }
    Ok((owner, fresh))
}

fn publish_ready(root: &Path) -> Result<(), Error> {
    let mut identity = OpenOptions::new()
        .append(true)
        .open(root.join("IDENTITY"))?;
    identity.write_all(b"READY\n")?;
    identity.sync_all()?;
    File::open(root)?.sync_all()?;
    Ok(())
}

fn require_regular(path: &Path) -> Result<(), Error> {
    if !fs::symlink_metadata(path)?.file_type().is_file() {
        return Err(Error::InvalidRoot("expected regular process file"));
    }
    Ok(())
}

fn sync_parent(path: &Path) -> Result<(), Error> {
    File::open(
        path.parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new(".")),
    )?
    .sync_all()?;
    Ok(())
}

fn int_root(_: TryFromIntError) -> Error {
    Error::InvalidRoot("process identity integer overflow")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_ROOT: AtomicU64 = AtomicU64::new(1);

    fn listener() -> (TcpListener, SocketAddr) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake leader");
        let address = listener.local_addr().expect("fake leader address");
        (listener, address)
    }

    fn root(name: &str) -> PathBuf {
        let ordinal = NEXT_ROOT.fetch_add(1, Ordering::Relaxed);
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../scratch/replica-process-unit")
            .join(format!("{name}-{}-{ordinal}", std::process::id()));
        fs::create_dir_all(root.parent().expect("root has parent")).expect("create unit parent");
        root
    }

    #[test]
    fn mismatched_response_request_id_is_uncertain() {
        let (listener, address) = listener();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept client");
            configure(&stream).expect("configure client");
            let Message::Mutate { .. } = read_socket(&mut stream).expect("read mutation") else {
                panic!("expected mutation");
            };
            write_socket(
                &mut stream,
                &Message::MutationResult(MutationResult::Acknowledged {
                    request: RequestId::new(ClientId(99), 1).expect("valid wrong request"),
                    sequence: Sequence(1),
                    policy: AckPolicy::LeaderDurable,
                }),
            )
            .expect("write mismatched result");
        });
        let request = RequestId::new(ClientId(7), 1).expect("valid request");
        let result = send_mutation(
            address,
            request,
            Operation::Put {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            },
        );
        assert!(
            matches!(result, Err(ClientFailure::Uncertain { request: value }) if value == request)
        );
        server.join().expect("fake leader joins");
    }

    #[test]
    fn drip_fed_frame_cannot_renew_whole_frame_deadline() {
        let (listener, address) = listener();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept client");
            configure(&stream).expect("configure client");
            assert!(matches!(read_socket(&mut stream), Ok(Message::Status)));
            for _ in 0..32 {
                if stream.write_all(&[0]).is_err() {
                    break;
                }
                thread::sleep(Duration::from_millis(100));
            }
        });
        let started = Instant::now();
        assert!(send_status(address).is_err());
        assert!(started.elapsed() < Duration::from_secs(2));
        server.join().expect("fake leader joins");
    }

    #[test]
    fn durable_leader_identity_refuses_ack_policy_downgrade() {
        let root = root("ack-policy");
        {
            ProcessStore::open(
                &root,
                Role::Leader,
                77,
                NonZeroUsize::new(8).expect("non-zero"),
                Some(AckPolicy::AllReplicasDurable),
            )
            .expect("initialize all-replica leader");
        }
        let reopened = ProcessStore::open(
            &root,
            Role::Leader,
            77,
            NonZeroUsize::new(8).expect("non-zero"),
            Some(AckPolicy::LeaderDurable),
        );
        assert!(matches!(reopened, Err(Error::InvalidRoot(_))));
        fs::remove_dir_all(root).expect("remove test-owned root");
    }
}
