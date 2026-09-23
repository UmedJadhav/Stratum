//! Bounded fixed-schedule validating TCP client. No durability promise is inferred
//! from transport success; the selected server backend supplies that contract.
use std::{
    collections::VecDeque,
    io::{self, Read, Write},
    net::{SocketAddr, TcpStream},
    thread,
    time::{Duration, Instant},
};
use stratum_protocol::{self as wire, DELETE, Frame, GET, PUT, Status};

/// Configuration caps are laboratory bounds, not a 200-client qualification.
#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub clients: usize,
    pub count: usize,
    pub seed: u64,
    pub period_ns: u64,
    pub deadline_ns: u64,
    pub queue_limit: usize,
    pub io_chunk: usize,
    pub connect_timeout: Duration,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            clients: 2,
            count: 16,
            seed: 19,
            period_ns: 5_000_000,
            deadline_ns: 100_000_000,
            queue_limit: 8,
            io_chunk: 4096,
            connect_timeout: Duration::from_millis(50),
        }
    }
}
impl Config {
    pub fn validate(&self) -> io::Result<()> {
        if !(1..=32).contains(&self.clients)
            || !(1..=100_000).contains(&self.count)
            || !(1..=1024).contains(&self.queue_limit)
            || !(1..=4096).contains(&self.io_chunk)
            || self.period_ns == 0
            || !(1..=5_000_000_000).contains(&self.deadline_ns)
            || self
                .period_ns
                .checked_mul(self.count as u64)
                .is_none_or(|n| n > 10_000_000_000)
            || self.connect_timeout.is_zero()
            || self.connect_timeout > Duration::from_millis(100)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid bounded load configuration",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outcome {
    Planned,
    Success,
    NotFound,
    Rejected,
    Indeterminate,
    BackendError,
    ProtocolError,
    TransportError,
    Timeout,
    UnsentQueueFull,
    UnsentDeadline,
    UnsentConnect,
    UnsentHalted,
    UnsentDependency,
}
impl Outcome {
    pub fn label(self) -> &'static str {
        match self {
            Self::Planned => "planned",
            Self::Success => "success",
            Self::NotFound => "not_found",
            Self::Rejected => "rejected",
            Self::Indeterminate => "indeterminate",
            Self::BackendError => "backend_error",
            Self::ProtocolError => "protocol_error",
            Self::TransportError => "transport_error",
            Self::Timeout => "timeout",
            Self::UnsentQueueFull => "unsent_queue_full",
            Self::UnsentDeadline => "unsent_deadline",
            Self::UnsentConnect => "unsent_connect",
            Self::UnsentHalted => "unsent_halted",
            Self::UnsentDependency => "unsent_dependency",
        }
    }
    fn halts(self) -> bool {
        matches!(
            self,
            Self::Indeterminate
                | Self::BackendError
                | Self::ProtocolError
                | Self::TransportError
                | Self::Timeout
        )
    }
}

/// Times share one controller Instant origin. RX retains even an invalid prefix.
#[derive(Clone, Debug)]
pub struct Event {
    pub id: usize,
    pub client: usize,
    pub command: u8,
    pub scheduled_ns: u64,
    pub first_attempt_ns: Option<u64>,
    pub full_send_ns: Option<u64>,
    pub validated_ns: Option<u64>,
    pub terminal_ns: u64,
    pub tx_bytes: usize,
    pub rx_bytes: usize,
    pub outcome: Outcome,
    pub response: [u8; 44],
}
#[derive(Clone, Copy, Debug)]
pub struct ConnectionResult {
    pub outcome: &'static str,
    pub os_error: Option<i32>,
    pub idle_outcome: &'static str,
    pub idle_ns: Option<u64>,
    pub idle_os_error: Option<i32>,
    pub unexpected_byte: Option<u8>,
}
#[derive(Debug)]
pub struct Report {
    pub config: Config,
    pub events: Vec<Event>,
    pub end_ns: u64,
    pub idle_faults: usize,
    pub connections: Vec<ConnectionResult>,
}
impl Report {
    /// Fixed ASCII fields and hex bytes avoid ad-hoc JSON escaping.
    /// A failed output write returns an error; absence of footer means incomplete.
    pub fn write_tsv(&self, out: &mut impl Write) -> io::Result<()> {
        let c = self.config;
        writeln!(
            out,
            "STRATUM_LOAD\t1\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            c.count,
            c.clients,
            c.seed,
            c.period_ns,
            c.deadline_ns,
            c.queue_limit,
            c.io_chunk,
            self.end_ns,
            self.idle_faults
        )?;
        for (id, connection) in self.connections.iter().enumerate() {
            writeln!(
                out,
                "C\t{id}\t{}\t{}\t{}\t{}\t{}\t{}",
                connection.outcome,
                connection
                    .os_error
                    .map_or_else(|| "-".into(), |n| n.to_string()),
                connection.idle_outcome,
                opt(connection.idle_ns),
                connection
                    .idle_os_error
                    .map_or_else(|| "-".into(), |n| n.to_string()),
                connection
                    .unexpected_byte
                    .map_or_else(|| "-".into(), |n| format!("{n:02x}"))
            )?;
        }
        for e in &self.events {
            write!(
                out,
                "E\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t",
                e.id,
                e.client,
                e.command,
                e.scheduled_ns,
                opt(e.first_attempt_ns),
                opt(e.full_send_ns),
                opt(e.validated_ns),
                e.terminal_ns,
                e.tx_bytes,
                e.rx_bytes,
                e.outcome.label()
            )?;
            for byte in &e.response[..e.rx_bytes] {
                write!(out, "{byte:02x}")?;
            }
            writeln!(out)?;
        }
        writeln!(out, "END\t{}", self.events.len())
    }
}
fn opt(value: Option<u64>) -> String {
    value.map_or_else(|| "-".into(), |n| n.to_string())
}
fn now(origin: Instant) -> u64 {
    origin.elapsed().as_nanos().min(u64::MAX as u128) as u64
}
fn command(id: usize, clients: usize) -> u8 {
    match (id / clients) % 4 {
        0 => PUT,
        2 => DELETE,
        _ => GET,
    }
}
fn key(seed: u64, client: usize) -> [u8; 24] {
    let mut key = [0; 24];
    key[..8].copy_from_slice(b"strload\0");
    key[8..16].copy_from_slice(&seed.to_le_bytes());
    key[16..].copy_from_slice(&(client as u64).to_le_bytes());
    key
}
fn value(c: Config, id: usize) -> Vec<u8> {
    let cycle = id / c.clients / 4;
    if cycle % 2 == 1 {
        return Vec::new();
    }
    [c.seed.to_le_bytes(), (cycle as u64).to_le_bytes()].concat()
}
struct Active {
    id: usize,
    bytes: Vec<u8>,
}
struct Client {
    socket: Option<TcpStream>,
    queue: VecDeque<usize>,
    active: Option<Active>,
    // Outer None = unknown, inner None = known absent.
    oracle: Option<Option<Vec<u8>>>,
    halted: bool,
}

/// Run a finite fixed schedule against an explicit address. Refusal/EOF are data,
/// while configuration/setup resource failures are returned errors.
/// No reconnect/retry occurs after a possibly committed mutation.
pub fn run(address: SocketAddr, config: Config) -> io::Result<Report> {
    config.validate()?;
    let mut events = Vec::new();
    events
        .try_reserve_exact(config.count)
        .map_err(io::Error::other)?;
    for id in 0..config.count {
        events.push(Event {
            id,
            client: id % config.clients,
            command: command(id, config.clients),
            scheduled_ns: id as u64 * config.period_ns,
            first_attempt_ns: None,
            full_send_ns: None,
            validated_ns: None,
            terminal_ns: 0,
            tx_bytes: 0,
            rx_bytes: 0,
            outcome: Outcome::Planned,
            response: [0; 44],
        });
    }
    let mut clients = Vec::new();
    let mut connections = Vec::new();
    for _ in 0..config.clients {
        let socket = match TcpStream::connect_timeout(&address, config.connect_timeout) {
            Ok(socket) => {
                connections.push(ConnectionResult {
                    outcome: "connected",
                    os_error: None,
                    idle_outcome: "none",
                    idle_ns: None,
                    idle_os_error: None,
                    unexpected_byte: None,
                });
                Some(socket)
            }
            Err(error) => {
                let outcome = match error.kind() {
                    io::ErrorKind::ConnectionRefused => "refused",
                    io::ErrorKind::TimedOut => "timeout",
                    io::ErrorKind::NetworkUnreachable
                    | io::ErrorKind::HostUnreachable
                    | io::ErrorKind::AddrNotAvailable => "unreachable",
                    io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::ConnectionReset
                    | io::ErrorKind::NotConnected => "transport",
                    _ => return Err(error),
                };
                connections.push(ConnectionResult {
                    outcome,
                    os_error: error.raw_os_error(),
                    idle_outcome: "none",
                    idle_ns: None,
                    idle_os_error: None,
                    unexpected_byte: None,
                });
                None
            }
        };
        if let Some(socket) = &socket {
            socket.set_nonblocking(true)?;
            socket.set_nodelay(true)?;
        }
        let mut queue = VecDeque::new();
        queue
            .try_reserve_exact(config.queue_limit)
            .map_err(io::Error::other)?;
        clients.push(Client {
            socket,
            queue,
            active: None,
            oracle: None,
            halted: false,
        });
    }
    let origin = Instant::now();
    let mut next = 0;
    let mut idle_faults = 0;
    loop {
        let time = now(origin);
        while next < events.len() && events[next].scheduled_ns <= time {
            let e = &mut events[next];
            let client = &mut clients[e.client];
            let outcome = if client.socket.is_none() {
                Some(Outcome::UnsentConnect)
            } else if client.halted {
                Some(Outcome::UnsentHalted)
            } else if client.queue.len() == config.queue_limit {
                Some(Outcome::UnsentQueueFull)
            } else {
                None
            };
            if let Some(outcome) = outcome {
                e.outcome = outcome;
                e.terminal_ns = time;
            } else {
                client.queue.push_back(next);
            }
            next += 1;
        }
        for (client_id, client) in clients.iter_mut().enumerate() {
            if client.active.is_none() {
                if !client.halted
                    && let Some(socket) = &client.socket
                {
                    let mut extra = [0; 1];
                    let fault = match socket.peek(&mut extra) {
                        Err(e)
                            if matches!(
                                e.kind(),
                                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                            ) =>
                        {
                            None
                        }
                        Ok(0) => Some(("eof", None, None)),
                        Ok(_) => Some(("unexpected_data", None, Some(extra[0]))),
                        Err(e) => Some(("transport", e.raw_os_error(), None)),
                    };
                    if let Some((kind, errno, byte)) = fault {
                        client.halted = true;
                        idle_faults += 1;
                        let record = &mut connections[client_id];
                        record.idle_outcome = kind;
                        record.idle_ns = Some(now(origin));
                        record.idle_os_error = errno;
                        record.unexpected_byte = byte;
                    }
                }
                while let Some(id) = client.queue.pop_front() {
                    let e = &mut events[id];
                    let time = now(origin);
                    let outcome = if client.halted {
                        Some(Outcome::UnsentHalted)
                    } else if time >= e.scheduled_ns + config.deadline_ns {
                        Some(Outcome::UnsentDeadline)
                    } else if e.command == GET && client.oracle.is_none() {
                        Some(Outcome::UnsentDependency)
                    } else {
                        None
                    };
                    if let Some(outcome) = outcome {
                        e.outcome = outcome;
                        e.terminal_ns = time;
                        continue;
                    }
                    let payload = if e.command == PUT {
                        value(config, id)
                    } else {
                        Vec::new()
                    };
                    let bytes = wire::encode(Frame {
                        id: id as u64,
                        command: e.command,
                        status: Status::Success,
                        key: &key(config.seed, e.client),
                        value: &payload,
                    })
                    .map_err(io::Error::other)?;
                    client.active = Some(Active { id, bytes });
                    break;
                }
            }
            if let Some(active) = client.active.take() {
                let e = &mut events[active.id];
                let socket = client
                    .socket
                    .as_mut()
                    .expect("only connected clients queue requests");
                if let Some((outcome, validated, terminal)) =
                    step(socket, &active, e, &mut client.oracle, config, origin)
                {
                    e.outcome = outcome;
                    e.terminal_ns = terminal;
                    if validated {
                        e.validated_ns = Some(e.terminal_ns);
                    }
                    if outcome.halts() {
                        client.halted = true;
                        let _ = socket.shutdown(std::net::Shutdown::Both);
                    }
                } else {
                    client.active = Some(active);
                }
            }
        }
        if next == events.len()
            && clients
                .iter()
                .all(|c| c.active.is_none() && c.queue.is_empty())
        {
            break;
        }
        thread::sleep(Duration::from_micros(100));
    }
    Ok(Report {
        config,
        events,
        end_ns: now(origin),
        idle_faults,
        connections,
    })
}

/// One bounded write call. Positive returns alone advance actual-byte accounting.
fn write_turn(
    writer: &mut impl Write,
    bytes: &[u8],
    offset: &mut usize,
    chunk: usize,
) -> io::Result<()> {
    let end = bytes.len().min(*offset + chunk);
    match writer.write(&bytes[*offset..end]) {
        Ok(0) => Err(io::ErrorKind::WriteZero.into()),
        Ok(n) if n <= end - *offset => {
            *offset += n;
            Ok(())
        }
        Ok(_) => Err(io::Error::other("writer violated length contract")),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
            ) =>
        {
            Ok(())
        }
        Err(e) => Err(e),
    }
}
fn step(
    socket: &mut TcpStream,
    active: &Active,
    e: &mut Event,
    oracle: &mut Option<Option<Vec<u8>>>,
    c: Config,
    origin: Instant,
) -> Option<(Outcome, bool, u64)> {
    if now(origin) >= e.scheduled_ns + c.deadline_ns {
        return Some((Outcome::Timeout, false, now(origin)));
    }
    if e.tx_bytes < active.bytes.len() {
        e.first_attempt_ns.get_or_insert_with(|| now(origin));
        if write_turn(socket, &active.bytes, &mut e.tx_bytes, c.io_chunk).is_err() {
            return Some((Outcome::TransportError, false, now(origin)));
        }
        if e.tx_bytes == active.bytes.len() {
            e.full_send_ns = Some(now(origin));
        } else {
            return None;
        }
    }
    let target = if e.rx_bytes < wire::HEADER {
        wire::HEADER
    } else {
        u32::from_le_bytes(e.response[8..12].try_into().expect("received header")) as usize
    };
    if !(wire::HEADER..=e.response.len()).contains(&target) || e.rx_bytes >= target {
        return Some((Outcome::ProtocolError, false, now(origin)));
    }
    let end = target.min(e.rx_bytes + c.io_chunk);
    match socket.read(&mut e.response[e.rx_bytes..end]) {
        Ok(0) => return Some((Outcome::TransportError, false, now(origin))),
        Ok(n) => e.rx_bytes += n,
        Err(err)
            if matches!(
                err.kind(),
                io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
            ) =>
        {
            return None;
        }
        Err(_) => return Some((Outcome::TransportError, false, now(origin))),
    }
    if now(origin) >= e.scheduled_ns + c.deadline_ns {
        return Some((Outcome::Timeout, false, now(origin)));
    }
    if e.rx_bytes >= wire::HEADER {
        let size =
            u32::from_le_bytes(e.response[8..12].try_into().expect("received header")) as usize;
        if size > e.response.len() {
            return Some((Outcome::ProtocolError, false, now(origin)));
        }
    }
    match wire::decode(&e.response[..e.rx_bytes]) {
        Err(_) => Some((Outcome::ProtocolError, false, now(origin))),
        Ok(None) => None,
        Ok(Some((reply, consumed))) => {
            if consumed != e.rx_bytes || reply.id != e.id as u64 || reply.command != e.command | 128
            {
                return Some((Outcome::ProtocolError, false, now(origin)));
            }
            let outcome = match reply.status {
                Status::Success if e.command == GET => {
                    if oracle
                        .as_ref()
                        .and_then(|v| v.as_ref())
                        .is_none_or(|v| v != reply.value)
                    {
                        return Some((Outcome::ProtocolError, false, now(origin)));
                    }
                    Outcome::Success
                }
                Status::Success => Outcome::Success,
                Status::NotFound if e.command == GET && *oracle == Some(None) => Outcome::NotFound,
                Status::Rejected => Outcome::Rejected,
                Status::Indeterminate => Outcome::Indeterminate,
                Status::Failure => Outcome::BackendError,
                _ => return Some((Outcome::ProtocolError, false, now(origin))),
            };
            Some(finish_reply(outcome, e, oracle, c, now(origin)))
        }
    }
}

fn finish_reply(
    outcome: Outcome,
    e: &Event,
    oracle: &mut Option<Option<Vec<u8>>>,
    c: Config,
    completed: u64,
) -> (Outcome, bool, u64) {
    if completed >= e.scheduled_ns + c.deadline_ns {
        return (Outcome::Timeout, false, completed);
    }
    if outcome == Outcome::Success && e.command != GET {
        *oracle = Some(if e.command == PUT {
            Some(value(c, e.id))
        } else {
            None
        });
    }
    (outcome, true, completed)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn completion_crossing_deadline_does_not_update_oracle() {
        let c = Config::default();
        let e = Event {
            id: 0,
            client: 0,
            command: PUT,
            scheduled_ns: 0,
            first_attempt_ns: Some(0),
            full_send_ns: Some(1),
            validated_ns: None,
            terminal_ns: 0,
            tx_bytes: 68,
            rx_bytes: 28,
            outcome: Outcome::Planned,
            response: [0; 44],
        };
        let mut oracle = None;
        let result = finish_reply(Outcome::Success, &e, &mut oracle, c, c.deadline_ns);
        assert_eq!(result, (Outcome::Timeout, false, c.deadline_ns));
        assert_eq!(oracle, None);
    }
    struct Short {
        bytes: Vec<u8>,
        call: usize,
    }
    impl Write for Short {
        fn write(&mut self, b: &[u8]) -> io::Result<usize> {
            self.call += 1;
            match self.call {
                1 => Err(io::ErrorKind::Interrupted.into()),
                3 => Err(io::ErrorKind::WouldBlock.into()),
                _ => {
                    let n = 2.min(b.len());
                    self.bytes.extend_from_slice(&b[..n]);
                    Ok(n)
                }
            }
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    #[test]
    fn short_io_and_backpressure_keep_suffix_and_actual_bytes() {
        let mut writer = Short {
            bytes: vec![],
            call: 0,
        };
        let mut offset = 0;
        let expected = b"abcdefgh";
        write_turn(&mut writer, expected, &mut offset, 3).unwrap();
        assert_eq!(offset, 0);
        write_turn(&mut writer, expected, &mut offset, 3).unwrap();
        assert_eq!(offset, 2);
        write_turn(&mut writer, expected, &mut offset, 3).unwrap();
        assert_eq!(offset, 2);
        while offset < expected.len() {
            write_turn(&mut writer, expected, &mut offset, 3).unwrap();
        }
        assert_eq!(writer.bytes, expected);
    }
}
