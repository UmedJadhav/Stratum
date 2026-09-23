#![cfg(target_os = "linux")]
use std::{
    io::{Read, Write},
    net::TcpStream,
    thread,
    time::{Duration, Instant},
};
use stratum_net::{Config, MemoryBackend, Server, Transport};
use stratum_protocol::{self as wire, Frame, GET, Status};
#[test]
fn maximum_io_budget_and_idle_receives_leave_send_credit() {
    let count = (64 * 1024 * 1024) / (2 * wire::MAX_FRAME);
    let config = Config {
        connections: count,
        input_bytes: wire::MAX_FRAME,
        output_bytes: wire::MAX_FRAME,
        io_budget: 1024 * 1024,
        idle: Duration::from_secs(5),
        ..Config::default()
    };
    let server = Server::start(Transport::Uring, MemoryBackend::default(), config).unwrap();
    let mut clients: Vec<_> = (0..count)
        .map(|_| {
            let socket = TcpStream::connect(server.address()).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            socket
        })
        .collect();
    let start = Instant::now();
    while server.stats().accepted < count as u64 {
        assert!(start.elapsed() < Duration::from_secs(3));
        thread::sleep(Duration::from_millis(1));
    }
    // Request on the last connection: earlier idle receives must not monopolize credits.
    for id in 0..32 {
        let socket = clients.last_mut().unwrap();
        let request = wire::encode(Frame {
            id,
            command: GET,
            status: Status::Success,
            key: b"missing",
            value: b"",
        })
        .unwrap();
        socket.write_all(&request).unwrap();
        let mut reply = [0u8; wire::HEADER];
        socket.read_exact(&mut reply).unwrap();
        let (frame, n) = wire::decode(&reply).unwrap().unwrap();
        assert_eq!(n, wire::HEADER);
        assert_eq!(frame.id, id);
        assert_eq!(frame.status, Status::NotFound);
    }
    let stats = server.shutdown().unwrap();
    assert_eq!(stats.responses_sent, 32);
    assert_eq!(stats.accepted, stats.closed);
    assert!(stats.peak_ring_bytes > 0);
    assert!(stats.peak_ring_bytes <= (count * 2 * 64 * 1024) as u64);
    assert_eq!(stratum_uring::Ring::quarantined_rings(), 0);
}
