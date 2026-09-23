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
fn two_buffers_with_many_idle_connections_leave_send_credit() {
    let count = (64 * 1024 * 1024) / (2 * wire::MAX_FRAME);
    let config = Config {
        connections: count,
        input_bytes: wire::MAX_FRAME,
        output_bytes: wire::MAX_FRAME,
        io_budget: 1024 * 1024,
        idle: Duration::from_secs(5),
        ..Config::default()
    };
    let server = Server::start(Transport::Multishot, MemoryBackend::default(), config).unwrap();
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

#[test]
fn two_overloaded_slow_peers_return_both_credits_and_healthy_peer_progresses() {
    use stratum_net::{Backend, Reply};
    struct LargeReplies;
    impl Backend for LargeReplies {
        fn execute(&mut self, request: Frame<'_>) -> Reply {
            if request.key == b"healthy" {
                Reply::status(Status::NotFound)
            } else {
                Reply {
                    status: Status::Success,
                    value: vec![0x59; wire::MAX_VALUE],
                }
            }
        }
    }
    let config = Config {
        connections: 3,
        io_budget: 4096,
        output_bytes: wire::MAX_FRAME,
        idle: Duration::from_secs(10),
        ..Config::default()
    };
    let server = Server::start(Transport::Multishot, LargeReplies, config).unwrap();
    let mut healthy = TcpStream::connect(server.address()).unwrap();
    healthy
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let check = |stream: &mut TcpStream, id| {
        stream
            .write_all(
                &wire::encode(Frame {
                    id,
                    command: GET,
                    status: Status::Success,
                    key: b"healthy",
                    value: b"",
                })
                .unwrap(),
            )
            .unwrap();
        let mut bytes = [0; wire::HEADER];
        stream.read_exact(&mut bytes).unwrap();
        let (reply, _) = wire::decode(&bytes).unwrap().unwrap();
        assert_eq!(reply.id, id);
        assert_eq!(reply.status, Status::NotFound);
    };
    check(&mut healthy, 1);
    let writers: Vec<_> = (0..2)
        .map(|peer| {
            let mut socket = TcpStream::connect(server.address()).unwrap();
            socket
                .set_write_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            thread::spawn(move || {
                let key = vec![peer as u8; 4096];
                for id in 0..256 {
                    let frame = wire::encode(Frame {
                        id,
                        command: GET,
                        status: Status::Success,
                        key: &key,
                        value: b"",
                    })
                    .unwrap();
                    if socket.write_all(&frame).is_err() {
                        break;
                    }
                }
                socket // Keep the peer alive without reading; idle timeout is deliberately longer.
            })
        })
        .collect();
    let deadline = Instant::now();
    while server.stats().ingress_overload_closes < 2 {
        assert!(
            deadline.elapsed() < Duration::from_secs(3),
            "fixture must cause both per-peer ingress overflows before idle eviction"
        );
        check(&mut healthy, 2);
        thread::sleep(Duration::from_millis(1));
    }
    check(&mut healthy, 3);
    let peers: Vec<_> = writers
        .into_iter()
        .map(|writer| writer.join().unwrap())
        .collect();
    let stats = server.shutdown().unwrap();
    assert_eq!(stats.ingress_overload_closes, 2);
    assert_eq!(stats.accepted, stats.closed);
    assert!(stats.peak_ingress_bytes <= 3 * 2 * 4096);
    assert_eq!(stratum_uring::Ring::quarantined_rings(), 0);
    drop(peers);
}
