use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    thread,
    time::Duration,
};
use stratum_load::{Config, Outcome, Report, run};
use stratum_net::{Backend, MemoryBackend, Server, Transport};
use stratum_protocol::{self as wire, Frame, Status};

fn small() -> Config {
    Config {
        clients: 1,
        count: 1,
        period_ns: 1_000_000,
        deadline_ns: 100_000_000,
        ..Default::default()
    }
}
fn request(socket: &mut TcpStream) -> Vec<u8> {
    let mut header = vec![0; 28];
    socket.read_exact(&mut header).unwrap();
    let n = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
    header.resize(n, 0);
    socket.read_exact(&mut header[28..]).unwrap();
    header
}
fn response(request: &[u8], status: Status, value: &[u8]) -> Vec<u8> {
    let r = wire::decode(request).unwrap().unwrap().0;
    wire::encode(Frame {
        id: r.id,
        command: r.command | 128,
        status,
        key: b"",
        value,
    })
    .unwrap()
}
fn peer(c: Config, handle: impl FnOnce(TcpStream) + Send + 'static) -> Report {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let thread = thread::spawn(move || {
        let (s, _) = listener.accept().unwrap();
        s.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        s.set_write_timeout(Some(Duration::from_secs(1))).unwrap();
        handle(s);
    });
    let report = run(addr, c).unwrap();
    thread.join().unwrap();
    report.write_tsv(&mut std::io::stdout().lock()).unwrap();
    report
}
#[test]
fn accepted_blocking_backend_checks_values_empty_absence_and_bytes() {
    let server = Server::start(
        Transport::Blocking,
        MemoryBackend::default(),
        Default::default(),
    )
    .unwrap();
    let report = run(server.address(), Config::default()).unwrap();
    assert_eq!(report.events.len(), 16);
    assert!(
        report
            .events
            .iter()
            .all(|e| matches!(e.outcome, Outcome::Success | Outcome::NotFound))
    );
    assert_eq!(
        report
            .events
            .iter()
            .filter(|e| e.outcome == Outcome::NotFound)
            .count(),
        4
    );
    for e in &report.events {
        assert!(e.scheduled_ns <= e.first_attempt_ns.unwrap());
        assert!(e.first_attempt_ns <= e.full_send_ns);
        assert!(e.full_send_ns <= e.validated_ns);
        assert_eq!(e.validated_ns, Some(e.terminal_ns));
    }
    let stats = server.shutdown().unwrap();
    assert_eq!(
        stats.read_bytes,
        report.events.iter().map(|e| e.tx_bytes as u64).sum::<u64>()
    );
    assert_eq!(
        stats.sent_bytes,
        report.events.iter().map(|e| e.rx_bytes as u64).sum::<u64>()
    );
}
#[test]
fn one_byte_socket_turns_and_fragmented_responses() {
    let c = Config {
        count: 4,
        io_chunk: 1,
        deadline_ns: 500_000_000,
        ..small()
    };
    let report = peer(c, |mut s| {
        let mut backend = MemoryBackend::default();
        for _ in 0..4 {
            let req = request(&mut s);
            let reply = backend.execute(wire::decode(&req).unwrap().unwrap().0);
            let bytes = response(&req, reply.status, &reply.value);
            for byte in bytes {
                s.write_all(&[byte]).unwrap();
            }
        }
    });
    assert!(
        report
            .events
            .iter()
            .all(|e| matches!(e.outcome, Outcome::Success | Outcome::NotFound))
    );
}
#[test]
fn malformed_oversized_and_mismatched_id_are_protocol_errors() {
    for kind in 0..3 {
        let report = peer(small(), move |mut s| {
            let req = request(&mut s);
            let mut reply = response(&req, Status::Success, b"");
            match kind {
                0 => reply[0] = 0,
                1 => reply[8..12].copy_from_slice(&1_000_000u32.to_le_bytes()),
                _ => reply[12] ^= 1,
            }
            s.write_all(&reply).unwrap();
        });
        assert_eq!(report.events[0].outcome, Outcome::ProtocolError);
        assert_eq!(report.events[0].validated_ns, None);
    }
}
#[test]
fn wrong_get_value_is_not_validated_success() {
    let report = peer(
        Config {
            count: 2,
            ..small()
        },
        |mut s| {
            for i in 0..2 {
                let req = request(&mut s);
                s.write_all(&response(
                    &req,
                    Status::Success,
                    if i == 0 { b"" } else { b"wrong" },
                ))
                .unwrap();
            }
        },
    );
    assert_eq!(report.events[0].outcome, Outcome::Success);
    assert_eq!(report.events[1].outcome, Outcome::ProtocolError);
}
#[test]
fn rejection_preserves_unknown_oracle_without_assuming_absence() {
    let report = peer(
        Config {
            count: 2,
            ..small()
        },
        |mut s| {
            let req = request(&mut s);
            s.write_all(&response(&req, Status::Rejected, b"")).unwrap();
            thread::sleep(Duration::from_millis(10));
        },
    );
    assert_eq!(report.events[0].outcome, Outcome::Rejected);
    assert_eq!(report.events[1].outcome, Outcome::UnsentDependency);
}
#[test]
fn rejected_delete_preserves_previous_value() {
    let report = peer(
        Config {
            count: 4,
            ..small()
        },
        |mut s| {
            let mut backend = MemoryBackend::default();
            for i in 0..4 {
                let req = request(&mut s);
                let bytes = if i == 2 {
                    response(&req, Status::Rejected, b"")
                } else {
                    let r = backend.execute(wire::decode(&req).unwrap().unwrap().0);
                    response(&req, r.status, &r.value)
                };
                s.write_all(&bytes).unwrap();
            }
        },
    );
    assert_eq!(report.events[2].outcome, Outcome::Rejected);
    assert_eq!(report.events[3].outcome, Outcome::Success);
}
#[test]
fn indeterminate_and_backend_failure_halt_dependent_history() {
    for (status, outcome) in [
        (Status::Indeterminate, Outcome::Indeterminate),
        (Status::Failure, Outcome::BackendError),
    ] {
        let report = peer(
            Config {
                count: 4,
                ..small()
            },
            move |mut s| {
                let req = request(&mut s);
                s.write_all(&response(&req, status, b"")).unwrap();
            },
        );
        assert_eq!(report.events[0].outcome, outcome);
        assert!(report.events[0].validated_ns.is_some());
        assert!(
            report.events[1..]
                .iter()
                .all(|e| e.outcome == Outcome::UnsentHalted)
        );
    }
}
#[test]
fn delay_overflows_bounded_queue_but_keeps_entire_schedule() {
    let c = Config {
        count: 30,
        period_ns: 100_000,
        deadline_ns: 5_000_000,
        queue_limit: 1,
        ..small()
    };
    let report = peer(c, |mut s| {
        let _ = request(&mut s);
        thread::sleep(Duration::from_millis(20));
    });
    assert_eq!(report.events.len(), c.count);
    assert_eq!(report.events[0].outcome, Outcome::Timeout);
    assert!(
        report
            .events
            .iter()
            .any(|e| e.outcome == Outcome::UnsentQueueFull)
    );
    for (id, e) in report.events.iter().enumerate() {
        assert_eq!(e.id, id);
        assert_eq!(e.scheduled_ns, id as u64 * c.period_ns);
        assert_ne!(e.outcome, Outcome::Planned);
    }
}
#[test]
fn partial_send_timeout_keeps_actual_byte_count() {
    let c = Config {
        io_chunk: 1,
        deadline_ns: 1_000_000,
        ..small()
    };
    let report = peer(c, |_s| {
        thread::sleep(Duration::from_millis(10));
    });
    let e = &report.events[0];
    assert!(matches!(
        e.outcome,
        Outcome::Timeout | Outcome::UnsentDeadline
    ));
    assert!(e.tx_bytes <= 68);
    assert_eq!(e.full_send_ns.is_some(), e.tx_bytes == 68);
}
#[test]
fn eof_and_refusal_remain_transport_and_unsent() {
    let report = peer(small(), |mut s| {
        let _ = request(&mut s);
    });
    assert_eq!(report.events[0].outcome, Outcome::TransportError);
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    drop(l);
    let report = run(addr, small()).unwrap();
    assert_eq!(report.events[0].outcome, Outcome::UnsentConnect);
    assert_eq!(report.connections[0].outcome, "refused");
    assert!(report.connections[0].os_error.is_some());
    assert_eq!(report.events[0].tx_bytes, 0);
}
#[test]
fn unsolicited_trailing_frame_halts_next_request() {
    let report = peer(
        Config {
            count: 2,
            period_ns: 20_000_000,
            ..small()
        },
        |mut s| {
            let req = request(&mut s);
            let reply = response(&req, Status::Success, b"");
            s.write_all(&[reply.as_slice(), reply.as_slice()].concat())
                .unwrap();
            thread::sleep(Duration::from_millis(30));
        },
    );
    assert_eq!(report.events[0].outcome, Outcome::Success);
    assert_eq!(report.events[1].outcome, Outcome::UnsentHalted);
    assert_eq!(report.idle_faults, 1);
}
#[test]
fn invalid_and_overflowing_config_fail_before_connect() {
    for config in [
        Config {
            count: 100_001,
            ..small()
        },
        Config {
            period_ns: u64::MAX,
            ..small()
        },
        Config {
            clients: 200,
            ..small()
        },
        Config {
            queue_limit: 0,
            ..small()
        },
    ] {
        assert_eq!(
            run("127.0.0.1:1".parse().unwrap(), config)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidInput
        );
    }
}

#[test]
fn get_indeterminate_is_valid_backend_uncertainty() {
    let report = peer(
        Config {
            count: 3,
            ..small()
        },
        |mut s| {
            let req = request(&mut s);
            s.write_all(&response(&req, Status::Success, b"")).unwrap();
            let req = request(&mut s);
            s.write_all(&response(&req, Status::Indeterminate, b""))
                .unwrap();
        },
    );
    assert_eq!(report.events[1].outcome, Outcome::Indeterminate);
    assert!(report.events[1].validated_ns.is_some());
    assert_eq!(report.events[2].outcome, Outcome::UnsentHalted);
}
