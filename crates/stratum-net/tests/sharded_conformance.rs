#![cfg(target_os="linux")]
// Fixture/import/transport changes only. Assertion suffix is byte-identical to conformance.rs.
mod fixture {
    pub use stratum_net::{Backend,Config,MemoryBackend,Reply,Transport};
    pub struct Server(pub stratum_net::sharded::Server);
    pub fn mode(t:Transport)->stratum_net::sharded::Mode {if matches!(t,Transport::Multishot){stratum_net::sharded::Mode::Multishot}else{stratum_net::sharded::Mode::SingleShot}}
    impl Server {
        // Arbitrary Recorded/Failure/Held fixtures intentionally have one owner.
        pub fn start<B:Backend>(t:Transport,b:B,c:Config)->std::io::Result<Self>{stratum_net::sharded::Server::start_backend(mode(t),b,c).map(Self)}
        pub fn address(&self)->std::net::SocketAddr{self.0.addresses()[0]}
        pub fn stats(&self)->stratum_net::Stats{self.0.stats()}
        pub fn shutdown(self)->std::io::Result<stratum_net::Stats>{self.0.shutdown_stats()}
        pub fn shutdown_timeout(&mut self,t:std::time::Duration)->std::io::Result<stratum_net::Stats>{self.0.shutdown_timeout(t)}
    }
}
use std::{
    io::{Read, Write},
    net::{Shutdown, TcpStream},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};
use fixture::{Backend, Config, MemoryBackend, Reply, Server, Transport};
use stratum_protocol::{self as wire, DELETE, Frame, GET, PUT, Status};
fn transports() -> Vec<Transport> {
    let mut modes=vec![Transport::Uring];
    if std::env::var_os("STRATUM_TEST_MULTISHOT").is_some(){modes.push(Transport::Multishot);}
    modes
}
fn fixtures() -> Vec<(Transport, bool)> {
    transports()
        .into_iter()
        .flat_map(|t| [(t, false), (t, true)])
        .collect()
}
fn start(transport:Transport,durable:bool,c:Config)->Server {
    static NEXT:std::sync::atomic::AtomicU64=std::sync::atomic::AtomicU64::new(0);
    let root=std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scratch/sharded-conformance");
    std::fs::create_dir_all(&root).unwrap();
    let path=root.join(format!("fixture-{}-{}-{}",std::process::id(),std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos(),NEXT.fetch_add(1,std::sync::atomic::Ordering::Relaxed)));
    if durable {std::fs::create_dir(&path).unwrap();}
    Server(stratum_net::sharded::Server::start_factory(2,fixture::mode(transport),c,|owner| {
        if durable {Ok(Box::new(stratum_net::DurableBackend::open(path.join(format!("shard-{owner}")),stratum_background::Options {workers:1,..Default::default()}).unwrap()))}
        else {Ok(Box::new(MemoryBackend::default()))}
    }).unwrap())
}
fn socket(s: &Server) -> TcpStream {
    let t = TcpStream::connect(s.address()).unwrap();
    t.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    t.set_write_timeout(Some(Duration::from_secs(3))).unwrap();
    t
}
fn request(id: u64, cmd: u8, k: &[u8], v: &[u8]) -> Vec<u8> {
    wire::encode(Frame {
        id,
        command: cmd,
        status: Status::Success,
        key: k,
        value: v,
    })
    .unwrap()
}
fn response(t: &mut TcpStream, id: u64, cmd: u8, status: Status, value: &[u8]) {
    let mut b = vec![0; wire::HEADER];
    t.read_exact(&mut b).unwrap();
    let n = u32::from_le_bytes(b[8..12].try_into().unwrap()) as usize;
    assert!((wire::HEADER..=wire::MAX_FRAME).contains(&n));
    b.resize(n, 0);
    t.read_exact(&mut b[wire::HEADER..]).unwrap();
    let (r, n) = wire::decode(&b).unwrap().unwrap();
    assert_eq!(n, b.len());
    assert_eq!(
        (r.id, r.command, r.status, r.key, r.value),
        (id, cmd | 128, status, &[][..], value)
    );
}
fn wait_until(f: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(3);
    while !f() {
        assert!(Instant::now() < deadline, "condition timed out");
        thread::sleep(Duration::from_millis(2));
    }
}
#[test]
fn same_mixed_pipeline_oracle_and_half_close_reconnect() {
    for (transport, durable) in fixtures() {
        let s = start(transport, durable, Config::default());
        let mut t = socket(&s);
        let mut model = std::collections::BTreeMap::<Vec<u8>, Vec<u8>>::new();
        let mut expected = Vec::new();
        let mut bytes = Vec::new();
        let mut mutations = 0;
        for i in 0..128u64 {
            let id = 1000 - i;
            let key = vec![(i % 9) as u8];
            let value = i.to_le_bytes().to_vec();
            let cmd = match i % 5 {
                0 | 1 => PUT,
                2 | 3 => GET,
                _ => DELETE,
            };
            let (status, result) = match cmd {
                PUT => {
                    model.insert(key.clone(), value.clone());
                    mutations += 1;
                    (Status::Success, vec![])
                }
                DELETE => {
                    model.remove(&key);
                    mutations += 1;
                    (Status::Success, vec![])
                }
                _ => match model.get(&key) {
                    Some(v) => (Status::Success, v.clone()),
                    None => (Status::NotFound, vec![]),
                },
            };
            bytes.extend(request(
                id,
                cmd,
                &key,
                if cmd == PUT { &value } else { b"" },
            ));
            expected.push((id, cmd, status, result));
        }
        t.write_all(&bytes).unwrap();
        t.shutdown(Shutdown::Write).unwrap();
        for (id, cmd, status, v) in &expected {
            response(&mut t, *id, *cmd, *status, v);
        }
        assert_eq!(t.read(&mut [0]).unwrap(), 0);
        drop(t);
        let mut t = socket(&s);
        t.write_all(&request(1, 99, b"", b"")).unwrap();
        response(&mut t, 1, 99, Status::UnknownCommand, b"");
        drop(t);
        wait_until(|| s.stats().responses_sent == 129);
        let stats = s.shutdown().unwrap();
        assert_eq!(stats.executed, 129);
        assert_eq!(stats.mutation_success_sent, mutations);
        assert_eq!(stats.accepted, stats.closed);
    }
}
#[test]
fn every_network_split_including_empty_and_binary() {
    for (transport, durable) in fixtures() {
        let s = start(transport, durable, Config::default());
        let mut t = socket(&s);
        for cmd in [PUT, GET, DELETE] {
            let b = request(7, cmd, b"\0x", if cmd == PUT { b"\0v" } else { b"" });
            for split in 0..=b.len() {
                t.write_all(&b[..split]).unwrap();
                thread::yield_now();
                t.write_all(&b[split..]).unwrap();
                response(
                    &mut t,
                    7,
                    cmd,
                    Status::Success,
                    if cmd == GET { b"\0v" } else { b"" },
                );
            }
        }
        s.shutdown().unwrap();
    }
}
#[test]
fn maximum_value_and_backpressure() {
    for (transport, durable) in fixtures() {
        let c = Config {
            idle: Duration::from_millis(200),
            ..Config::default()
        };
        let s = start(transport, durable, c.clone());
        let mut t = socket(&s);
        let v = vec![42; wire::MAX_VALUE];
        let key = vec![19; wire::MAX_KEY];
        t.write_all(&request(1, PUT, &key, &v)).unwrap();
        response(&mut t, 1, PUT, Status::Success, b"");
        t.write_all(&request(2, GET, &key, b"")).unwrap();
        response(&mut t, 2, GET, Status::Success, &v);
        let mut pipeline = Vec::new();
        for id in 3..100 {
            pipeline.extend(request(id, GET, &key, b""));
        }
        t.write_all(&pipeline).unwrap();
        let mut healthy = socket(&s);
        healthy
            .write_all(&request(555, GET, b"missing", b""))
            .unwrap();
        response(&mut healthy, 555, GET, Status::NotFound, b"");
        drop(healthy);
        thread::sleep(Duration::from_millis(500));
        let stats = s.stats();
        assert!(stats.peak_input <= c.input_bytes as u64);
        assert!(stats.peak_output <= c.output_bytes as u64);
        assert!(stats.executed < 100, "slow reader should stop admission");
        wait_until(|| s.stats().closed >= 1);
        s.shutdown().unwrap();
    }
}
#[test]
fn malformed_future_oversize_and_partial_eof_close_without_backend() {
    for (transport, durable) in fixtures() {
        let s = start(transport, durable, Config::default());
        for mode in 0..4 {
            let mut t = socket(&s);
            let mut b = request(1, PUT, b"k", b"v");
            match mode {
                0 => b[4] = 9,
                1 => b[8..12].copy_from_slice(&u32::MAX.to_le_bytes()),
                2 => b.truncate(13),
                _ => b[5] = 129,
            };
            t.write_all(&b).unwrap();
            t.shutdown(Shutdown::Write).unwrap();
            match t.read(&mut [0]) {
                Ok(0) => (),
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::BrokenPipe
                    ) => {}
                x => panic!("unexpected close {x:?}"),
            };
        }
        assert_eq!(s.stats().executed, 0);
        s.shutdown().unwrap();
    }
}
#[test]
fn connection_limit_idle_and_shutdown() {
    for (transport, durable) in fixtures() {
        let c = Config {
            connections: 2,
            idle: Duration::from_millis(100),
            ..Config::default()
        };
        let s = start(transport, durable, c);
        let a = socket(&s);
        let b = socket(&s);
        wait_until(|| s.stats().accepted == 2);
        let d = socket(&s);
        wait_until(|| s.stats().connection_rejected == 1);
        wait_until(|| s.stats().closed == 2);
        drop((a, b, d));
        let _a = socket(&s);
        let now = Instant::now();
        s.shutdown().unwrap();
        assert!(now.elapsed() < Duration::from_secs(1));
    }
}
struct Recorded {
    state: Arc<Mutex<Vec<Vec<u8>>>>,
    inner: MemoryBackend,
}
impl Backend for Recorded {
    fn execute(&mut self, r: Frame<'_>) -> Reply {
        let reply = self.inner.execute(r);
        if r.command == PUT {
            self.state.lock().unwrap().push(r.value.to_vec());
        }
        reply
    }
}
#[test]
fn uncertain_lost_reply_retry_is_new_operation() {
    for transport in transports() {
        let state = Arc::new(Mutex::new(Vec::new()));
        let s = Server::start(
            transport,
            Recorded {
                state: Arc::clone(&state),
                inner: MemoryBackend::default(),
            },
            Config::default(),
        )
        .unwrap();
        let mut first = socket(&s);
        first.write_all(&request(42, PUT, b"k", b"first")).unwrap();
        wait_until(|| state.lock().unwrap().len() == 1);
        drop(first); // deliberately never observe success
        let mut second = socket(&s);
        second
            .write_all(&request(43, PUT, b"k", b"intervening"))
            .unwrap();
        response(&mut second, 43, PUT, Status::Success, b"");
        second.write_all(&request(42, PUT, b"k", b"first")).unwrap();
        response(&mut second, 42, PUT, Status::Success, b"");
        second.write_all(&request(44, GET, b"k", b"")).unwrap();
        response(&mut second, 44, GET, Status::Success, b"first");
        assert_eq!(
            *state.lock().unwrap(),
            vec![
                b"first".to_vec(),
                b"intervening".to_vec(),
                b"first".to_vec()
            ]
        );
        s.shutdown().unwrap();
    }
}
struct Failure;
impl Backend for Failure {
    fn execute(&mut self, r: Frame<'_>) -> Reply {
        Reply::status(if r.command == GET {
            Status::Failure
        } else {
            Status::Indeterminate
        })
    }
}
#[test]
fn errors_never_become_absence_or_success() {
    for transport in transports() {
        let s = Server::start(transport, Failure, Config::default()).unwrap();
        let mut t = socket(&s);
        for cmd in [PUT, GET, DELETE] {
            t.write_all(&request(9, cmd, b"k", b"")).unwrap();
            response(
                &mut t,
                9,
                cmd,
                if cmd == GET {
                    Status::Failure
                } else {
                    Status::Indeterminate
                },
                b"",
            );
        }
        let stats = s.shutdown().unwrap();
        assert_eq!(stats.success_sent, 0);
    }
}
#[test]
fn config_and_platform_are_explicit() {
    assert!(
        Server::start(
            Transport::Blocking,
            MemoryBackend::default(),
            Config {
                connections: 129,
                ..Config::default()
            }
        )
        .is_err()
    );
    #[cfg(not(target_os = "linux"))]
    assert!(
        matches!(Server::start(Transport::Epoll,MemoryBackend::default(),Config::default()),Err(e) if e.kind()==std::io::ErrorKind::Unsupported)
    );
}
#[test]
fn generation_churn_keeps_response_identity() {
    for (transport, durable) in fixtures() {
        let s = start(transport, durable, Config::default());
        for id in 1..=128 {
            let mut t = socket(&s);
            t.write_all(&request(id, GET, b"missing", b"")).unwrap();
            t.shutdown(Shutdown::Write).unwrap();
            response(&mut t, id, GET, Status::NotFound, b"");
            assert_eq!(t.read(&mut [0]).unwrap(), 0);
        }
        let stats = s.shutdown().unwrap();
        assert_eq!(stats.responses_sent, 128);
        assert_eq!(stats.accepted, stats.closed);
    }
}
struct Held {
    entered: Arc<std::sync::atomic::AtomicBool>,
    release: Arc<std::sync::atomic::AtomicBool>,
}
impl Backend for Held {
    fn execute(&mut self, _: Frame<'_>) -> Reply {
        use std::sync::atomic::Ordering;
        self.entered.store(true, Ordering::Release);
        while !self.release.load(Ordering::Acquire) {
            thread::sleep(Duration::from_millis(1));
        }
        Reply::status(Status::Success)
    }
}
#[test]
fn shutdown_deadline_preserves_inflight_backend_until_resolved() {
    use std::sync::atomic::{AtomicBool, Ordering};
    for transport in transports() {
        let entered = Arc::new(AtomicBool::new(false));
        let release = Arc::new(AtomicBool::new(false));
        let mut s = Server::start(
            transport,
            Held {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            },
            Config::default(),
        )
        .unwrap();
        let mut t = socket(&s);
        t.write_all(&request(1, PUT, b"a", b"b")).unwrap();
        wait_until(|| entered.load(Ordering::Acquire));
        t.set_read_timeout(Some(Duration::from_millis(10))).unwrap();
        let premature = t.read(&mut [0]);
        // Release before assertion failure could unwind into the joining Drop.
        if !matches!(&premature,Err(e) if matches!(e.kind(),std::io::ErrorKind::WouldBlock|std::io::ErrorKind::TimedOut))
        {
            release.store(true, Ordering::Release);
            panic!("response before backend boundary: {premature:?}");
        }
        assert_eq!(s.stats().responses_sent, 0);
        let now = Instant::now();
        let outcome = s.shutdown_timeout(Duration::from_millis(10));
        release.store(true, Ordering::Release);
        assert_eq!(outcome.unwrap_err().kind(), std::io::ErrorKind::TimedOut);
        assert!(now.elapsed() < Duration::from_secs(1));
        t.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        response(&mut t, 1, PUT, Status::Success, b"");
        let stats = s.shutdown_timeout(Duration::from_secs(1)).unwrap();
        assert_eq!(stats.mutation_success_sent, 1);
    }
}
