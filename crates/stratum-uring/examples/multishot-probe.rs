//! Explicit native feature gate. Any error is a failed/unqualified probe, never skip-pass.
#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
fn main() -> std::io::Result<()> {
    use std::{
        io::{self, Write},
        net::{TcpListener, TcpStream},
        time::{Duration, Instant},
    };
    use stratum_uring::{MultiCompletion, MultiOperation, MultishotRing, Ring};
    fn stage<T>(name: &str, result: io::Result<T>) -> io::Result<T> {
        match result {
            Ok(value) => {
                println!("stage={name} outcome=ok");
                Ok(value)
            }
            Err(e) => {
                eprintln!(
                    "stage={name} outcome=error errno={:?} error={e}",
                    e.raw_os_error()
                );
                Err(e)
            }
        }
    }
    fn next(ring: &mut MultishotRing) -> io::Result<MultiCompletion> {
        let start = Instant::now();
        loop {
            ring.submit(false)?;
            if let Some(c) = ring.completion()? {
                return Ok(c);
            }
            if start.elapsed() > Duration::from_secs(3) {
                return Err(io::Error::new(io::ErrorKind::TimedOut, "CQE deadline"));
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    fn inventory() -> io::Result<usize> {
        Ok(std::fs::read_dir("/proc/self/fd")?.count())
    }
    let before = inventory()?;
    let outcome = (|| {
        let mut setup = stage("setup", Ring::new(8))?;
        stage("setup-cleanup", setup.shutdown(Duration::from_secs(3)))?;
        drop(setup);
        let mut ring = stage(
            "provided-ring-construction-and-registration",
            MultishotRing::new_with_progress(8, 2, 8, |name| println!("attempt={name}")),
        )?;
        let operation = (|| {
            let listener = TcpListener::bind("127.0.0.1:0")?;
            let mut peer = TcpStream::connect(listener.local_addr()?)?;
            let (socket, _) = listener.accept()?;
            let token = ring
                .queue(MultiOperation::Recv(socket.try_clone()?))
                .map_err(|(e, _)| e)?;
            let mut ids = Vec::new();
            for pattern in [0x35, 0xa7] {
                peer.write_all(&[pattern; 8])?;
                let c = stage("actual-multishot-data", next(&mut ring))?;
                println!(
                    "token={} result={} more={} buffer={:?}",
                    c.token.value(),
                    c.result,
                    c.more,
                    c.buffer_id
                );
                if c.token != token || !c.more || c.data.as_ref() != [pattern; 8] {
                    return Err(io::Error::other("data/MORE mismatch"));
                }
                ids.push(
                    c.buffer_id
                        .ok_or_else(|| io::Error::other("missing selected buffer"))?,
                );
            }
            peer.write_all(&[0x69; 8])?;
            let terminal = stage("exhaustion-terminal", next(&mut ring))?;
            if terminal.token != token || terminal.more || terminal.result != -105 {
                return Err(io::Error::other("expected terminal ENOBUFS"));
            }
            for id in ids {
                ring.recycle(id)?;
            }
            let rearmed = ring
                .queue(MultiOperation::Recv(socket))
                .map_err(|(e, _)| e)?;
            let c = stage("rearm-data", next(&mut ring))?;
            if c.token != rearmed || c.data.as_ref() != [0x69; 8] || !c.more {
                return Err(io::Error::other("rearm mismatch"));
            }
            ring.recycle(
                c.buffer_id
                    .ok_or_else(|| io::Error::other("missing buffer"))?,
            )?;
            let cancel = ring
                .queue(MultiOperation::Cancel(rearmed))
                .map_err(|(e, _)| e)?;
            let mut target_terminal = false;
            let mut cancel_terminal = false;
            while !(target_terminal && cancel_terminal) {
                let c = stage("cancel-cqe", next(&mut ring))?;
                println!(
                    "token={} result={} more={}",
                    c.token.value(),
                    c.result,
                    c.more
                );
                target_terminal |= c.token == rearmed && !c.more;
                cancel_terminal |= c.token == cancel && !c.more;
                if let Some(id) = c.buffer_id {
                    ring.recycle(id)?;
                }
            }
            Ok(())
        })();
        let cleanup = stage(
            "terminal-drain-and-unregister",
            ring.shutdown(Duration::from_secs(3)),
        );
        operation.and(cleanup)
    })();
    let after = inventory()?;
    println!(
        "fds_before={before} fds_after={after} quarantines={}",
        Ring::quarantined_rings()
    );
    if before != after || Ring::quarantined_rings() != 0 {
        return Err(io::Error::other("unbalanced resource inventory"));
    }
    outcome
}
#[cfg(not(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
)))]
fn main() -> std::io::Result<()> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "requires native Linux x86_64/aarch64",
    ))
}
