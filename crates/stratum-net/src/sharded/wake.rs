//! Safe explicit ring-readable wake channel, independent of client receive pools.
use std::{
    io::{self, Write},
    net::{Shutdown, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
pub(super) struct Signal {
    socket: Mutex<TcpStream>,
    pub pending: AtomicBool,
    pub failed: AtomicBool,
    pub writes: AtomicU64,
}
impl Signal {
    pub fn pair() -> io::Result<(Arc<Self>, TcpStream)> {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
        let writer = TcpStream::connect(listener.local_addr()?)?;
        let (reader, _) = listener.accept()?;
        writer.set_nodelay(true)?;
        writer.set_nonblocking(true)?;
        reader.set_nodelay(true)?;
        Ok((
            Arc::new(Self {
                socket: Mutex::new(writer),
                pending: AtomicBool::new(false),
                failed: AtomicBool::new(false),
                writes: AtomicU64::new(0),
            }),
            reader,
        ))
    }
    pub fn notify(&self) {
        if self.pending.swap(true, Ordering::AcqRel) {
            return;
        }
        let mut socket = self
            .socket
            .lock()
            .expect("fatal poisoned private wake writer");
        loop {
            self.writes.fetch_add(1, Ordering::Relaxed);
            match socket.write(&[1]) {
                Ok(1) => return,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return,
                _ => {
                    self.failed.store(true, Ordering::Release);
                    let _ = socket.shutdown(Shutdown::Both);
                    return;
                }
            }
        }
    }
    /// Clear before queue drain. Producers after clear publish another byte.
    pub fn observed(&self) {
        self.pending.store(false, Ordering::Release);
    }
    pub fn close(&self) {
        let _ = self
            .socket
            .lock()
            .expect("fatal poisoned wake writer")
            .shutdown(Shutdown::Both);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{io::Read, sync::atomic::AtomicUsize, thread, time::Duration};
    #[test]
    fn coalesced_concurrent_enqueue_clear_and_drain_has_no_lost_wakeup() {
        let (signal, mut reader) = Signal::pair().unwrap();
        reader
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let work = Arc::new(AtomicUsize::new(0));
        let producers: Vec<_> = (0..2)
            .map(|_| {
                let signal = Arc::clone(&signal);
                let work = Arc::clone(&work);
                thread::spawn(move || {
                    for _ in 0..1000 {
                        work.fetch_add(1, Ordering::Release);
                        signal.notify();
                        thread::yield_now();
                    }
                })
            })
            .collect();
        let mut consumed = 0;
        while consumed < 2000 {
            let mut bytes = [0; 64];
            assert!(reader.read(&mut bytes).unwrap() > 0);
            signal.observed();
            consumed += work.swap(0, Ordering::AcqRel);
        }
        for producer in producers {
            producer.join().unwrap();
        }
        assert_eq!(consumed, 2000);
        assert!(!signal.failed.load(Ordering::Acquire));
        assert!(signal.writes.load(Ordering::Relaxed) <= 2000);
    }
    #[test]
    fn shutdown_signal_endpoint_yields_eof_even_without_failed_flag() {
        let (signal, mut reader) = Signal::pair().unwrap();
        signal.close();
        assert!(!signal.failed.load(Ordering::Acquire));
        assert_eq!(reader.read(&mut [0]).unwrap(), 0);
    }
}
