//! Adapter returns only owned completion bytes; kernel state stays in this thread.
use std::{
    io,
    net::{TcpListener, TcpStream},
    time::Duration,
};
use stratum_uring::{MultiKind, MultiOperation, MultishotRing, Operation, Ring};
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Kind {
    Accept,
    Recv,
    Send,
    Wake,
}
pub(super) struct Event {
    pub token: u64,
    pub kind: Kind,
    pub result: i32,
    pub more: bool,
    pub bytes: Box<[u8]>,
    pub accepted: Option<TcpStream>,
    pub buffer: Option<u16>,
}
enum Inner {
    Single(Ring),
    Multi(MultishotRing),
}
pub(super) struct Transport {
    inner: Inner,
    queued: usize,
    pub enters: u64,
}
impl Transport {
    pub fn new(multishot: bool) -> io::Result<Self> {
        Ok(Self {
            inner: if multishot {
                Inner::Multi(MultishotRing::new(128, 2, 65536)?)
            } else {
                Inner::Single(Ring::new(128)?)
            },
            queued: 0,
            enters: 0,
        })
    }
    pub fn multishot(&self) -> bool {
        matches!(self.inner, Inner::Multi(_))
    }
    fn single(&mut self, op: Operation) -> io::Result<u64> {
        let Inner::Single(r) = &mut self.inner else {
            unreachable!()
        };
        let token = r.queue(op).map_err(|(e, _)| e)?;
        self.queued += 1;
        Ok(token.value())
    }
    fn multi(&mut self, op: MultiOperation) -> io::Result<u64> {
        let Inner::Multi(r) = &mut self.inner else {
            unreachable!()
        };
        let token = r.queue(op).map_err(|(e, _)| e)?;
        self.queued += 1;
        Ok(token.value())
    }
    pub fn accept(&mut self, socket: TcpListener) -> io::Result<u64> {
        if self.multishot() {
            self.multi(MultiOperation::Accept(socket))
        } else {
            self.single(Operation::Accept(socket))
        }
    }
    pub fn receive(&mut self, socket: TcpStream, bytes: usize) -> io::Result<u64> {
        if self.multishot() {
            self.multi(MultiOperation::Recv(socket))
        } else {
            self.single(Operation::Recv {
                socket,
                buffer: vec![0; bytes].into(),
            })
        }
    }
    pub fn send(&mut self, socket: TcpStream, buffer: Box<[u8]>) -> io::Result<u64> {
        if self.multishot() {
            self.multi(MultiOperation::Send { socket, buffer })
        } else {
            self.single(Operation::Send { socket, buffer })
        }
    }
    pub fn wake(&mut self, socket: TcpStream) -> io::Result<u64> {
        if self.multishot() {
            self.multi(MultiOperation::WakeRecv {
                socket,
                buffer: vec![0; 64].into(),
            })
        } else {
            self.single(Operation::Recv {
                socket,
                buffer: vec![0; 64].into(),
            })
        }
    }
    pub fn buffer_bytes(&self) -> usize {
        match &self.inner {
            Inner::Single(r) => r.buffer_bytes(),
            Inner::Multi(r) => r.buffer_bytes(),
        }
    }
    pub fn available(&self) -> usize {
        match &self.inner {
            Inner::Single(_) => usize::MAX,
            Inner::Multi(r) => r.available_buffers(),
        }
    }
    pub fn submit(&mut self, wait: bool) -> io::Result<usize> {
        // Wrapper attempts, including empty turns. Not an inferred syscall total.
        self.enters += 1;
        let result = match &mut self.inner {
            Inner::Single(r) => r.submit(wait),
            Inner::Multi(r) => r.submit(wait),
        };
        if let Ok(n) = result {
            self.queued = self.queued.saturating_sub(n);
        }
        result
    }
    pub fn completion(&mut self, wake_token: Option<u64>) -> io::Result<Option<Event>> {
        match &mut self.inner {
            Inner::Single(r) => {
                let Some(c) = r.completion()? else {
                    return Ok(None);
                };
                let token = c.token.value();
                let mut bytes = Box::default();
                let kind = match c.operation {
                    Operation::Accept(_) => Kind::Accept,
                    Operation::Recv { buffer, .. } => {
                        if c.result > buffer.len() as i32 {
                            return Err(io::Error::other("receive CQE exceeds owned allocation"));
                        }
                        if c.result > 0 {
                            bytes = buffer[..c.result as usize].into();
                        }
                        if Some(token) == wake_token {
                            Kind::Wake
                        } else {
                            Kind::Recv
                        }
                    }
                    Operation::Send { buffer, .. } => {
                        if c.result > buffer.len() as i32 {
                            return Err(io::Error::other("send CQE exceeds owned allocation"));
                        }
                        Kind::Send
                    }
                    Operation::Nop | Operation::Cancel(_) => {
                        return Err(io::Error::other("unexpected normal-turn completion"));
                    }
                };
                Ok(Some(Event {
                    token,
                    kind,
                    result: c.result,
                    more: false,
                    bytes,
                    accepted: c.accepted,
                    buffer: None,
                }))
            }
            Inner::Multi(r) => {
                let Some(c) = r.completion()? else {
                    return Ok(None);
                };
                let kind = match c.kind {
                    MultiKind::Accept => Kind::Accept,
                    MultiKind::Recv => Kind::Recv,
                    MultiKind::Send => Kind::Send,
                    MultiKind::WakeRecv => Kind::Wake,
                    MultiKind::Nop | MultiKind::Cancel => {
                        return Err(io::Error::other("unexpected normal-turn completion"));
                    }
                };
                Ok(Some(Event {
                    token: c.token.value(),
                    kind,
                    result: c.result,
                    more: c.more,
                    bytes: c.data,
                    accepted: c.accepted,
                    buffer: c.buffer_id,
                }))
            }
        }
    }
    pub fn recycle(&mut self, id: u16) -> io::Result<()> {
        let Inner::Multi(r) = &mut self.inner else {
            return Err(io::Error::other("unexpected pool ID"));
        };
        r.recycle(id)
    }
    pub fn shutdown(&mut self) -> io::Result<()> {
        match &mut self.inner {
            Inner::Single(r) => r.shutdown(Duration::from_secs(3)),
            Inner::Multi(r) => r.shutdown(Duration::from_secs(3)),
        }
    }
}
