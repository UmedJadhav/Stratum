//! Safe deferred transport state: reserve output before routing, retain closing
//! generations through backend completion and terminal kernel operations.
use crate::routing::{Connection, Operation, Rejected, Rejection, Reply, Router, Token};
use std::time::Duration;

#[derive(Debug)]
enum Phase {
    Idle,
    Await(u64),
    Ready(Reply),
    Output { bytes: Box<[u8]>, offset: usize },
}
#[derive(Debug)]
struct Session {
    connection: Connection,
    closed: bool,
    phase: Phase,
    reserved: bool,
    receiving: bool,
    sending: Option<usize>,
}
/// One ingress owner's bounded connection/response ledger. No socket, ring token,
/// provided-buffer ID or borrowed request escapes into this structure.
pub struct Deferred {
    router: Router,
    ingress: usize,
    slots: Vec<Option<Session>>,
    maximum_response: usize,
    reserved_bytes: usize,
    peak_reserved_bytes: usize,
    retired: u64,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Invalid,
    Busy,
    Closed,
    Oversize,
    UnexpectedCompletion,
    Routing(Rejection),
}
#[derive(Clone, Copy, Debug)]
pub struct Usage {
    pub connections_including_closing: usize,
    pub closing: usize,
    pub reserved_bytes: usize,
    pub peak_reserved_bytes: usize,
    pub kernel_operations: usize,
    pub retired: u64,
}
impl Deferred {
    /// The slot count must equal the Router's per-ingress connection count.
    /// At most slots*maximum_response bytes of logical response reservation exist.
    /// Encoding temporarily retains both the raw value and encoded response, so
    /// budget a second maximum_response per reservation plus ring-owned staging.
    pub fn new(
        router: Router,
        ingress: usize,
        slots: usize,
        maximum_response: usize,
    ) -> Result<Self, Error> {
        if ingress >= router.config().ingresses
            || slots != router.config().connections
            || slots == 0
            || slots > 4096
            || !(stratum_format::MAX_VALUE_BYTES..=stratum_format::MAX_RECORD_BYTES)
                .contains(&maximum_response)
            || slots.checked_mul(maximum_response).is_none()
        {
            return Err(Error::Invalid);
        }
        Ok(Self {
            router,
            ingress,
            slots: (0..slots).map(|_| None).collect(),
            maximum_response,
            reserved_bytes: 0,
            peak_reserved_bytes: 0,
            retired: 0,
        })
    }
    pub fn contains(&self, c: Connection) -> bool {
        self.session(c).is_ok()
    }
    pub fn awaiting(&self) -> usize {
        self.slots
            .iter()
            .filter_map(Option::as_ref)
            .filter(|s| matches!(s.phase, Phase::Await(_)))
            .count()
    }
    pub fn local_reply(
        &mut self,
        c: Connection,
        id: u64,
        outcome: crate::routing::Outcome,
    ) -> Result<(), Error> {
        if matches!(&outcome,crate::routing::Outcome::Value(Some(value)) | crate::routing::Outcome::Application {value,..} if value.len()>stratum_format::MAX_VALUE_BYTES)
        {
            return Err(Error::Oversize);
        }
        if !self.is_idle(c)? {
            return Err(Error::Busy);
        }
        self.reserved_bytes += self.maximum_response;
        self.peak_reserved_bytes = self.peak_reserved_bytes.max(self.reserved_bytes);
        let s = self.session_mut(c)?;
        s.reserved = true;
        s.phase = Phase::Ready(Reply {
            token: Token {
                connection: c,
                request_id: id,
            },
            shard: usize::MAX,
            outcome,
            queue_wait: Duration::ZERO,
            service: Duration::ZERO,
        });
        Ok(())
    }
    pub fn connect(&mut self) -> Result<Connection, Error> {
        let c = self.router.connect(self.ingress).map_err(Error::Routing)?;
        let Some(slot) = self.slots.get_mut(c.slot) else {
            self.router.disconnect(c).map_err(Error::Routing)?;
            return Err(Error::Invalid);
        };
        if slot.is_some() {
            return Err(Error::UnexpectedCompletion);
        }
        *slot = Some(Session {
            connection: c,
            closed: false,
            phase: Phase::Idle,
            reserved: false,
            receiving: false,
            sending: None,
        });
        Ok(c)
    }
    fn session(&self, c: Connection) -> Result<&Session, Error> {
        self.slots
            .get(c.slot)
            .and_then(Option::as_ref)
            .filter(|s| s.connection == c)
            .ok_or(Error::Closed)
    }
    fn session_mut(&mut self, c: Connection) -> Result<&mut Session, Error> {
        self.slots
            .get_mut(c.slot)
            .and_then(Option::as_mut)
            .filter(|s| s.connection == c)
            .ok_or(Error::Closed)
    }
    /// Reserve a full bounded response BEFORE router admission; rejection returns
    /// original command and rolls back transport reservation. No parser bytes may
    /// be consumed until this returns Ok.
    pub fn submit(&mut self, c: Connection, id: u64, operation: Operation) -> Result<(), Rejected> {
        let reason = match self.session(c) {
            Err(_) => Some(Rejection::Closed),
            Ok(s) if s.closed => Some(Rejection::Closed),
            Ok(s) if !matches!(s.phase, Phase::Idle) => Some(Rejection::Busy),
            Ok(_) => None,
        };
        if let Some(reason) = reason {
            return Err(Rejected { reason, operation });
        }
        self.reserved_bytes += self.maximum_response;
        self.peak_reserved_bytes = self.peak_reserved_bytes.max(self.reserved_bytes);
        match self.router.submit(
            Token {
                connection: c,
                request_id: id,
            },
            operation,
        ) {
            Ok(()) => {
                let s = self.session_mut(c).expect("validated session");
                s.reserved = true;
                s.phase = Phase::Await(id);
                Ok(())
            }
            Err(error) => {
                self.reserved_bytes -= self.maximum_response;
                Err(error)
            }
        }
    }
    /// Drain already-credited replies into existing transport reservations.
    /// Router credit release never creates an unreserved send backlog.
    pub fn collect(&mut self) -> Result<usize, Error> {
        let mut count = 0;
        while let Some(reply) = self
            .router
            .receive(self.ingress, Duration::ZERO)
            .map_err(Error::Routing)?
        {
            let c = reply.token.connection;
            let s = self.session_mut(c)?;
            if !s.reserved || !matches!(s.phase,Phase::Await(id) if id==reply.token.request_id) {
                return Err(Error::UnexpectedCompletion);
            }
            if s.closed {
                s.phase = Phase::Idle;
                self.release(c)?;
                self.retired += 1;
                self.retire(c)?;
            } else {
                s.phase = Phase::Ready(reply);
            }
            count += 1;
        }
        Ok(count)
    }
    pub fn ready(&self, c: Connection) -> Result<Option<&Reply>, Error> {
        Ok(match &self.session(c)?.phase {
            Phase::Ready(reply) => Some(reply),
            _ => None,
        })
    }
    /// Transfer encoded owned bytes into the existing reservation. A short or
    /// delayed send never releases the reservation early. No empty wire response.
    pub fn set_output(&mut self, c: Connection, bytes: Box<[u8]>) -> Result<(), Error> {
        if bytes.is_empty() || bytes.len() > self.maximum_response {
            return Err(Error::Oversize);
        }
        let s = self.session_mut(c)?;
        if s.closed {
            return Err(Error::Closed);
        }
        if !matches!(s.phase, Phase::Ready(_)) {
            return Err(Error::Busy);
        }
        s.phase = Phase::Output { bytes, offset: 0 };
        Ok(())
    }
    pub fn output(&self, c: Connection) -> Result<Option<&[u8]>, Error> {
        let s = self.session(c)?;
        if s.closed || s.sending.is_some() {
            return Ok(None);
        }
        Ok(match &s.phase {
            Phase::Output { bytes, offset } => Some(&bytes[*offset..]),
            _ => None,
        })
    }
    /// Call only after successful ring queueing. Ring owns its independent copy.
    pub fn send_started(&mut self, c: Connection, bytes: usize) -> Result<(), Error> {
        let s = self.session_mut(c)?;
        if s.closed || s.sending.is_some() {
            return Err(Error::Busy);
        }
        let Phase::Output {
            bytes: output,
            offset,
        } = &s.phase
        else {
            return Err(Error::Busy);
        };
        if bytes == 0 || bytes > output.len() - offset {
            return Err(Error::Invalid);
        }
        s.sending = Some(bytes);
        Ok(())
    }
    /// Terminal send CQE; None means failure/cancellation, not successful delivery.
    /// A short success advances only actual bytes. On failure the caller closes.
    pub fn send_completed(&mut self, c: Connection, actual: Option<usize>) -> Result<(), Error> {
        let s = self.session_mut(c)?;
        let submitted = s.sending.ok_or(Error::UnexpectedCompletion)?;
        if actual.is_some_and(|n| n == 0 || n > submitted) {
            return Err(Error::UnexpectedCompletion);
        }
        s.sending = None;
        let mut finished = false;
        if !s.closed {
            if let Some(actual) = actual {
                let Phase::Output { bytes, offset } = &mut s.phase else {
                    return Err(Error::UnexpectedCompletion);
                };
                *offset += actual;
                finished = *offset == bytes.len();
            }
        } else {
            finished = true;
        }
        if finished {
            self.session_mut(c)?.phase = Phase::Idle;
            self.release(c)?;
        }
        self.retire(c)
    }
    pub fn receive_started(&mut self, c: Connection) -> Result<(), Error> {
        let s = self.session_mut(c)?;
        if s.closed || s.receiving {
            return Err(Error::Busy);
        }
        s.receiving = true;
        Ok(())
    }
    /// Only terminal receive completion clears ownership. Multishot MORE does
    /// not call this method, regardless of whether that completion contains data.
    pub fn receive_terminal(&mut self, c: Connection) -> Result<(), Error> {
        let s = self.session_mut(c)?;
        if !s.receiving {
            return Err(Error::UnexpectedCompletion);
        }
        s.receiving = false;
        self.retire(c)
    }
    /// Close delivery, retaining slots for admitted backend work and kernel owners.
    pub fn close(&mut self, c: Connection) -> Result<(), Error> {
        let s = self.session_mut(c)?;
        s.closed = true;
        if !matches!(s.phase, Phase::Await(_)) && s.sending.is_none() {
            s.phase = Phase::Idle;
            self.release(c)?;
        }
        self.retire(c)
    }
    fn release(&mut self, c: Connection) -> Result<(), Error> {
        let s = self.session_mut(c)?;
        if s.reserved {
            s.reserved = false;
            self.reserved_bytes -= self.maximum_response;
        }
        Ok(())
    }
    fn retire(&mut self, c: Connection) -> Result<(), Error> {
        let s = self.session(c)?;
        if s.closed && !s.receiving && s.sending.is_none() && !matches!(s.phase, Phase::Await(_)) {
            self.router.disconnect(c).map_err(Error::Routing)?;
            self.slots[c.slot] = None;
        }
        Ok(())
    }
    pub fn is_idle(&self, c: Connection) -> Result<bool, Error> {
        let s = self.session(c)?;
        Ok(!s.closed && matches!(s.phase, Phase::Idle))
    }
    pub fn usage(&self) -> Usage {
        let sessions: Vec<_> = self.slots.iter().filter_map(Option::as_ref).collect();
        Usage {
            connections_including_closing: sessions.len(),
            closing: sessions.iter().filter(|s| s.closed).count(),
            reserved_bytes: self.reserved_bytes,
            peak_reserved_bytes: self.peak_reserved_bytes,
            kernel_operations: sessions
                .iter()
                .map(|s| usize::from(s.receiving) + usize::from(s.sending.is_some()))
                .sum(),
            retired: self.retired,
        }
    }
}
