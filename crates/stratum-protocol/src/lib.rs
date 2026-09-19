//! Versioned bounded TCP frames. Wire identities never become storage sequences.
use std::fmt;
pub const HEADER: usize = 28;
pub const MAX_KEY: usize = 4096;
pub const MAX_VALUE: usize = 1_048_576;
pub const MAX_FRAME: usize = 1_056_768;
pub const PUT: u8 = 1;
pub const GET: u8 = 2;
pub const DELETE: u8 = 3;
/// Response outcomes; request IDs provide correlation, never deduplication.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum Status {
    Success = 0,
    NotFound = 1,
    Rejected = 2,
    Indeterminate = 3,
    Failure = 4,
    UnknownCommand = 5,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Header,
    Version,
    Length,
    Key,
    Value,
    Shape,
    Capacity,
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid TCP frame: {self:?}")
    }
}
impl std::error::Error for Error {}
/// Borrowed immutable frame, valid only while its accumulator stays unchanged.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Frame<'a> {
    pub id: u64,
    pub command: u8,
    pub status: Status,
    pub key: &'a [u8],
    pub value: &'a [u8],
}
fn u32_at(b: &[u8], n: usize) -> usize {
    u32::from_le_bytes(b[n..n + 4].try_into().expect("checked header")) as usize
}
fn validate(f: Frame<'_>) -> Result<usize, Error> {
    if f.key.len() > MAX_KEY {
        return Err(Error::Key);
    }
    if f.value.len() > MAX_VALUE {
        return Err(Error::Value);
    }
    let n = HEADER
        .checked_add(f.key.len())
        .and_then(|n| n.checked_add(f.value.len()))
        .ok_or(Error::Length)?;
    if n > MAX_FRAME {
        return Err(Error::Length);
    }
    if f.command & 128 == 0 {
        if f.status != Status::Success || (matches!(f.command, GET | DELETE) && !f.value.is_empty())
        {
            return Err(Error::Shape);
        }
    } else if !f.key.is_empty()
        || (f.status != Status::Success && !f.value.is_empty())
        || (f.command != (GET | 128) && !f.value.is_empty())
    {
        return Err(Error::Shape);
    }
    Ok(n)
}
/// Decode zero or one frame. `None` retains the entire incomplete suffix.
/// # Errors
/// Rejects invalid versions, fields and lengths before payload allocation.
pub fn decode(b: &[u8]) -> Result<Option<(Frame<'_>, usize)>, Error> {
    if b.len() < HEADER {
        return Ok(None);
    }
    if &b[..4] != b"STCP" || b[7] != 0 {
        return Err(Error::Header);
    }
    if b[4] != 1 {
        return Err(Error::Version);
    }
    let n = u32_at(b, 8);
    let k = u32_at(b, 20);
    let v = u32_at(b, 24);
    if !(HEADER..=MAX_FRAME).contains(&n)
        || HEADER.checked_add(k).and_then(|n| n.checked_add(v)) != Some(n)
    {
        return Err(Error::Length);
    }
    if k > MAX_KEY {
        return Err(Error::Key);
    }
    if v > MAX_VALUE {
        return Err(Error::Value);
    }
    let status = match b[6] {
        0 => Status::Success,
        1 => Status::NotFound,
        2 => Status::Rejected,
        3 => Status::Indeterminate,
        4 => Status::Failure,
        5 => Status::UnknownCommand,
        _ => return Err(Error::Shape),
    };
    // Validate header shape without manufacturing payload slices.
    if b[5] & 128 == 0 {
        if status != Status::Success || (matches!(b[5], GET | DELETE) && v != 0) {
            return Err(Error::Shape);
        }
    } else if k != 0 || (status != Status::Success && v != 0) || (b[5] != (GET | 128) && v != 0) {
        return Err(Error::Shape);
    }
    if b.len() < n {
        return Ok(None);
    }
    Ok(Some((
        Frame {
            id: u64::from_le_bytes(b[12..20].try_into().expect("checked header")),
            command: b[5],
            status,
            key: &b[HEADER..HEADER + k],
            value: &b[HEADER + k..n],
        },
        n,
    )))
}
/// Encode a validated frame into one owned reply/request allocation.
pub fn encode(f: Frame<'_>) -> Result<Vec<u8>, Error> {
    let n = validate(f)?;
    let mut b = Vec::with_capacity(n);
    b.extend_from_slice(b"STCP");
    b.extend_from_slice(&[1, f.command, f.status as u8, 0]);
    b.extend_from_slice(&(n as u32).to_le_bytes());
    b.extend_from_slice(&f.id.to_le_bytes());
    b.extend_from_slice(&(f.key.len() as u32).to_le_bytes());
    b.extend_from_slice(&(f.value.len() as u32).to_le_bytes());
    b.extend_from_slice(f.key);
    b.extend_from_slice(f.value);
    Ok(b)
}
/// Bounded retained bytes; callers consume only after ending borrowed frame use.
#[derive(Debug)]
pub struct Accumulator {
    bytes: Vec<u8>,
    limit: usize,
}
impl Accumulator {
    pub fn new(limit: usize) -> Result<Self, Error> {
        if limit < HEADER {
            return Err(Error::Capacity);
        }
        Ok(Self {
            bytes: Vec::new(),
            limit,
        })
    }
    pub fn remaining(&self) -> usize {
        self.limit - self.bytes.len()
    }
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub fn push(&mut self, b: &[u8]) -> Result<(), Error> {
        if b.len() > self.remaining() {
            return Err(Error::Capacity);
        }
        self.bytes.extend_from_slice(b);
        Ok(())
    }
    pub fn consume(&mut self, n: usize) {
        self.bytes.drain(..n);
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn every_split_and_coalescing() {
        for command in [PUT, GET, DELETE, 99] {
            let bytes = encode(Frame {
                id: 71,
                command,
                status: Status::Success,
                key: b"a\0",
                value: if command == PUT { b"value" } else { b"" },
            })
            .unwrap();
            for split in 0..=bytes.len() {
                let mut a = Accumulator::new(1024).unwrap();
                a.push(&bytes[..split]).unwrap();
                assert_eq!(decode(a.bytes()).unwrap().is_some(), split == bytes.len());
                a.push(&bytes[split..]).unwrap();
                a.push(&bytes).unwrap();
                a.push(&bytes[..7]).unwrap();
                for _ in 0..2 {
                    let (f, n) = decode(a.bytes()).unwrap().unwrap();
                    assert_eq!(f.id, 71);
                    assert_eq!(f.command, command);
                    a.consume(n);
                }
                assert_eq!(a.bytes(), &bytes[..7]);
                assert!(decode(a.bytes()).unwrap().is_none());
            }
        }
    }
    #[test]
    fn bounds_and_shape_before_payload() {
        let k = vec![0; MAX_KEY];
        let v = vec![1; MAX_VALUE];
        let mut b = encode(Frame {
            id: u64::MAX,
            command: PUT,
            status: Status::Success,
            key: &k,
            value: &v,
        })
        .unwrap();
        assert_eq!(decode(&b).unwrap().unwrap().0.value, v);
        b[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(decode(&b[..HEADER]), Err(Error::Length));
        let mut b = encode(Frame {
            id: 0,
            command: GET,
            status: Status::Success,
            key: b"",
            value: b"",
        })
        .unwrap();
        b[4] = 2;
        assert_eq!(decode(&b), Err(Error::Version));
        b[4] = 1;
        b[6] = 1;
        assert_eq!(decode(&b), Err(Error::Shape));
        assert_eq!(
            encode(Frame {
                id: 0,
                command: PUT,
                status: Status::Success,
                key: &vec![0; MAX_KEY + 1],
                value: b""
            }),
            Err(Error::Key)
        );
    }
    #[test]
    fn every_response_status_split_and_field_limits() {
        for status in [
            Status::Success,
            Status::NotFound,
            Status::Rejected,
            Status::Indeterminate,
            Status::Failure,
            Status::UnknownCommand,
        ] {
            for command in [PUT, GET, DELETE] {
                let value = if command == GET && status == Status::Success {
                    &b"binary\0"[..]
                } else {
                    &b""[..]
                };
                let expected = Frame {
                    id: 83,
                    command: command | 128,
                    status,
                    key: b"",
                    value,
                };
                let bytes = encode(expected).unwrap();
                for split in 0..=bytes.len() {
                    let mut a = Accumulator::new(MAX_FRAME).unwrap();
                    a.push(&bytes[..split]).unwrap();
                    assert_eq!(decode(a.bytes()).unwrap().is_some(), split == bytes.len());
                    a.push(&bytes[split..]).unwrap();
                    assert_eq!(decode(a.bytes()).unwrap().unwrap(), (expected, bytes.len()));
                }
            }
        }
        for (key, value, error) in [
            (MAX_KEY + 1, 0, Error::Key),
            (0, MAX_VALUE + 1, Error::Value),
        ] {
            let mut b = encode(Frame {
                id: 1,
                command: PUT,
                status: Status::Success,
                key: b"",
                value: b"",
            })
            .unwrap();
            b[8..12].copy_from_slice(&((HEADER + key + value) as u32).to_le_bytes());
            b[20..24].copy_from_slice(&(key as u32).to_le_bytes());
            b[24..28].copy_from_slice(&(value as u32).to_le_bytes());
            assert_eq!(decode(&b), Err(error));
        }
        let mut a = Accumulator::new(HEADER).unwrap();
        a.push(&[0; HEADER]).unwrap();
        assert_eq!(a.push(&[0]), Err(Error::Capacity));
        assert_eq!(a.bytes().len(), HEADER);
    }
}
