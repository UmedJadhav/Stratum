use std::io::{self, Read, Write};

use crate::journal::{checksum, decode_record_payload, encode_record_payload};
use crate::{AckPolicy, ClientId, Operation, Record, RequestId, Sequence};

const MAGIC: [u8; 8] = *b"STRNET20";
const VERSION: u16 = 1;
const HEADER_LEN: usize = 32;
pub(crate) const MAX_PAYLOAD: usize = 1_048_576;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Message {
    Hello {
        cluster_id: u64,
        last_sequence: Option<Sequence>,
        prefix_digest: u64,
    },
    Append(Record),
    Persisted(Sequence),
    Mutate {
        request: RequestId,
        operation: Operation,
    },
    MutationResult(MutationResult),
    Read {
        key: Vec<u8>,
    },
    ReadResult {
        applied: Option<Sequence>,
        value: Option<Vec<u8>>,
    },
    Status,
    StatusResult {
        leader: Option<Sequence>,
        follower: Option<Sequence>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum MutationResult {
    Acknowledged {
        request: RequestId,
        sequence: Sequence,
        policy: AckPolicy,
    },
    Uncertain {
        request: RequestId,
        sequence: Option<Sequence>,
    },
    Rejected {
        request: RequestId,
        code: u16,
    },
}

pub(crate) fn write_message(stream: &mut impl Write, message: &Message) -> io::Result<()> {
    let (kind, payload) = encode(message)?;
    if payload.len() > MAX_PAYLOAD {
        return Err(invalid("frame payload exceeds limit"));
    }
    let mut header = Vec::with_capacity(HEADER_LEN);
    header.extend_from_slice(&MAGIC);
    header.extend_from_slice(&VERSION.to_le_bytes());
    header.push(kind);
    header.push(0);
    header.extend_from_slice(
        &u32::try_from(payload.len())
            .map_err(|_| invalid("frame payload length overflow"))?
            .to_le_bytes(),
    );
    header.extend_from_slice(&checksum(&header).to_le_bytes());
    header.extend_from_slice(&checksum(&payload).to_le_bytes());
    debug_assert_eq!(header.len(), HEADER_LEN);
    stream.write_all(&header)?;
    stream.write_all(&payload)?;
    stream.flush()
}

pub(crate) fn read_message(stream: &mut impl Read) -> io::Result<Message> {
    let mut header = [0_u8; HEADER_LEN];
    stream.read_exact(&mut header)?;
    if header[..8] != MAGIC {
        return Err(invalid("bad frame magic"));
    }
    if u16::from_le_bytes([header[8], header[9]]) != VERSION {
        return Err(invalid("unsupported frame version"));
    }
    if header[11] != 0 {
        return Err(invalid("unsupported frame flags"));
    }
    let header_checksum = u64::from_le_bytes(
        header[16..24]
            .try_into()
            .map_err(|_| invalid("bad header checksum field"))?,
    );
    if checksum(&header[..16]) != header_checksum {
        return Err(invalid("frame header checksum mismatch"));
    }
    let length = usize::try_from(u32::from_le_bytes(
        header[12..16]
            .try_into()
            .map_err(|_| invalid("bad payload length"))?,
    ))
    .map_err(|_| invalid("payload length overflow"))?;
    if length > MAX_PAYLOAD {
        return Err(invalid("frame payload exceeds limit"));
    }
    let expected_payload = u64::from_le_bytes(
        header[24..32]
            .try_into()
            .map_err(|_| invalid("bad payload checksum field"))?,
    );
    let mut payload = vec![0_u8; length];
    stream.read_exact(&mut payload)?;
    if checksum(&payload) != expected_payload {
        return Err(invalid("frame payload checksum mismatch"));
    }
    decode(header[10], &payload)
}

fn encode(message: &Message) -> io::Result<(u8, Vec<u8>)> {
    let mut payload = Vec::new();
    let kind = match message {
        Message::Hello {
            cluster_id,
            last_sequence,
            prefix_digest,
        } => {
            payload.extend_from_slice(&cluster_id.to_le_bytes());
            put_sequence(&mut payload, *last_sequence);
            payload.extend_from_slice(&prefix_digest.to_le_bytes());
            1
        }
        Message::Append(record) => {
            payload = encode_record_payload(record).map_err(io::Error::other)?;
            2
        }
        Message::Persisted(sequence) => {
            payload.extend_from_slice(&sequence.0.to_le_bytes());
            3
        }
        Message::Mutate { request, operation } => {
            put_request(&mut payload, *request);
            put_operation(&mut payload, operation)?;
            4
        }
        Message::MutationResult(result) => {
            match result {
                MutationResult::Acknowledged {
                    request,
                    sequence,
                    policy,
                } => {
                    payload.push(1);
                    put_request(&mut payload, *request);
                    payload.extend_from_slice(&sequence.0.to_le_bytes());
                    payload.push(policy_byte(*policy));
                    payload.extend_from_slice(&0_u16.to_le_bytes());
                }
                MutationResult::Uncertain { request, sequence } => {
                    payload.push(2);
                    put_request(&mut payload, *request);
                    put_sequence(&mut payload, *sequence);
                    payload.push(0);
                    payload.extend_from_slice(&0_u16.to_le_bytes());
                }
                MutationResult::Rejected { request, code } => {
                    payload.push(3);
                    put_request(&mut payload, *request);
                    payload.extend_from_slice(&0_u64.to_le_bytes());
                    payload.push(0);
                    payload.extend_from_slice(&code.to_le_bytes());
                }
            }
            5
        }
        Message::Read { key } => {
            put_bytes(&mut payload, key)?;
            6
        }
        Message::ReadResult { applied, value } => {
            put_sequence(&mut payload, *applied);
            match value {
                Some(value) => {
                    payload.push(1);
                    put_bytes(&mut payload, value)?;
                }
                None => {
                    payload.push(0);
                    payload.extend_from_slice(&0_u32.to_le_bytes());
                }
            }
            7
        }
        Message::Status => 8,
        Message::StatusResult { leader, follower } => {
            put_sequence(&mut payload, *leader);
            put_sequence(&mut payload, *follower);
            9
        }
    };
    Ok((kind, payload))
}

fn decode(kind: u8, payload: &[u8]) -> io::Result<Message> {
    let mut cursor = Cursor::new(payload);
    let message = match kind {
        1 => Message::Hello {
            cluster_id: cursor.u64()?,
            last_sequence: cursor.sequence()?,
            prefix_digest: cursor.u64()?,
        },
        2 => Message::Append(decode_record_payload(payload).map_err(io::Error::other)?),
        3 => Message::Persisted(Sequence(cursor.u64()?)),
        4 => Message::Mutate {
            request: cursor.request()?,
            operation: cursor.operation()?,
        },
        5 => {
            let status = cursor.u8()?;
            let request = cursor.request()?;
            let sequence = cursor.u64()?;
            let policy = cursor.u8()?;
            let code = cursor.u16()?;
            Message::MutationResult(match status {
                1 if sequence != 0 && code == 0 => MutationResult::Acknowledged {
                    request,
                    sequence: Sequence(sequence),
                    policy: decode_policy(policy)?,
                },
                2 if code == 0 => MutationResult::Uncertain {
                    request,
                    sequence: (sequence != 0).then_some(Sequence(sequence)),
                },
                3 if sequence == 0 && policy == 0 && code != 0 => {
                    MutationResult::Rejected { request, code }
                }
                _ => return Err(invalid("invalid mutation result")),
            })
        }
        6 => Message::Read {
            key: cursor.bytes()?.to_vec(),
        },
        7 => {
            let applied = cursor.sequence()?;
            let found = cursor.u8()?;
            let value = cursor.bytes()?.to_vec();
            let value = match found {
                0 if value.is_empty() => None,
                1 => Some(value),
                _ => return Err(invalid("invalid read result")),
            };
            Message::ReadResult { applied, value }
        }
        8 => Message::Status,
        9 => Message::StatusResult {
            leader: cursor.sequence()?,
            follower: cursor.sequence()?,
        },
        _ => return Err(invalid("unknown frame kind")),
    };
    if kind != 2 && !cursor.is_empty() {
        return Err(invalid("trailing frame payload"));
    }
    Ok(message)
}

fn put_request(output: &mut Vec<u8>, request: RequestId) {
    output.extend_from_slice(&request.client.0.to_le_bytes());
    output.extend_from_slice(&request.serial.to_le_bytes());
}

fn put_sequence(output: &mut Vec<u8>, sequence: Option<Sequence>) {
    output.extend_from_slice(&sequence.map_or(0, |value| value.0).to_le_bytes());
}

fn put_operation(output: &mut Vec<u8>, operation: &Operation) -> io::Result<()> {
    match operation {
        Operation::Put { key, value } => {
            output.push(1);
            put_bytes(output, key)?;
            put_bytes(output, value)?;
        }
        Operation::Delete { key } => {
            output.push(2);
            put_bytes(output, key)?;
            output.extend_from_slice(&0_u32.to_le_bytes());
        }
    }
    Ok(())
}

fn put_bytes(output: &mut Vec<u8>, bytes: &[u8]) -> io::Result<()> {
    output.extend_from_slice(
        &u32::try_from(bytes.len())
            .map_err(|_| invalid("byte string exceeds u32"))?
            .to_le_bytes(),
    );
    output.extend_from_slice(bytes);
    Ok(())
}

fn policy_byte(policy: AckPolicy) -> u8 {
    match policy {
        AckPolicy::LeaderDurable => 1,
        AckPolicy::AllReplicasDurable => 2,
    }
}

fn decode_policy(value: u8) -> io::Result<AckPolicy> {
    match value {
        1 => Ok(AckPolicy::LeaderDurable),
        2 => Ok(AckPolicy::AllReplicasDurable),
        _ => Err(invalid("invalid acknowledgement policy")),
    }
}

struct Cursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn is_empty(&self) -> bool {
        self.offset == self.bytes.len()
    }

    fn take(&mut self, length: usize) -> io::Result<&'a [u8]> {
        let end = self
            .offset
            .checked_add(length)
            .ok_or_else(|| invalid("payload offset overflow"))?;
        let value = self
            .bytes
            .get(self.offset..end)
            .ok_or_else(|| invalid("truncated payload"))?;
        self.offset = end;
        Ok(value)
    }

    fn u8(&mut self) -> io::Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> io::Result<u16> {
        Ok(u16::from_le_bytes(
            self.take(2)?.try_into().map_err(|_| invalid("bad u16"))?,
        ))
    }

    fn u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_le_bytes(
            self.take(4)?.try_into().map_err(|_| invalid("bad u32"))?,
        ))
    }

    fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_le_bytes(
            self.take(8)?.try_into().map_err(|_| invalid("bad u64"))?,
        ))
    }

    fn request(&mut self) -> io::Result<RequestId> {
        let client = ClientId(self.u64()?);
        let serial = self.u64()?;
        RequestId::new(client, serial).map_err(io::Error::other)
    }

    fn sequence(&mut self) -> io::Result<Option<Sequence>> {
        let value = self.u64()?;
        Ok((value != 0).then_some(Sequence(value)))
    }

    fn bytes(&mut self) -> io::Result<&'a [u8]> {
        let length = usize::try_from(self.u32()?).map_err(|_| invalid("byte length overflow"))?;
        self.take(length)
    }

    fn operation(&mut self) -> io::Result<Operation> {
        let tag = self.u8()?;
        let key = self.bytes()?.to_vec();
        let value = self.bytes()?.to_vec();
        match tag {
            1 => Ok(Operation::Put { key, value }),
            2 if value.is_empty() => Ok(Operation::Delete { key }),
            _ => Err(invalid("invalid operation")),
        }
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn append_frame_round_trips_exact_record() {
        let message = Message::Append(Record {
            sequence: Sequence(7),
            request: RequestId::new(ClientId(9), 3).expect("valid request"),
            operation: Operation::Put {
                key: b"key".to_vec(),
                value: b"exact-value".to_vec(),
            },
        });
        let mut bytes = Vec::new();
        write_message(&mut bytes, &message).expect("encode frame");
        assert_eq!(
            read_message(&mut io::Cursor::new(bytes)).expect("decode frame"),
            message
        );
    }

    #[test]
    fn protected_corrupt_length_is_rejected_before_payload_read() {
        let mut bytes = Vec::new();
        write_message(&mut bytes, &Message::Status).expect("encode frame");
        bytes[12] ^= 1;
        let error = read_message(&mut io::Cursor::new(bytes)).expect_err("bad header rejected");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("header checksum"));
    }

    #[test]
    fn oversized_declared_payload_is_rejected_without_allocation() {
        let mut header = Vec::with_capacity(HEADER_LEN);
        header.extend_from_slice(&MAGIC);
        header.extend_from_slice(&VERSION.to_le_bytes());
        header.push(8);
        header.push(0);
        header.extend_from_slice(
            &u32::try_from(MAX_PAYLOAD + 1)
                .expect("test limit fits u32")
                .to_le_bytes(),
        );
        header.extend_from_slice(&checksum(&header).to_le_bytes());
        header.extend_from_slice(&0_u64.to_le_bytes());
        let error = read_message(&mut io::Cursor::new(header)).expect_err("oversize rejected");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("exceeds limit"));
    }
}
