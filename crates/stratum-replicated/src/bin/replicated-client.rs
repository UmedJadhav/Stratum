//! One-shot client for the replicated versioned loopback protocol.

use std::net::SocketAddr;

use stratum_consensus::{NodeId, RequestId, Role};
use stratum_replicated::process::{ClientRequest, ClientResponse, request};

fn main() {
    if let Err(error) = execute() {
        eprintln!("replicated-client: {error}");
        std::process::exit(1);
    }
}

fn execute() -> Result<(), Box<dyn std::error::Error>> {
    let mut arguments = std::env::args().skip(1);
    let address: SocketAddr = arguments.next().ok_or("missing address")?.parse()?;
    let cluster: u64 = arguments.next().ok_or("missing cluster")?.parse()?;
    let node = NodeId::new(arguments.next().ok_or("missing node")?.parse()?)?;
    let command = arguments.next().ok_or("missing command")?;
    let request_body = match command.as_str() {
        "status" => ClientRequest::Status,
        "elect" => ClientRequest::Elect,
        "tick" => ClientRequest::Tick,
        "put" => ClientRequest::Put {
            request: request_id(&mut arguments)?,
            key: hex(&arguments.next().ok_or("missing key hex")?)?,
            value: hex(&arguments.next().ok_or("missing value hex")?)?,
        },
        "delete" => ClientRequest::Delete {
            request: request_id(&mut arguments)?,
            key: hex(&arguments.next().ok_or("missing key hex")?)?,
        },
        "get" => ClientRequest::Read {
            read_id: arguments.next().ok_or("missing read ID")?.parse()?,
            key: hex(&arguments.next().ok_or("missing key hex")?)?,
        },
        "compact" => ClientRequest::Compact,
        "shutdown" => ClientRequest::Shutdown,
        _ => return Err("unknown command".into()),
    };
    if arguments.next().is_some() {
        return Err("unexpected argument".into());
    }
    let response = request(address, cluster, node, &request_body)?;
    print_response(response);
    Ok(())
}

fn request_id(
    arguments: &mut impl Iterator<Item = String>,
) -> Result<RequestId, Box<dyn std::error::Error>> {
    let client = arguments.next().ok_or("missing client ID")?.parse()?;
    let serial = arguments.next().ok_or("missing request serial")?.parse()?;
    Ok(RequestId::new(client, serial)?)
}

fn hex(value: &str) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    if !value.len().is_multiple_of(2) {
        return Err("hex must have even length".into());
    }
    let mut bytes = Vec::with_capacity(value.len() / 2);
    for pair in value.as_bytes().as_chunks::<2>().0 {
        let text = std::str::from_utf8(pair)?;
        bytes.push(u8::from_str_radix(text, 16)?);
    }
    Ok(bytes)
}

fn hex_output(value: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(value.len() * 2);
    for byte in value {
        output.push(char::from(DIGITS[usize::from(*byte >> 4)]));
        output.push(char::from(DIGITS[usize::from(*byte & 0x0f)]));
    }
    output
}

fn print_response(response: ClientResponse) {
    match response {
        ClientResponse::Accepted => println!("ACCEPTED"),
        ClientResponse::Pending(index) => println!("PENDING {}", index.0),
        ClientResponse::Acknowledged {
            index,
            local_sequence,
        } => println!("ACK {} {local_sequence}", index.0),
        ClientResponse::Value(Some(value)) => println!("VALUE {}", hex_output(&value)),
        ClientResponse::Value(None) => println!("MISSING"),
        ClientResponse::Status(status) => println!(
            "STATUS {} {} {} {} {} {} {}",
            match status.role {
                Role::Follower => "follower",
                Role::Candidate => "candidate",
                Role::Leader => "leader",
            },
            status
                .leader
                .map_or_else(|| "-".to_owned(), |id| id.get().to_string()),
            status.term.0,
            status.commit.0,
            status.applied.0,
            status.application.0,
            status.pending_messages,
        ),
        ClientResponse::NotLeader(leader) => println!(
            "NOT_LEADER {}",
            leader.map_or_else(|| "-".to_owned(), |id| id.get().to_string())
        ),
        ClientResponse::Retry => println!("RETRY"),
        ClientResponse::Snapshot { identity, index } => {
            println!("SNAPSHOT {} {identity}", index.0)
        }
        ClientResponse::Error(message) => println!("ERROR {message}"),
        ClientResponse::Uncertain(message) => println!("UNCERTAIN {message}"),
    }
}
