use std::net::SocketAddr;

use stratum_replica::{ClientId, Operation, RequestId, send_get, send_mutation, send_status};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let command = args
        .next()
        .ok_or("usage: replica-client COMMAND ADDRESS ...")?;
    let address: SocketAddr = args.next().ok_or("missing leader address")?.parse()?;
    match command.as_str() {
        "put" => {
            let client = args.next().ok_or("missing client ID")?.parse()?;
            let serial = args.next().ok_or("missing request serial")?.parse()?;
            let key = args.next().ok_or("missing key")?.into_bytes();
            let value = args.next().ok_or("missing value")?.into_bytes();
            if args.next().is_some() {
                return Err("unexpected put argument".into());
            }
            let request = RequestId::new(ClientId(client), serial)?;
            println!(
                "{:?}",
                send_mutation(address, request, Operation::Put { key, value })?
            );
        }
        "delete" => {
            let client = args.next().ok_or("missing client ID")?.parse()?;
            let serial = args.next().ok_or("missing request serial")?.parse()?;
            let key = args.next().ok_or("missing key")?.into_bytes();
            if args.next().is_some() {
                return Err("unexpected delete argument".into());
            }
            let request = RequestId::new(ClientId(client), serial)?;
            println!(
                "{:?}",
                send_mutation(address, request, Operation::Delete { key })?
            );
        }
        "get" => {
            let key = args.next().ok_or("missing key")?;
            if args.next().is_some() {
                return Err("unexpected get argument".into());
            }
            println!("{:?}", send_get(address, key.as_bytes())?);
        }
        "status" => {
            if args.next().is_some() {
                return Err("unexpected status argument".into());
            }
            println!("{:?}", send_status(address)?);
        }
        _ => return Err("command must be put, delete, get, or status".into()),
    }
    Ok(())
}
