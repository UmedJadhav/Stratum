//! Independent clients read the first stdout line for the ephemeral address.
use std::{
    io::{self, Write},
    time::Duration,
};
use stratum_net::{Config, DurableBackend, MemoryBackend, Server, Transport};
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    let transport = match args.get(1).map(String::as_str) {
        Some("epoll") => Transport::Epoll,
        Some("uring") => Transport::Uring,
        Some("multishot") => Transport::Multishot,
        _ => Transport::Blocking,
    };
    let s = if let Some(path) = args.get(2) {
        let mut options = stratum_background::Options::default();
        if let Ok(entries) = std::env::var("STRATUM_NET_FLUSH_ENTRIES") {
            options.engine.flush_entries = entries.parse()?;
        }
        Server::start(
            transport,
            DurableBackend::open(path, options)?,
            Config::default(),
        )?
    } else {
        Server::start(transport, MemoryBackend::default(), Config::default())?
    };
    println!("{}", s.address());
    io::stdout().flush()?;
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    std::thread::sleep(Duration::from_millis(20));
    println!("{:?}", s.shutdown()?);
    Ok(())
}
