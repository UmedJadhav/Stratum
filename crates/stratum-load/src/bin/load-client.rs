//! Explicit endpoint only; no production capacity defaults are changed.
use std::{env, io, net::SocketAddr};
use stratum_load::{Config, run};
fn main() -> io::Result<()> {
    let args: Vec<String> = env::args().collect();
    if args.len() != 3 || args[1] != "--address" {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: load-client --address IP:PORT (tiny default16-arrival fixture)",
        ));
    }
    let address: SocketAddr = args[2]
        .parse()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    let report = run(address, Config::default())?;
    report.write_tsv(&mut io::stdout().lock())?;
    eprintln!(
        "offered={} idle_connection_faults={}; server durability unspecified; inspect ledger outcomes",
        report.events.len(),
        report.idle_faults
    );
    Ok(())
}
