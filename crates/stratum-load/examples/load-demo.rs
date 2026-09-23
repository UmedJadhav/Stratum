//! Small volatile loopback demo; stdout is the complete checked TSV ledger.
use std::io;
use stratum_load::{Config, Outcome, run};
use stratum_net::{MemoryBackend, Server, Transport};
fn main() -> io::Result<()> {
    let server = Server::start(
        Transport::Blocking,
        MemoryBackend::default(),
        Default::default(),
    )?;
    let report = run(server.address(), Config::default())?;
    let successes = report
        .events
        .iter()
        .filter(|e| matches!(e.outcome, Outcome::Success | Outcome::NotFound))
        .count();
    eprintln!(
        "VOLATILE local blocking fixture: offered={} validated_success={} event_record_bytes={} ledger_capacity={}; not a throughput qualification",
        report.events.len(),
        successes,
        std::mem::size_of::<stratum_load::Event>(),
        report.events.capacity()
    );
    report.write_tsv(&mut io::stdout().lock())?;
    let stats = server.shutdown()?;
    eprintln!(
        "server actual read_bytes={} sent_bytes={} executed={}",
        stats.read_bytes, stats.sent_bytes, stats.executed
    );
    if successes != report.events.len() {
        return Err(io::Error::other("dummy-data correctness did not complete"));
    }
    Ok(())
}
