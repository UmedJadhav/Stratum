//! Native loopback demonstration and external ACK qualification entry point.
#[cfg(target_os = "linux")]
fn main() -> std::io::Result<()> {
    use std::io::{self, BufRead, Write};
    use stratum_net::{
        Config,
        sharded::{Mode, Server},
    };
    let args: Vec<_> = std::env::args().skip(1).collect();
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: stratum-sharded DATABASE SHARDS single|multi CONNECTIONS INBOX",
        )
    };
    if args.len() != 5 {
        return Err(invalid());
    }
    let count: usize = args[1].parse().map_err(|_| invalid())?;
    let mode = match args[2].as_str() {
        "single" => Mode::SingleShot,
        "multi" => Mode::Multishot,
        _ => return Err(invalid()),
    };
    let connections: usize = args[3].parse().map_err(|_| invalid())?;
    let inbox: usize = args[4].parse().map_err(|_| invalid())?;
    if args[0].is_empty()
        || count == 0
        || count > 256
        || connections == 0
        || connections > 31
        || inbox == 0
        || inbox > 4096
        || count.checked_mul(connections).is_none_or(|n| n > 4096)
    {
        return Err(invalid());
    }
    let config = Config {
        connections,
        ..Config::default()
    };
    let server = Server::start_with_inbox(&args[0], count, mode, config.clone(), true, inbox)?;
    let addresses: Vec<_> = server.addresses().iter().map(ToString::to_string).collect();
    println!(
        "READY {{\"mode\":\"{}\",\"cpus\":{:?},\"addresses\":{:?},\"foreground_threads\":{},\"background_threads\":{},\"connections\":{},\"inbox\":{},\"input_bytes\":{},\"output_bytes\":{},\"io_budget\":{}}}",
        args[2],
        server.cpus(),
        addresses,
        count,
        count,
        connections,
        inbox,
        config.input_bytes,
        config.output_bytes,
        config.io_budget
    );
    io::stdout().flush()?;
    if let Some(line) = io::stdin().lock().lines().next()
        && line?.trim() != "STOP"
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "only STOP or EOF is accepted",
        ));
    }
    let full = server.routing_full_retries();
    let reports = server.shutdown()?;
    for r in reports {
        println!(
            "OWNER {{\"cpu\":{},\"accepted\":{},\"executed\":{},\"sent\":{},\"wake_completions\":{},\"signal_write_attempts\":{},\"submit_calls\":{},\"backend_ns\":{},\"max_backend_ns\":{},\"peak_response_reservations\":{},\"peak_connections_including_closing\":{},\"background_failures\":{}}}",
            r.cpu,
            r.accepted,
            r.executed,
            r.sent,
            r.wake_completions,
            r.signal_write_attempts,
            r.submit_calls,
            r.backend_ns,
            r.max_backend_ns,
            r.peak_response_reservations,
            r.peak_connections_including_closing,
            r.background_failures
        );
    }
    println!("STOPPED {{\"routing_full_retries\":{full}}}");
    Ok(())
}
#[cfg(not(target_os = "linux"))]
fn main() -> std::io::Result<()> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "native sharded service requires Linux; no fallback",
    ))
}
