//! Portable demo, matched measurement and external process-death fixture.
use std::{
    fs,
    io::{self, BufRead, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use stratum_shard::{
    durable::{self, Durable},
    routing::*,
};
fn config() -> Config {
    Config {
        shards: 2,
        ingresses: 2,
        inbox: 2,
        credits: 2,
        connections: 2,
    }
}
fn clean_reports(reports: Vec<durable::OwnerReport>) -> io::Result<()> {
    if reports
        .iter()
        .any(|r| !r.healthy || !r.storage.failures.is_empty())
    {
        return Err(io::Error::other("owner shutdown failed"));
    }
    Ok(())
}
fn request(router: &Router, connection: Connection, id: u64, op: Operation) -> io::Result<Reply> {
    router
        .submit(
            Token {
                connection,
                request_id: id,
            },
            op,
        )
        .map_err(|e| io::Error::other(format!("rejected {:?}", e.reason)))?;
    router
        .receive(connection.ingress, Duration::from_secs(30))
        .map_err(|e| io::Error::other(format!("receive {e:?}")))?
        .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "reply"))
}
fn value(outcome: Outcome) -> io::Result<String> {
    match outcome {
        Outcome::Written(sequence) => Ok(format!("ACK {sequence}")),
        Outcome::Value(Some(value)) => Ok(format!("VALUE {}", String::from_utf8_lossy(&value))),
        Outcome::Value(None) => Ok("ABSENT".into()),
        other => Err(io::Error::other(format!("{other:?}"))),
    }
}
fn interactive(path: &Path) -> io::Result<()> {
    let service = Durable::open(path, config(), &[2, 17], 32)?;
    let router = service.router();
    let connections = [router.connect(0).unwrap(), router.connect(1).unwrap()];
    println!("READY portable unpinned foreground=2 background=2");
    io::stdout().flush()?;
    for (id, line) in io::stdin().lock().lines().enumerate() {
        let line = line?;
        let parts: Vec<_> = line.split_whitespace().collect();
        if parts.first() == Some(&"QUIT") {
            break;
        }
        if parts.len() < 3 {
            return Err(io::Error::other("expected PUT/GET/DEL ingress key [value]"));
        }
        let ingress: usize = parts[1].parse().map_err(io::Error::other)?;
        let connection = *connections
            .get(ingress)
            .ok_or_else(|| io::Error::other("ingress"))?;
        let key = parts[2].as_bytes();
        let op = match parts[0] {
            "GET" if parts.len() == 3 => Operation::Get(key.into()),
            "DEL" if parts.len() == 3 => Operation::Delete(key.into()),
            "PUT" if parts.len() == 4 => Operation::Put(key.into(), parts[3].as_bytes().into()),
            _ => return Err(io::Error::other("invalid command")),
        };
        let reply = request(&router, connection, id as u64, op)?;
        println!(
            "{} shard={} ingress={} id={}",
            value(reply.outcome)?,
            reply.shard,
            ingress,
            id
        );
        io::stdout().flush()?;
    }
    clean_reports(service.shutdown()?)
}
fn percentile(values: &mut [u128], percent: usize) -> u128 {
    values.sort_unstable();
    values[(values.len() - 1) * percent / 100]
}
fn bench(path: &Path, mode: &str) -> io::Result<()> {
    const SEED: u64 = 0x17abcd;
    const COUNT: usize = 256;
    let mut state = SEED;
    let mut ops = Vec::new();
    for id in 0..COUNT {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let key = if id % 4 != 0 {
            b"hot".to_vec()
        } else {
            format!("k{}", state % 32).into_bytes()
        };
        ops.push((key, state.to_le_bytes().to_vec()));
    }
    let mut latency = Vec::new();
    let mut service_times = Vec::new();
    let mut waits = Vec::new();
    let mut checksum = 0u64;
    let mut bytes = 0;
    let start;
    let (elapsed, foreground, background, peak) = if mode == "routed" {
        let server = Durable::open(path, config(), &[2, 17], 4096)?;
        let router = server.router();
        let connections = [router.connect(0).unwrap(), router.connect(1).unwrap()];
        start = Instant::now();
        for (id, (key, val)) in ops.iter().enumerate() {
            let ingress = 1 - router.shard(key);
            let begin = Instant::now();
            let reply = request(
                &router,
                connections[ingress],
                (id * 2) as u64,
                Operation::Put(key.clone().into(), val.clone().into()),
            )?;
            let Outcome::Written(sequence) = reply.outcome else {
                return Err(io::Error::other("write failed"));
            };
            checksum = checksum.wrapping_add(sequence);
            service_times.push(reply.service.as_nanos());
            waits.push(reply.queue_wait.as_nanos());
            latency.push(begin.elapsed().as_nanos());
            let begin = Instant::now();
            let reply = request(
                &router,
                connections[1 - ingress],
                (id * 2 + 1) as u64,
                Operation::Get(key.clone().into()),
            )?;
            let Outcome::Value(Some(actual)) = reply.outcome else {
                return Err(io::Error::other("read failed"));
            };
            if actual.as_ref() != val {
                return Err(io::Error::other("read oracle"));
            }
            service_times.push(reply.service.as_nanos());
            waits.push(reply.queue_wait.as_nanos());
            latency.push(begin.elapsed().as_nanos());
            bytes += key.len() + val.len();
        }
        let elapsed = start.elapsed();
        let peak = router.usage().peak;
        clean_reports(server.shutdown()?)?;
        (elapsed, 2, 2, peak)
    } else if mode == "direct" {
        fs::create_dir(path)?;
        let options = stratum_background::Options {
            workers: 1,
            outstanding: 2,
            ..Default::default()
        };
        let mut stores = (0..2)
            .map(|i| {
                stratum_background::Background::open(path.join(format!("shard-{i}")), options)
                    .map_err(io::Error::other)
            })
            .collect::<io::Result<Vec<_>>>()?;
        start = Instant::now();
        for (key, val) in &ops {
            let shard = (stable_hash(key) % 2) as usize;
            let begin = Instant::now();
            let outcome = durable::execute(
                &mut stores[shard],
                Operation::Put(key.clone().into(), val.clone().into()),
            );
            let Outcome::Written(sequence) = outcome else {
                return Err(io::Error::other("direct write failed"));
            };
            checksum = checksum.wrapping_add(sequence);
            let elapsed = begin.elapsed().as_nanos();
            service_times.push(elapsed);
            latency.push(elapsed);
            waits.push(0);
            let begin = Instant::now();
            let outcome = durable::execute(&mut stores[shard], Operation::Get(key.clone().into()));
            let Outcome::Value(Some(actual)) = outcome else {
                return Err(io::Error::other("direct read failed"));
            };
            if actual.as_ref() != val {
                return Err(io::Error::other("direct read oracle"));
            }
            let elapsed = begin.elapsed().as_nanos();
            service_times.push(elapsed);
            latency.push(elapsed);
            waits.push(0);
            bytes += key.len() + val.len();
        }
        let elapsed = start.elapsed();
        for store in stores {
            if !store.shutdown().failures.is_empty() {
                return Err(io::Error::other("direct shutdown"));
            }
        }
        (elapsed, 1, 2, 0)
    } else {
        return Err(io::Error::other("mode must be direct/routed"));
    };
    println!(
        "{{\"mode\":\"{mode}\",\"seed\":{SEED},\"operations\":{},\"errors\":0,\"payload_bytes\":{bytes},\"sequence_checksum\":{checksum},\"elapsed_ns\":{},\"latency_p50_ns\":{},\"latency_p99_ns\":{},\"service_p99_ns\":{},\"queue_p99_ns\":{},\"foreground_threads\":{foreground},\"background_threads\":{background},\"peak_credits\":{peak},\"payload_bound\":{}}}",
        COUNT * 2,
        elapsed.as_nanos(),
        percentile(&mut latency, 50),
        percentile(&mut latency, 99),
        percentile(&mut service_times, 99),
        percentile(&mut waits, 99),
        config().payload_bound().unwrap()
    );
    Ok(())
}
fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    match args.as_slice() {
        [mode, path] if mode == "interactive" => interactive(&PathBuf::from(path)),
        [command, mode, path] if command == "bench" => {
            bench(&PathBuf::from(path), mode.to_str().unwrap_or("invalid"))
        }
        _ => Err(io::Error::other(
            "shard-lab interactive DATABASE | bench direct|routed NEW_DIRECTORY",
        )),
    }
}
