//! Simulated logical ticks only: no filesystem, native latency, or capacity claim.
use std::collections::{BTreeSet, VecDeque};
use stratum_admission::*;
struct Write {
    ticket: Ticket,
    key: u64,
    since: u64,
}
struct Job {
    ticket: MaintenanceTicket,
    service: Service,
    bytes: u64,
    due: u64,
}
fn main() {
    let bound = Usage {
        count: 8,
        bytes: 128,
    };
    let bytes = Watermark {
        recovery: 32,
        soft: 80,
        hard: 128,
    };
    let counts = Watermark {
        recovery: 1,
        soft: 3,
        hard: 5,
    };
    let cfg = Config {
        ingress: bound,
        connection: bound,
        shard: bound,
        storage: bound,
        maintenance: Usage {
            count: 2,
            bytes: 128,
        },
        max_connections: 2,
        shards: 2,
        watermarks: [bytes, bytes, counts, counts, bytes],
        slowdown_ticks: 3,
        max_stats_age: 1,
    };
    let mut c = Controller::new(cfg).unwrap();
    c.open_connection(1).unwrap();
    c.open_connection(2).unwrap();
    let mut quota = ServiceQuota::new(3).unwrap();
    let mut queue: VecDeque<Write> = VecDeque::new();
    let mut jobs: Vec<Job> = Vec::new();
    let mut immutable = 0_u64;
    let mut l0 = 0_u64;
    let mut next_key = 0;
    let mut admitted = BTreeSet::new();
    let mut rejected = BTreeSet::new();
    let mut persisted = BTreeSet::new();
    let mut peak_queue = 0;
    let mut peak_debt = 0;
    let mut uncertainty = 0;
    let mut after_recovery = 0;
    println!("# SIMULATED: deterministic logical time; no real-engine/native evidence");
    println!(
        "tick,offered,admitted,completed,rejected,uncertain,queue_count,queue_bytes,oldest_age,immutable_bytes,debt_bytes,mode"
    );
    for tick in 0..180_u64 {
        let paused = (30..65).contains(&tick);
        let mut i = 0;
        while i < jobs.len() {
            if jobs[i].due <= tick && !(paused && jobs[i].service == Service::Flush) {
                let job = jobs.swap_remove(i);
                match job.service {
                    Service::Flush => {
                        immutable -= job.bytes;
                        l0 += job.bytes;
                    }
                    Service::Compaction => l0 -= job.bytes,
                    Service::Foreground => unreachable!(),
                }
                c.finish_maintenance(&job.ticket).unwrap();
            } else {
                i += 1;
            }
        }
        let pressure = Pressure {
            active_bytes: 0,
            immutable_bytes: immutable,
            pending_flushes: immutable.div_ceil(64),
            l0_overlap: l0.div_ceil(64),
            debt_bytes: immutable + l0,
        };
        c.observe_shard(0, tick, pressure).unwrap();
        c.observe_shard(1, tick, Pressure::default()).unwrap();
        c.observe_disk(
            tick,
            DiskStats {
                capacity: 1_000_000,
                live: persisted.len() as u64 * 16,
                pinned_obsolete: 0,
                retained_wal: immutable,
                expected_outputs: 0,
                reserve: 1024,
                complete: true,
            },
        )
        .unwrap();
        let offered = if tick >= 130 {
            0
        } else if (35..85).contains(&tick) {
            4
        } else {
            u64::from(tick % 2 == 0)
        };
        let mut accepted = 0;
        let mut refused = 0;
        let mut completed = 0;
        let mut uncertain = 0;
        for _ in 0..offered {
            next_key += 1;
            match c.reserve(
                tick,
                Request {
                    connection: 1,
                    shard: 0,
                    bytes: 16,
                    disk_bytes: 32,
                    deadline: tick + 2,
                },
            ) {
                Ok(ticket) => {
                    c.begin(tick, &ticket).unwrap();
                    admitted.insert(next_key);
                    queue.push_back(Write {
                        ticket,
                        key: next_key,
                        since: tick,
                    });
                    accepted += 1;
                    if tick >= 100 {
                        after_recovery += 1;
                    }
                }
                Err(Error::Capacity | Error::Stopped | Error::Slowdown) => {
                    rejected.insert(next_key);
                    refused += 1;
                }
                Err(e) => panic!("unexpected reject {e:?}"),
            }
        }
        // A client timeout labels already-owned work uncertain; storage keeps it.
        for w in &queue {
            if tick - w.since >= 2 && c.state(&w.ticket).unwrap() != State::Uncertain {
                assert_eq!(c.cancel(&w.ticket).unwrap(), Cancellation::Uncertain);
                uncertain += 1;
                uncertainty += 1;
            }
        }
        let flush_ready =
            !paused && immutable > 0 && !jobs.iter().any(|j| j.service == Service::Flush);
        let compact_ready = l0 > 0 && !jobs.iter().any(|j| j.service == Service::Compaction);
        if let Some(service) = quota.next([!queue.is_empty(), flush_ready, compact_ready]) {
            match service {
                Service::Foreground => {
                    let w = queue.pop_front().unwrap();
                    persisted.insert(w.key);
                    immutable += 16;
                    c.finish(&w.ticket, Terminal::Durable).unwrap();
                    completed = 1;
                }
                Service::Flush | Service::Compaction => {
                    let bytes = if service == Service::Flush {
                        immutable.min(64)
                    } else {
                        l0.min(64)
                    };
                    if let Ok(ticket) = c.reserve_maintenance(tick, bytes, bytes) {
                        jobs.push(Job {
                            ticket,
                            service,
                            bytes,
                            due: tick + 3,
                        });
                    }
                }
            }
        }
        let s = c.snapshot();
        let age = queue.front().map_or(0, |w| tick - w.since);
        assert_eq!(s.ingress.count, queue.len() as u64);
        assert_eq!(s.ingress.bytes, queue.len() as u64 * 16);
        assert_eq!(s.storage, s.ingress);
        assert_eq!(s.maintenance.count, jobs.len() as u64);
        assert_eq!(
            s.maintenance.bytes,
            jobs.iter().map(|j| j.bytes).sum::<u64>()
        );
        assert_eq!(s.disk_reserved, s.ingress.bytes * 2 + s.maintenance.bytes);
        assert!(s.ingress.bytes <= 128);
        assert!(immutable + l0 <= 256); // hard trigger plus at most outstanding admission bytes
        assert!(persisted.is_disjoint(&rejected));
        peak_queue = peak_queue.max(s.ingress.bytes);
        peak_debt = peak_debt.max(immutable + l0);
        println!(
            "{tick},{offered},{accepted},{completed},{refused},{uncertain},{},{},{age},{immutable},{},{:?}",
            s.ingress.count,
            s.ingress.bytes,
            immutable + l0,
            c.shard_mode(0).unwrap()
        );
    }
    assert!(queue.is_empty() && jobs.is_empty());
    assert_eq!(immutable + l0, 0);
    assert_eq!(persisted, admitted);
    assert!(!rejected.is_empty());
    assert!(after_recovery > 0);
    assert!(uncertainty > 0);
    assert_eq!(c.snapshot(), Snapshot::default());
    eprintln!(
        "SIMULATED PASS: admitted={} completed={} rejected={} uncertain={} post_recovery_admissions={} peak_queue_bytes={} peak_debt_bytes={} final_debt=0",
        admitted.len(),
        persisted.len(),
        rejected.len(),
        uncertainty,
        after_recovery,
        peak_queue,
        peak_debt
    );
}
