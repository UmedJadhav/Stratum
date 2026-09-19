mod common;
use common::*;
use stratum_admission::*;

#[test]
fn every_stage_is_atomic_and_counts_bytes() {
    for stage in 0..4 {
        for byte_limit in [false, true] {
            let mut cfg = config();
            let limit = Usage {
                count: if byte_limit { 8 } else { 1 },
                bytes: if byte_limit { 16 } else { 128 },
            };
            match stage {
                0 => cfg.ingress = limit,
                1 => cfg.connection = limit,
                2 => cfg.shard = limit,
                _ => cfg.storage = limit,
            }
            let mut c = controller(cfg);
            let a = c.reserve(0, request(1, 0, 16)).unwrap();
            let before = c.snapshot();
            assert_eq!(c.reserve(0, request(1, 0, 1)).unwrap_err(), Error::Capacity);
            assert_eq!(c.snapshot(), before);
            assert_eq!(
                c.connection_usage(1).unwrap(),
                Usage {
                    count: 1,
                    bytes: 16
                }
            );
            assert_eq!(
                c.shard_usage(0).unwrap(),
                Usage {
                    count: 1,
                    bytes: 16
                }
            );
            c.cancel(&a).unwrap();
            assert_eq!(c.snapshot(), Snapshot::default());
        }
    }
}
#[test]
fn deadline_cancel_close_and_late_completion_keep_credits() {
    let mut c = controller(config());
    let mut expired = request(1, 0, 16);
    expired.deadline = 0;
    assert_eq!(c.reserve(0, expired).unwrap_err(), Error::Deadline);
    assert_eq!(c.snapshot(), Snapshot::default());
    expired.deadline = 1;
    let queued = c.reserve(0, expired).unwrap();
    assert_eq!(c.begin(1, &queued), Err(Error::Deadline));
    assert_eq!(c.state(&queued), Err(Error::StaleTicket));
    let a = c.reserve(1, request(1, 0, 16)).unwrap();
    let b = c.reserve(1, request(1, 0, 16)).unwrap();
    c.begin(1, &a).unwrap();
    assert_eq!(c.cancel(&a).unwrap(), Cancellation::Uncertain);
    assert_eq!(c.close_connection(1).unwrap(), (1, 1));
    assert_eq!(
        c.snapshot().ingress,
        Usage {
            count: 1,
            bytes: 16
        }
    );
    assert_eq!(c.state(&b), Err(Error::StaleTicket));
    assert_eq!(c.open_connection(1), Err(Error::InvalidState));
    assert_eq!(c.reserve(1, request(1, 0, 16)).unwrap_err(), Error::Closing);
    c.finish(&a, Terminal::Durable).unwrap();
    assert_eq!(c.snapshot(), Snapshot::default());
    assert!(c.connection_usage(1).is_none());
    assert_eq!(c.finish(&a, Terminal::Durable), Err(Error::StaleTicket));
    c.open_connection(1).unwrap();
}
#[test]
fn tickets_are_controller_bound_and_drop_is_fail_closed() {
    let mut c = controller(config());
    let mut other = controller(config());
    let t = c.reserve(0, request(1, 0, 16)).unwrap();
    let u = other.reserve(0, request(1, 0, 16)).unwrap();
    assert_eq!(other.cancel(&t), Err(Error::ForeignTicket));
    assert_eq!(c.finish(&t, Terminal::Durable), Err(Error::InvalidState));
    drop(t);
    assert_eq!(c.snapshot().ingress.count, 1);
    c.close_connection(1).unwrap();
    assert_eq!(c.snapshot(), Snapshot::default());
    other.cancel(&u).unwrap();
}
#[test]
fn hysteresis_and_slowdown_apply_to_every_resource() {
    for resource in 0..5 {
        let mut c = controller(config());
        let pressure = |value| {
            let mut v = [0; 5];
            v[resource] = value;
            Pressure {
                active_bytes: v[0],
                immutable_bytes: v[1],
                pending_flushes: v[2],
                l0_overlap: v[3],
                debt_bytes: v[4],
            }
        };
        assert_eq!(c.observe_shard(0, 0, pressure(200)).unwrap(), Mode::Slow);
        let a = c.reserve(0, request(1, 0, 1)).unwrap();
        c.cancel(&a).unwrap();
        assert_eq!(c.reserve(1, request(1, 0, 1)).unwrap_err(), Error::Slowdown);
        let a = c.reserve(3, request(1, 0, 1)).unwrap();
        c.cancel(&a).unwrap();
        assert_eq!(c.observe_shard(0, 3, pressure(300)).unwrap(), Mode::Stopped);
        assert_eq!(c.observe_shard(0, 3, pressure(199)).unwrap(), Mode::Stopped);
        assert_eq!(c.reserve(3, request(1, 0, 1)).unwrap_err(), Error::Stopped);
        assert_eq!(c.observe_shard(0, 3, pressure(99)).unwrap(), Mode::Open);
        let a = c.reserve(3, request(1, 0, 1)).unwrap();
        c.cancel(&a).unwrap();
    }
}
#[test]
fn hot_shard_does_not_stop_idle_shard() {
    let mut c = controller(config());
    c.observe_shard(
        0,
        0,
        Pressure {
            debt_bytes: 300,
            ..Pressure::default()
        },
    )
    .unwrap();
    assert_eq!(c.reserve(0, request(1, 0, 16)).unwrap_err(), Error::Stopped);
    let t = c.reserve(0, request(2, 1, 16)).unwrap();
    c.cancel(&t).unwrap();
}
#[test]
fn disk_components_incomplete_stale_overflow_and_maintenance() {
    assert_eq!(disk().headroom(10).unwrap(), 9750);
    let mut d = disk();
    d.complete = false;
    assert_eq!(d.headroom(0), Err(Error::IncompleteStats));
    d = disk();
    d.live = u64::MAX;
    assert_eq!(d.headroom(0), Err(Error::Overflow));
    let mut c = controller(config());
    d = disk();
    d.capacity = 272;
    c.observe_disk(0, d).unwrap();
    let t = c.reserve(0, request(1, 0, 16)).unwrap();
    assert_eq!(
        c.reserve_maintenance(0, 16, 1).unwrap_err(),
        Error::DiskFull
    );
    c.cancel(&t).unwrap();
    let m = c.reserve_maintenance(0, 32, 16).unwrap();
    let n = c.reserve_maintenance(0, 32, 16).unwrap();
    assert_eq!(c.reserve_maintenance(0, 1, 0).unwrap_err(), Error::Capacity);
    c.finish_maintenance(&m).unwrap();
    c.finish_maintenance(&n).unwrap();
    assert_eq!(c.finish_maintenance(&n), Err(Error::StaleTicket));
    assert_eq!(c.snapshot(), Snapshot::default());
    assert_eq!(
        c.reserve(1001, request(1, 0, 1)).unwrap_err(),
        Error::Deadline
    );
    let mut r = request(1, 0, 1);
    r.deadline = 2000;
    assert_eq!(c.reserve(1001, r).unwrap_err(), Error::StaleStats);
    assert_eq!(c.observe_disk(0, d), Err(Error::ClockRegression));
}
#[test]
fn arithmetic_failures_do_not_change_reservations() {
    let mut cfg = config();
    cfg.ingress = Usage {
        count: u64::MAX,
        bytes: u64::MAX,
    };
    cfg.connection = cfg.ingress;
    cfg.shard = cfg.ingress;
    cfg.storage = cfg.ingress;
    let mut c = controller(cfg);
    let r = Request {
        bytes: u64::MAX,
        disk_bytes: 0,
        ..request(1, 0, 1)
    };
    assert_eq!(c.reserve(0, r).unwrap_err(), Error::Stopped);
    assert_eq!(c.snapshot(), Snapshot::default());
    c.observe_shard(
        0,
        0,
        Pressure {
            active_bytes: 1,
            ..Pressure::default()
        },
    )
    .unwrap();
    assert_eq!(c.reserve(0, r).unwrap_err(), Error::Overflow);
    assert_eq!(c.snapshot(), Snapshot::default());
}
#[test]
fn service_and_source_rotation_bound_dispatch_starvation() {
    let mut q = ServiceQuota::new(3).unwrap();
    let cycle = [
        Service::Foreground,
        Service::Foreground,
        Service::Foreground,
        Service::Flush,
        Service::Compaction,
    ];
    for i in 0..100 {
        assert_eq!(q.next([true; 3]), Some(cycle[i % 5]));
    }
    assert_eq!(q.next([false; 3]), None);
    for _ in 0..10 {
        assert_eq!(q.next([true, false, false]), Some(Service::Foreground));
    }
    let mut huge = ServiceQuota::new(u32::MAX - 2).unwrap();
    assert_eq!(huge.next([false, false, true]), Some(Service::Compaction));
    let mut rotation = SourceRotation::default();
    let cycle = [
        Source::Connection,
        Source::Routed,
        Source::Completion,
        Source::Timer,
    ];
    for i in 0..100 {
        assert_eq!(rotation.next([true; 4]), Some(cycle[i % 4]));
    }
}
#[test]
fn turn_checks_observed_time_count_bytes_and_overrun() {
    let mut t = TurnBudget::new(
        100,
        10,
        Usage {
            count: 2,
            bytes: 16,
        },
    )
    .unwrap();
    t.charge(100, 8).unwrap();
    assert_eq!(t.charge(99, 1), Err(Error::ClockRegression));
    assert_eq!(t.charge(101, 9), Err(Error::Capacity));
    t.charge(102, 8).unwrap();
    assert_eq!(t.charge(103, 0), Err(Error::Capacity));
    let mut t = TurnBudget::new(
        100,
        10,
        Usage {
            count: 10,
            bytes: 100,
        },
    )
    .unwrap();
    t.charge(100, 1).unwrap();
    assert_eq!(t.elapsed(150).unwrap(), 50);
    assert_eq!(t.charge(150, 1), Err(Error::Capacity));
    assert_eq!(t.used().count, 1);
}

#[test]
fn deterministic_history_matches_independent_record_sum_oracle() {
    // Independent ledger recomputes every aggregate from active records, never from
    // controller deltas. Seed and full failure step are reproducible.
    let mut c = controller(config());
    let mut records: Vec<(Ticket, u64, usize, u64, bool)> = Vec::new();
    let mut seed = 0x21_u64;
    for step in 0..2000 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let action = (seed >> 32) % 4;
        if action == 0 || records.is_empty() {
            let connection = 1 + (seed % 2);
            let shard = ((seed >> 8) % 2) as usize;
            let bytes = 1 + (seed % 16);
            if let Ok(t) = c.reserve(0, request(connection, shard, bytes)) {
                records.push((t, connection, shard, bytes, false));
            }
        } else {
            let index = (seed as usize) % records.len();
            if action == 1 && !records[index].4 {
                c.begin(0, &records[index].0).unwrap();
                records[index].4 = true;
            } else if action == 2 && records[index].4 {
                assert_eq!(
                    c.cancel(&records[index].0).unwrap(),
                    Cancellation::Uncertain
                );
            } else {
                let (t, _, _, _, started) = records.swap_remove(index);
                if started {
                    c.finish(&t, Terminal::Durable).unwrap();
                } else {
                    c.cancel(&t).unwrap();
                }
            }
        }
        let expected = Usage {
            count: records.len() as u64,
            bytes: records.iter().map(|r| r.3).sum(),
        };
        assert_eq!(c.snapshot().ingress, expected, "step {step}");
        assert_eq!(c.snapshot().storage, expected, "step {step}");
        assert_eq!(
            c.snapshot().disk_reserved,
            expected.bytes * 2,
            "step {step}"
        );
        for connection in 1..=2 {
            let matching: Vec<_> = records.iter().filter(|r| r.1 == connection).collect();
            assert_eq!(
                c.connection_usage(connection).unwrap(),
                Usage {
                    count: matching.len() as u64,
                    bytes: matching.iter().map(|r| r.3).sum()
                },
                "step {step}"
            );
        }
        for shard in 0..2 {
            let matching: Vec<_> = records.iter().filter(|r| r.2 == shard).collect();
            assert_eq!(
                c.shard_usage(shard).unwrap(),
                Usage {
                    count: matching.len() as u64,
                    bytes: matching.iter().map(|r| r.3).sum()
                },
                "step {step}"
            );
        }
    }
}
