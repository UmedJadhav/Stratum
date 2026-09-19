use stratum_admission::*;
pub fn config() -> Config {
    Config {
        ingress: Usage {
            count: 8,
            bytes: 128,
        },
        connection: Usage {
            count: 4,
            bytes: 64,
        },
        shard: Usage {
            count: 4,
            bytes: 64,
        },
        storage: Usage {
            count: 8,
            bytes: 128,
        },
        maintenance: Usage {
            count: 2,
            bytes: 64,
        },
        max_connections: 4,
        shards: 2,
        watermarks: [Watermark {
            recovery: 100,
            soft: 200,
            hard: 300,
        }; 5],
        slowdown_ticks: 3,
        max_stats_age: 1000,
    }
}
pub fn disk() -> DiskStats {
    DiskStats {
        capacity: 10_000,
        live: 100,
        pinned_obsolete: 20,
        retained_wal: 30,
        expected_outputs: 40,
        reserve: 50,
        complete: true,
    }
}
pub fn controller(config: Config) -> Controller {
    let shards = config.shards;
    let mut c = Controller::new(config).unwrap();
    c.open_connection(1).unwrap();
    c.open_connection(2).unwrap();
    c.observe_disk(0, disk()).unwrap();
    for s in 0..shards {
        c.observe_shard(s, 0, Pressure::default()).unwrap();
    }
    c
}
pub fn request(connection: u64, shard: usize, bytes: u64) -> Request {
    Request {
        connection,
        shard,
        bytes,
        disk_bytes: bytes * 2,
        deadline: 1000,
    }
}
