//! Child protocol: parent persists ACK lines outside the database, then kills at PAUSE.
use std::io::{self, Write};
use stratum_engine::{Engine, Options, Stage};
fn pause(name: &str, target: &str) {
    if name == target {
        println!("PAUSE {name}");
        io::stdout().flush().unwrap();
        loop {
            std::thread::park();
        }
    }
}
fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mut engine = Engine::open_observed(
        &args[1],
        Options {
            flush_entries: 4,
            ..Options::default()
        },
        |name| pause(name, &args[2]),
    )
    .unwrap();
    if engine.stage() == Stage::Frozen {
        engine.flush().unwrap();
    }
    for i in 0..3u8 {
        let seq = engine.put(&[i], &[i + 10]).unwrap();
        println!("ACK {i} {} {seq}", i + 10);
        io::stdout().flush().unwrap();
    }
    loop {
        let stage = engine.flush_step().unwrap();
        pause(&format!("{stage:?}"), &args[2]);
        if stage == Stage::Retired {
            break;
        }
    }
}
