//! Parent persists ACKs externally and kills this child without destructors.
use std::io::{self, Write};
use stratum_engine::{Engine, Options};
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
    let mut e = Engine::open(
        &args[1],
        Options {
            flush_entries: 8,
            ..Default::default()
        },
    )
    .unwrap();
    for round in 0..3u8 {
        for key in 0..8u8 {
            let (seq, value) =
                if round == 2 && (key == 0 || args.get(3).is_some_and(|mode| mode == "empty")) {
                    (e.delete(&[key]).unwrap(), "delete".to_string())
                } else {
                    (e.put(&[key], &[round]).unwrap(), round.to_string())
                };
            println!("ACK {key} {value} {seq}");
            io::stdout().flush().unwrap();
        }
        e.flush().unwrap();
    }
    let selected = e.table_info().iter().map(|t| t.id).collect::<Vec<_>>();
    e.compact_selected_observed(&selected, |stage| pause(&format!("{stage:?}"), &args[2]))
        .unwrap();
    pause("BeforeCleanup", &args[2]);
    e.cleanup().unwrap();
    pause("Cleaned", &args[2]);
}
