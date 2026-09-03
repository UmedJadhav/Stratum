//! Diagnostic demonstrations; no timing or oracle instrumentation in the library.
mod support;

use std::hint::black_box;
use std::time::Instant;
use stratum_storage::{Error, Store};
use support::{History, Operation, Outcome, SEED, execute, lab_limits, workload};

const REPETITIONS: usize = 3;

#[derive(Default)]
struct Metrics {
    attempts: [usize; 3], // PUT, GET, DELETE
    successes: [usize; 3],
    errors: [usize; 6],
    hits: usize,
    misses: usize,
    input_bytes: usize,
    output_bytes: usize,
    logical_high_water: usize,
    entry_high_water: usize,
    latency: [Vec<u128>; 3],
}

impl Metrics {
    fn new(count: usize) -> Self {
        Self {
            latency: std::array::from_fn(|_| Vec::with_capacity(count)),
            ..Self::default()
        }
    }

    fn record(&mut self, op: &Operation, result: &Outcome, elapsed: u128, store: &Store) {
        let index = match op {
            Operation::Put(_, _) => 0,
            Operation::Get(_) => 1,
            Operation::Delete(_) => 2,
        };
        self.attempts[index] += 1;
        self.input_bytes += op.key().len()
            + match op {
                Operation::Put(_, value) => value.len(),
                _ => 0,
            };
        self.latency[index].push(elapsed);
        let error = match result {
            Outcome::Mutation(Ok(_)) => {
                self.successes[index] += 1;
                None
            }
            Outcome::Read(Ok(value)) => {
                self.successes[index] += 1;
                if let Some(value) = value {
                    self.hits += 1;
                    self.output_bytes += value.len();
                } else {
                    self.misses += 1;
                }
                None
            }
            Outcome::Mutation(Err(e)) | Outcome::Read(Err(e)) => Some(e),
        };
        if let Some(error) = error {
            let index = match error {
                Error::KeyTooLarge { .. } => 0,
                Error::ValueTooLarge { .. } => 1,
                Error::EntryLimit { .. } => 2,
                Error::PayloadLimit { .. } => 3,
                Error::AccountingOverflow => 4,
                Error::SequenceExhausted => 5,
            };
            self.errors[index] += 1;
        }
        self.logical_high_water = self.logical_high_water.max(store.usage().payload_bytes);
        self.entry_high_water = self.entry_high_water.max(store.usage().entries);
    }

    fn print(&mut self, run: usize) {
        println!(
            "run={run} attempts_put={} attempts_get={} attempts_delete={} success_put={} success_get={} success_delete={}",
            self.attempts[0],
            self.attempts[1],
            self.attempts[2],
            self.successes[0],
            self.successes[1],
            self.successes[2]
        );
        println!(
            "run={run} error_key={} error_value={} error_entries={} error_payload={} error_arithmetic={} error_sequence={} hits={} misses={} input_bytes={} output_bytes={} logical_high_water={} entry_high_water={}",
            self.errors[0],
            self.errors[1],
            self.errors[2],
            self.errors[3],
            self.errors[4],
            self.errors[5],
            self.hits,
            self.misses,
            self.input_bytes,
            self.output_bytes,
            self.logical_high_water,
            self.entry_high_water
        );
        for (kind, values) in ["put", "get", "delete"].into_iter().zip(&mut self.latency) {
            values.sort_unstable();
            println!(
                "run={run} kind={kind} samples={} total_api_ns={} p50_ns={} p95_ns={} p99_ns={} max_ns={}",
                values.len(),
                values.iter().sum::<u128>(),
                percentile(values, 50),
                percentile(values, 95),
                percentile(values, 99),
                values.last().unwrap()
            );
        }
    }
}

fn percentile(sorted: &[u128], percent: usize) -> u128 {
    sorted[(sorted.len() * percent).div_ceil(100).saturating_sub(1)]
}

fn measured_history(operations: &[Operation], run: usize) -> Result<(), String> {
    // All setup and result capacity allocation precede the first timer.
    let mut store = Store::new(lab_limits());
    let mut metrics = Metrics::new(operations.len());
    let mut outcomes = Vec::with_capacity(operations.len());
    for operation in operations {
        let start = Instant::now();
        let outcome = black_box(execute(&mut store, black_box(operation)));
        let elapsed = start.elapsed().as_nanos();
        metrics.record(operation, &outcome, elapsed, &store);
        outcomes.push(outcome);
    }
    // Neither oracle execution nor result comparisons are inside a timed interval.
    let mut oracle = History::new(lab_limits());
    for (index, (operation, actual)) in operations.iter().zip(outcomes).enumerate() {
        if actual != oracle.apply(operation) {
            return Err(format!(
                "oracle mismatch at operation {index}; seed={SEED}; bytes withheld"
            ));
        }
    }
    oracle.verify(&store)?;
    metrics.print(run);
    println!(
        "run={run} oracle=pass sorted_state=pass final_sequence={} final_entries={} final_logical_bytes={}",
        store.last_sequence().as_u64(),
        store.usage().entries,
        store.usage().payload_bytes
    );
    Ok(())
}

fn measure(operations: &[Operation]) -> Result<(), String> {
    // Warm code and allocator with one full disposable pass, then reset the store.
    let mut warm = Store::new(lab_limits());
    for op in operations {
        black_box(execute(&mut warm, op));
    }
    drop(warm);
    let mut timer = Vec::with_capacity(10_000);
    for _ in 0..10_000 {
        let start = Instant::now();
        black_box(());
        timer.push(start.elapsed().as_nanos());
    }
    timer.sort_unstable();
    println!(
        "timer_empty_p50_ns={} timer_empty_p99_ns={} overhead_not_subtracted=true",
        percentile(&timer, 50),
        percentile(&timer, 99)
    );
    for run in 1..=REPETITIONS {
        measured_history(operations, run)?;
        let mut store = Store::new(lab_limits());
        // Preallocate result storage so every response can be checked after timing.
        let mut results = Vec::with_capacity(operations.len());
        let start = Instant::now();
        for op in operations {
            results.push(black_box(execute(&mut store, black_box(op))));
        }
        let elapsed = start.elapsed();
        let mut oracle = History::new(lab_limits());
        for (index, (op, result)) in operations.iter().zip(results).enumerate() {
            if result != oracle.apply(op) {
                return Err(format!("batch mismatch at {index}"));
            }
        }
        oracle.verify(&store)?;
        println!(
            "run={run} batch_elapsed_ns={} attempted_ops_per_second={:.0} batch_oracle=pass includes_result_push=true",
            elapsed.as_nanos(),
            operations.len() as f64 / elapsed.as_secs_f64()
        );
    }
    Ok(())
}

fn trace() -> Result<(), String> {
    let mut store = Store::new(lab_limits());
    println!("synthetic teaching fixture only: key=a");
    for value in [Some(b"1"), Some(b"2"), None, Some(b"3")] {
        let seq = match value {
            Some(v) => store.put(b"a", v),
            None => store.delete(b"a"),
        }
        .map_err(|e| e.to_string())?;
        let actual = store.get(b"a").map_err(|e| e.to_string())?;
        if actual != value.map(|v| v.to_vec()) {
            return Err("trace mismatch".into());
        }
        println!(
            "sequence={} get={actual:?} state={:?} logical_bytes={} entries={}",
            seq.as_u64(),
            store.iter().next().unwrap().1.state(),
            store.usage().payload_bytes,
            store.usage().entries
        );
    }
    println!("trace=pass volatile=true");
    Ok(())
}

fn main() -> Result<(), String> {
    let mode = std::env::args().nth(1).unwrap_or_else(|| "history".into());
    if std::env::args().len() > 2 {
        return Err("usage: storage-lab [history|measure|trace]".into());
    }
    println!("profile=adversarial-v1 seed={SEED} volatile=true diagnostic_only=true");
    println!(
        "limits={:?} logical_record_charge=16 allocations=unmeasured rss=unmeasured",
        lab_limits()
    );
    match mode.as_str() {
        "trace" => trace(),
        "history" => measured_history(&workload(SEED), 1),
        "measure" => measure(&workload(SEED)),
        _ => Err("usage: storage-lab [history|measure|trace]".into()),
    }
}
