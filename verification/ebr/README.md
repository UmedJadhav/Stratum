# Epoch-based reclamation verification

This separate Cargo workspace compiles crates/stratum-ebr/src/ebr.rs by path.
It replaces all algorithm atomics, the metadata mutex and payload cells with Loom
0.7.2. Value retains a ConstPtr for its whole lifetime; Node destruction enters
with_mut before running T::drop. This catches destruction overlapping a tracked
read. No separately transcribed EBR state machine is used.

Run from Stratum:

```sh
cargo test --locked --manifest-path verification/ebr/Cargo.toml -- --test-threads=1 --nocapture
python3 verification/ebr/mutation-check.py
```

Model bound: preemptions 2, branches 3000, max threads 5, no explicit permutation
or duration limit. Models cover concurrent pin/replace/two advancers/two readers,
forced paused reader across two bags/writer exit/slot reuse/pressure, and repeated
modulo rotation/forgotten guard/explicit shutdown. Forced adverse schedule has one
execution because synchronization deliberately fixes that trace; it is not evidence
of broad schedule exploration by itself. The independent concurrent model explores
2371 executions on the recorded toolchain. Native tests include compile-fail API
checks and larger stresses; Loom is not a substitute for those or an unsafe proof.

All synchronization affecting model decisions is instrumented. The host-only
execution counter reports completed runs and does not control the algorithm.
std Box allocation is real, not an allocator model; Loom does not generally track
dangling pointers. The tracked destructor/read pair specifically tests this
lifetime hazard; the proof must also cover the interval before acquiring ConstPtr.

Mutation copies source into a private disposable scratch workspace and disables
one old-pin advance veto. A failure-only panic hook exits the mutant test process
with 86, avoiding secondary unwinding failures from intentionally poisoned model
state. The driver requires that exit and the precise tracked-cell message; a build
failure or unrelated assertion is not accepted. Production source is untouched.
The mutant uses the same locked dependencies copied from this harness.
