# Instrumented queue verification

Separate workspace: `cargo test --locked --manifest-path verification/queue/Cargo.toml -- --test-threads=1 --nocapture`.
The model includes the production queue source by path and replaces its private
platform adapter with Loom atomics, RwLock and tracked UnsafeCell, including payload
accesses and destruction. Production has no Loom dependency. Cargo.lock pins the
verification graph.

`python3 verification/queue/mutation-check.py` checks a missing-publication-order
negative control using an isolated temporary source copy under ignored scratch/.
It does not modify root workspace policy or membership.
