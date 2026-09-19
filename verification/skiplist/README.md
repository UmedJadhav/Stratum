# Skiplist verification workspace

`src/lib.rs` imports production `skiplist.rs` directly. The platform adapter uses
Loom atomic pointers/counters, Arc and tracked UnsafeCell for initialization and
payload reads. Production has no dependency on Loom. The lock pins Loom 0.7.2 and
all transitive packages. Native layout and Loom's larger instrumented layout are distinct;
capacity fixtures calculate their local charge instead of assuming native sizes.

Run cargo +1.98.0 test --locked --offline --manifest-path
verification/skiplist/Cargo.toml -- --nocapture from the Stratum root. Four models
cover publication overlap, competing versions with partial towers, conflicting
internal keys/refund, and concurrent tiny-budget admission. Bound: 2 preemptions,
2000 branches, no explicit permutation cap. Allocator failures and arbitrary long
histories are outside the model. Native tests exercise larger histories and
forced real CAS collisions separately.

Run python3 verification/skiplist/tools/negative.py to weaken only the actual
source's link-publication CAS in a disposable copy. The script requires Loom's
causality violation and then requires unchanged production source to pass.
A yield before the overlap read is essential to the fixture; joining first would
accidentally establish the happens-before relation the mutant is meant to lack.
