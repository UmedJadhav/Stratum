# Stratum Architecture

This document describes how Stratum is structured, how data moves through the engine, which invariants must hold across every change, and where to start when contributing to the codebase.

## Design Principles & Invariants

Every subsystem in Stratum is built around a small set of non-negotiable invariants:

1. **Single sequence authority:** One foreground owner assigns strictly monotonic nonzero `u64` sequences for every mutation. Wire message IDs, Raft indexes, and client timestamps never substitute for storage sequences.
2. **Write-ahead durability before publication:** A durable write follows the strict order `admission -> WAL append -> sync_all -> memory publication -> ACK`. If a failure occurs after submission, the writer is poisoned and must be dropped and recovered before serving further mutations.
3. **Catalog is the sole file authority:** On-disk SSTables become visible only when installed via an atomic catalog edit. Orphaned or partially written files left behind by a crash are never trusted or promoted.
4. **Tombstone and version preservation:** `None` (tombstone) is distinct from `Some(&[])` (empty value) and from key absence. Compaction must never drop a tombstone while an older version of the same key may still exist in an unselected level or active WAL.
5. **Corruption is fatal, never absence:** CRC32C checksum mismatches, truncated headers, invalid lengths, or out-of-order sequences return typed errors; they never silently degrade into `NotFound` or an empty database.
6. **Exclusive ownership on disk:** A permanent `OWNER` lock file guards every database root across normal operation, recovery, compaction, and offline `stratum-admin` commands. Startup never deletes existing data to initialize a root.
7. **Zero third-party Rust runtime dependencies:** All 25 production crates depend solely on `std`/`core`/`alloc` and sibling workspace crates. Verification tools (`loom`) live in isolated workspaces under `verification/`.

---

## System Topology

```mermaid
flowchart TB
    subgraph Core["Core Storage Layer (Safe Rust)"]
        FMT[stratum-format<br/>v1 Records & CRC32C]
        STO[stratum-storage<br/>Bounded Volatile Memtable]
        WAL[stratum-wal<br/>Buffered WAL & Recovery]
        BLM[stratum-bloom<br/>Split-Block Bloom + AVX2]
        TBL[stratum-table<br/>Immutable SSTables]
        CMP[stratum-compaction<br/>Streaming K-Way Merge]
        ENG[stratum-engine<br/>Layered LSM & Catalog]
    end

    subgraph Runtime["Coordination, Admission & Admin"]
        QUE[stratum-queue<br/>Bounded MPMC]
        ADM[stratum-admission<br/>Logical Reservations]
        BG[stratum-background<br/>Foreground + Maintenance Pool]
        ADMN[stratum-admin<br/>Offline Inspect/Backup/Restore]
    end

    subgraph Surface["Service & UI"]
        DEMO[stratum-demo<br/>Loopback HTTP /v1]
        UI[ui/<br/>React Companion]
    end

    FMT --> STO
    FMT --> WAL
    FMT --> BLM
    STO --> WAL
    BLM --> TBL
    FMT --> TBL
    TBL --> CMP
    WAL --> ENG
    TBL --> ENG
    CMP --> ENG
    ENG --> BG
    QUE --> BG
    ADM --> DEMO
    BG --> DEMO
    DEMO --> UI
    FMT --> ADMN
    TBL --> ADMN
```

---

## Write Path & Background Maintenance

In the default durable stack (`stratum-demo` -> `stratum-background` -> `stratum-engine`), one foreground owner serializes admission, sequence assignment, WAL appends, and catalog installation, while bounded worker threads build immutable SSTables off the foreground path.

```mermaid
sequenceDiagram
    participant C as Client / HTTP
    participant A as stratum-admission
    participant F as Foreground Owner<br/>(stratum-background)
    participant W as Buffered WAL<br/>(stratum-wal)
    participant M as Memtables<br/>(Active + Frozen)
    participant Q as Bounded MPMC<br/>(stratum-queue)
    participant B as Worker Thread
    participant Cat as Catalog<br/>(stratum-engine)

    C->>A: PUT / DELETE (key, value)
    A-->>C: 503 Rejected (if over logical budget)
    A->>F: Admit reservation
    F->>W: Append CRC32C record + sync_all()
    alt I/O or sync failure
        W-->>F: Error (writer poisoned)
        F-->>C: Indeterminate / 500 (recover before retry)
    else Durable
        F->>M: Publish (key, seq, value/tombstone)
        F-->>C: 200 OK { durable: true, sequence }
    end

    opt Active memtable reaches flush threshold
        F->>M: Freeze active memtable (max 1 frozen + 1 active)
        F->>Q: Enqueue FlushJob
        Q->>B: Dequeue FlushJob
        B->>B: Write & fsync immutable SSTable
        B->>F: Return built table metadata
        F->>Cat: Atomic catalog edit + retire old WAL
    end
```

### Memory & Overload Bounds

- At most **one active** and **one frozen** memtable exist at any time.
- `stratum-admission` tracks logical request, byte, table, and disk reservations before a write touches the WAL. If background workers fall behind and the frozen slot or queue is full, new writes are rejected cleanly (`HTTP 503`) without mutating sequence numbers or state.
- Logical admission accounting is deterministic and portable; it is intentionally distinct from OS RSS or filesystem free-space estimates.

---

## Read Path & Precedence

Point lookups (`GET`) resolve the newest version of a key by checking layers from newest to oldest:

```mermaid
flowchart LR
    K[GET key] --> Act[1. Active Memtable] -->|miss| Frz[2. Frozen Memtable]
    Frz -->|miss| L0[3. L0 SSTables<br/>Newest -> Oldest]
    L0 -->|Bloom + Sparse Index miss| Ln[4. Lower-Level SSTables<br/>Non-overlapping Key Ranges]
    Ln -->|miss| NF[NotFound]
    Act -->|tombstone| NF
    Frz -->|tombstone| NF
    L0 -->|tombstone| NF
    Ln -->|tombstone| NF
```

- **Active and frozen memtables** (`stratum-storage`): in-memory ordered maps keyed by exact byte slices with explicit versioned tombstones.
- **SSTables** (`stratum-table` + `stratum-bloom`): each table is immutable, carries a split-block Bloom filter (scalar oracle by default; optional runtime-dispatched AVX2), a sparse block index, and CRC32C-checked blocks. Safe default opens use buffered ordinary file I/O; opt-in `mmap` reads live in `stratum-mmap` and `stratum-engine::mapped`.
- **Compaction** (`stratum-compaction`): streaming k-way merge using a min-heap ordered by `(key ASC, sequence DESC)`. On any read/write error the stream fuses so a truncated output can never be installed.

---

## Recovery & On-Disk Layout

A Stratum engine directory is guarded by a permanent `OWNER` lock file acquired before reading or writing any state:

```text
<db-root>/
├── OWNER              # Permanent exclusive writer/admin lock
├── catalog-*          # Versioned catalog snapshots/edits (sole file authority)
├── wal-*.log          # Append-only CRC32C-framed write-ahead logs
└── sst-*.sst          # Immutable sorted string tables with Bloom filters
```

When `stratum-demo` manages a root, it places a marker file in `<demo-root>/` and opens the engine inside `<demo-root>/db/` so unmarked or unrelated directories are never overwritten.

During startup recovery:
1. Acquire `OWNER` lock (refuse if held by another process).
2. Load and validate the latest durable catalog revision.
3. Open and validate every referenced SSTable.
4. Replay WAL segments strictly above the catalog's sequence floor; detect and reject any corrupted complete record, and handle incomplete tail bytes according to WAL tail policy.
5. Never delete unknown files or silently reset on error.

Offline administration (`stratum-admin`) acquires the same `OWNER` lock to run `inspect`, `backup` (quiesced catalog-consistent copy to a fresh destination), and `restore`.

---

## Replication & Consensus Stack

Replication is deliberately decoupled from the single-node HTTP service so consensus, transport, and durable storage application can be tested deterministically:

```mermaid
flowchart LR
    subgraph Deterministic["Deterministic Labs"]
        R1[stratum-replica<br/>Fixed-Leader Ordered Log] 
        R2[stratum-consensus<br/>3-Node Raft State Machine<br/>No Sockets / No Threads]
    end

    subgraph Process["Multi-Process Durable Cluster"]
        R2 --> R3[stratum-replicated<br/>TCP Peers + Durable Checkpoint<br/>+ Stratum LSM Engine per Node]
        DEMO[stratum-demo] -.->|Read-only GET /v1/replication| R3
    end
```

- **`stratum-replica`**: Minimal fixed-leader replication lab with a deterministic `SimulatedTransport` (loss, duplication, reordering) plus loopback process binaries (`replica-node`, `replica-client`).
- **`stratum-consensus`**: Deterministic 3-node Raft implementation with caller-driven time and message delivery. Messages depending on term/vote/log changes are emitted only after `Storage::save` succeeds.
- **`stratum-replicated`**: Runs three independent OS processes (`replicated-node`), each with its own consensus root and Stratum LSM application root. Elections are triggered manually via `replicated-client`; `stratum-demo` can observe peers read-only via `/v1/replication`.

---

## Workspace Crate Map

### Core Storage & Engine
| Crate | Key Modules / Entry Points | Role |
|---|---|---|
| `stratum-format` | `src/lib.rs`, `examples/codec-corpus.rs` | Pure v1 record codec, CRC32C checksums, canonical key ordering |
| `stratum-storage` | `src/lib.rs`, `examples/storage-lab.rs` | Bounded volatile memtable with explicit tombstones and 10k-op history oracle |
| `stratum-wal` | `src/lib.rs`, `src/bin/restart-harness.rs` | Buffered OS page-cache WAL, crash recovery, process-kill tests |
| `stratum-bloom` | `src/lib.rs`, `src/probe.rs`, `src/simd.rs` | Split-block Bloom filter with scalar oracle and checked AVX2 dispatch |
| `stratum-table` | `src/writer.rs`, `src/reader.rs`, `src/format.rs` | Immutable SSTable writer/reader with sparse index and block checksums |
| `stratum-compaction` | `src/lib.rs`, `examples/merge.rs` | Streaming latest-version k-way merge with fused error handling |
| `stratum-engine` | `src/lib.rs`, `src/catalog.rs`, `src/compaction.rs`, `src/mapped.rs` | Layered LSM engine, catalog v1/v2 authority, crash/measure binaries |

### Runtime, Admission, Service & Admin
| Crate | Key Modules / Entry Points | Role |
|---|---|---|
| `stratum-admission` | `src/lib.rs`, `examples/real_overload.rs` | Owner-serialized logical reservations and maintenance policy |
| `stratum-background` | `src/lib.rs`, `src/pool.rs`, `src/bin/bg-crash.rs` | Foreground coordinator + bounded maintenance worker pool |
| `stratum-admin` | `src/main.rs`, `src/catalog.rs`, `src/manifest.rs` | Offline `inspect`, `backup`, and `restore` CLI |
| `stratum-demo` | `src/main.rs`, `src/service.rs`, `src/http.rs`, `src/replication.rs` | Serialized loopback HTTP `/v1` service and peer observer |
| `ui/` | `src/Companion.tsx`, `src/api.ts`, `src/demo/` | React 19 + TypeScript diagnostic companion (Live engine + Synthetic mode) |

### Replication, Networking & Sharding
| Crate | Key Modules / Entry Points | Role |
|---|---|---|
| `stratum-replica` | `src/lib.rs`, `src/journal.rs`, `src/process.rs` | Fixed-leader ordered replication simulator and loopback binaries |
| `stratum-consensus` | `src/lib.rs`, `src/storage.rs` | Deterministic 3-node Raft consensus state machine |
| `stratum-replicated` | `src/lib.rs`, `src/process.rs`, `src/bin/replicated-node.rs` | Durable Raft-to-LSM application and multi-process cluster binaries |
| `stratum-protocol` | `src/lib.rs` | Bounded versioned binary TCP frame codec |
| `stratum-shard` | `src/routing.rs`, `src/durable.rs`, `src/deferred.rs` | Fixed-shard key routing with per-connection credit bounds |
| `stratum-net` | `src/epoll.rs`, `src/uring.rs`, `src/multishot.rs`, `src/sharded.rs` | Portable blocking and Linux `epoll`/`io_uring`/sharded TCP servers |
| `stratum-load` | `src/lib.rs`, `src/bin/load-client.rs` | Fixed-schedule validating TCP load generator |

### Low-Level I/O, Concurrency & Environment Labs
| Crate | Key Modules / Entry Points | Role |
|---|---|---|
| `stratum-direct-wal` | `src/aligned.rs`, `src/file.rs`, `src/format.rs` | Aligned group WAL with Linux `O_DIRECT` support |
| `stratum-mmap` | `src/mapping.rs`, `src/table.rs` | Owner-bound read-only `mmap` SSTable reader |
| `stratum-uring` | `src/abi.rs`, `src/linux.rs`, `src/multishot.rs`, `src/buffers.rs` | Single-owner Linux `io_uring` submission/completion & multishot buffer rings |
| `stratum-queue` | `src/queue.rs`, `src/baseline.rs` | Bounded per-slot-sequence MPMC queue + mutex baseline |
| `stratum-ebr` | `src/ebr.rs` | Bounded single-pointer epoch-based reclamation |
| `stratum-skiplist` | `src/skiplist.rs`, `src/single.rs` | Insert-only versioned atomic skiplist + single-threaded oracle |
| `stratum-lab` | `src/main.rs`, `fixtures/lab-workload.conf` | Host capability and environment probe CLI |

---

## `unsafe` Code Boundaries

The workspace root sets `unsafe_code = "forbid"` in `Cargo.toml`. Safe storage, format, catalog, compaction, replication, and HTTP crates never use `unsafe`. Where OS FFI, hardware intrinsics, or raw-pointer concurrency are required, `unsafe` is isolated to specific audited modules:

| Module | Purpose | Verification / Oracle |
|---|---|---|
| `stratum-bloom/src/simd.rs` | Runtime-dispatched AVX2 Bloom probing | Retained scalar oracle + identical byte format |
| `stratum-direct-wal/src/{aligned,file}.rs` | Aligned buffers & Linux `O_DIRECT` FFI | Alignment discovery, crash & recovery tests |
| `stratum-mmap/src/mapping.rs` & `stratum-engine/src/mapped.rs` | `mmap`/`munmap` & opt-in mapped open | Checked ranges, immutable-file owner lifetime, buffered oracle |
| `stratum-queue/src/queue.rs` | Bounded lock-free MPMC slots | `verification/queue` Loom harness + mutation check |
| `stratum-ebr/src/ebr.rs` | Epoch-based pointer reclamation | `verification/ebr` Loom harness + mutation check |
| `stratum-skiplist/src/skiplist.rs` | Atomic-link skiplist nodes | `verification/skiplist` Loom harness + single-threaded oracle |
| `stratum-net/src/{epoll.rs,sharded/platform.rs}` | Linux `epoll` & `sched_setaffinity` FFI | ABI checks, explicit FD ownership, blocking baseline |
| `stratum-uring/src/{linux,multishot}.rs` | Linux `io_uring` syscalls & provided buffers | Ownership tokens, cancellation & unregister-before-free proofs |

Any new `unsafe` block must document its owner, alignment/lifetime invariants, error/cancellation behavior, and destruction condition before merging.

---

## Developer Guide & Contributing

### Local Environment

- **Rust:** `1.98.0` (automatically selected via `rust-toolchain.toml`).
- **Frontend:** Node `22.12+` and `pnpm 11.19.0` (in `ui/`).
- **Tools:** Python `3.9+` for helper scripts under `tools/`.

### Verification Workflow

Run these checks before opening a pull request:

```sh
# 1. Formatting and strict Clippy lints
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked --offline -- -D warnings

# 2. Full workspace unit, integration, crash, and doc tests
cargo test --workspace --all-targets --locked --offline
cargo test --workspace --doc --locked --offline

# 3. Frontend boundary tests and TypeScript/Vite build
pnpm --dir ui test:api
pnpm --dir ui build

# 4. Gateway smoke test, format compatibility, and docs link check
python3 tools/container_test.py
python3 tools/compat-formats.py
python3 tools/docs-check.py
```

If you modify `stratum-queue`, `stratum-ebr`, or `stratum-skiplist`, also run its Loom harness and negative mutation check under `verification/<crate>/`.

### Guidelines for Contributors

- **Keep APIs narrow and deterministic:** Prefer small, explicit state machines and deterministic seeded tests over timing-sensitive sleeps.
- **Preserve the dependency boundary:** Do not add third-party crates to workspace `Cargo.toml` manifests.
- **Keep scratch data isolated:** All temporary test databases and generated artifacts belong in unique directories under ignored `scratch/`.
- **Distinguish portable vs. native Linux evidence:** Passing macOS tests validate portable logic, not Linux `O_DIRECT`, `epoll`, `io_uring`, AVX2, or physical power-loss behavior.
- **Never weaken failure semantics:** Corruption must remain fatal, writer locks must remain exclusive, and uncertain mutations must never be silently retried.
