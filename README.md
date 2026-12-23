# Stratum

**A first-principles Rust LSM storage engine with zero third-party runtime dependencies, explicit durability contracts, and a live diagnostic companion.**

[Architecture](ARCHITECTURE.md) · [Docker Operations](docs/operations/docker.md) · [Backup & Restore](docs/operations/backup-restore.md) · [Troubleshooting](docs/operations/troubleshooting.md) · [License](LICENSE)

---

> **Status:** Experimental / systems engineering proof of concept (`v0.1.0`). APIs and on-disk formats are subject to change; do not store irreplaceable data.

## Problem Statement & Why Stratum Exists

Production storage engines routinely hide their hardest invariants behind layers of caching, background threads, and framework abstractions. When something fails—a partial WAL write during a crash, a tombstone dropped too early during compaction, a split sequence authority between memory and disk, silent bit corruption treated as a missing key, or a lost network acknowledgment—the exact boundary that broke is difficult to isolate, reproduce, or prove.

Stratum was built from scratch in Rust to make every storage-engine boundary **explicit, bounded, and verifiable**:

- **Zero third-party Rust runtime dependencies:** Every production crate depends strictly on `std`/`core`/`alloc` and internal workspace crates. Every byte on disk, checksum, frame header, lock, and state transition is owned in-tree.
- **Honest durability and failure semantics:** A write is acknowledged only after WAL append, `sync_all`, and memory publication complete in order. A write failure poisons the writer until explicit recovery; a lost response is treated as indeterminate (never blindly retried); corruption is always fatal and never reported as absence.
- **Strict memory and `unsafe` discipline:** The workspace enforces `#![forbid(unsafe_code)]` by default. Hardware- and OS-specific optimizations (AVX2 Bloom probing, `mmap`, `O_DIRECT` WAL, `epoll`, `io_uring`, lock-free queues, skiplist, and epoch-based reclamation) live in narrowly audited, opt-in crates with independent scalar/blocking oracles and Loom concurrency harnesses.
- **Inspectable end-to-end:** The default HTTP service (`stratum-demo`) and React companion (`ui/`) run against the real buffered LSM engine—not a mock—so you can trace keys from active memory through WAL sync, SSTable flush, catalog publication, compaction, restart recovery, and offline backup.

## High-Level Overview

```mermaid
flowchart LR
    subgraph Clients
        UI[React Companion UI] -->|HTTP /v1| Proxy[Gateway / Vite Proxy]
        CLI[curl / HTTP Client] -->|HTTP /v1| Proxy
    end

    subgraph Service["Single-Node Durable Service"]
        Proxy --> Demo[stratum-demo<br/>Serialized HTTP Owner]
        Demo --> Adm[stratum-admission<br/>Logical Reservations]
        Demo --> BG[stratum-background<br/>Foreground Coordinator]
        BG -->|1. Append & fsync| WAL[stratum-wal<br/>Buffered WAL]
        BG -->|2. Publish| Mem[stratum-storage<br/>Active + Frozen Memtables]
        BG -->|3. Enqueue jobs| Q[stratum-queue<br/>Bounded MPMC]
        Q --> Workers[Maintenance Workers]
        Workers -->|Flush / Merge| Comp[stratum-compaction<br/>Streaming K-Way Merge]
        Comp --> SST[stratum-table + stratum-bloom<br/>Immutable SSTables]
        Workers -->|4. Install version| Cat[stratum-engine<br/>Catalog Authority & OWNER Lock]
    end

    subgraph Offline["Offline Operations"]
        Admin[stratum-admin] -.->|Exclusive OWNER Lock| Cat
    end

    subgraph Replicated["Separate Replication Stack"]
        Raft[stratum-consensus<br/>Deterministic 3-Node Raft] --> Rep[stratum-replicated<br/>Durable Raft -> LSM Applier]
        Demo -.->|Read-only /v1/replication| Rep
    end
```

For a deep dive into write/read paths, on-disk formats, catalog authority, unsafe boundaries, and how all 25 crates fit together, see [ARCHITECTURE.md](ARCHITECTURE.md).

## Diagnostic Companion UI

Stratum ships with a live React diagnostic companion (`ui/`) backed directly by the buffered Rust LSM engine (plus an isolated browser-only Synthetic mode for teaching and capacity modeling).

### Engine Overview
Inspect connection readiness, the active sequence number, logical payload accounting, and on-disk SSTable inventory:

![Stratum Engine Overview](docs/assets/ui-overview.png)

### Key Explorer
Perform exact-byte point lookups, writes, and tombstones with both UTF-8 and raw hexadecimal inspection:

![Stratum Key Explorer](docs/assets/ui-explorer.png)

### Storage & Maintenance
Trigger explicit memtable flushes and policy compaction while monitoring logical memory charges and maintenance counters:

![Stratum Storage and Maintenance](docs/assets/ui-storage.png)

### Storage Internals
Explore the storage layer contracts, reported API capabilities, and explicit observability boundaries:

![Stratum Storage Internals](docs/assets/ui-internals.png)

## Quickstart

### Option 1: Docker Compose (Recommended)

Requires Docker Engine or Docker Desktop with Compose v2. No host Rust, Node, or pnpm installation is needed.

```sh
docker compose up --build --wait
```

Open **http://127.0.0.1:5173**, select **Live engine**, and use **Walkthrough** to seed example keys. You can also verify durability across a container restart directly over HTTP:

```sh
# 1. Check readiness
curl --fail-with-body http://127.0.0.1:5173/v1/health

# 2. Durable PUT (hex key 68656c6c6f = "hello")
curl --fail-with-body -X PUT -H 'X-Stratum-Demo: 1' \
  --data-binary 'hello durable world' \
  http://127.0.0.1:5173/v1/kv/68656c6c6f

# 3. Stop and restart the container, then read the exact bytes back
docker compose stop
docker compose up --wait
curl --fail-with-body http://127.0.0.1:5173/v1/kv/68656c6c6f
```

Data is persisted in the named `stratum-data` volume under `/data/demo/db`. `docker compose down` preserves it; avoid `down --volumes` if you want to retain state. See [Docker Operations](docs/operations/docker.md) for configuration, ports, and lifecycle details.

### Option 2: Run Natively

**Prerequisites:** Rust `1.98.0` (pinned in [rust-toolchain.toml](rust-toolchain.toml)), Python `3.9+`, Node `22.12+` (`26.13.0` tested), and pnpm `11.19.0`.

```sh
# Start the Rust HTTP engine + React diagnostic companion
python3 tools/dev.py
```

The launcher prints the local URL and the database **Data** directory. Press `Ctrl-C` to drain and stop cleanly. To reopen the same database later:

```sh
python3 tools/dev.py --data-dir /absolute/printed/path
```

Additional native entry points:

```sh
# Interactive shop workload backed by real independent key updates
python3 tools/showcase.py

# Three-process Raft cluster applying committed entries to independent Stratum engines
python3 tools/replicated-demo.py

# Deterministic 10,000-operation storage history oracle (seed 424242)
cargo run --locked --offline -p stratum-storage --example storage-lab -- history
```

## Workspace Overview

Stratum is organized as a 25-crate Cargo workspace so each subsystem can be studied, tested, and verified in isolation:

| Layer | Crates | Responsibility |
|---|---|---|
| **Core Storage & Formats** | `stratum-format`, `stratum-storage`, `stratum-wal`, `stratum-table`, `stratum-bloom`, `stratum-compaction`, `stratum-engine` | CRC32C record codec, versioned memtable, buffered WAL & recovery, immutable SSTables, split-block Bloom filters, streaming k-way merge, catalog authority |
| **Background & Admission** | `stratum-background`, `stratum-admission`, `stratum-admin` | Foreground/worker coordinator, logical memory/disk/queue reservations, offline `inspect` / `backup` / `restore` CLI |
| **Service & Companion** | `stratum-demo`, `ui/` | Serialized HTTP `/v1` adapter and 7-view React diagnostic UI (live engine + isolated synthetic simulator) |
| **Replication & Consensus** | `stratum-replica`, `stratum-consensus`, `stratum-replicated` | Fixed-leader replication lab, deterministic 3-node Raft, durable Raft-to-LSM application with peer observation |
| **Networking & Sharding** | `stratum-protocol`, `stratum-net`, `stratum-shard`, `stratum-load` | Versioned TCP frames, blocking/epoll/`io_uring` transports, fixed-shard routing, validating load generator |
| **Low-Level I/O & Concurrency Labs** | `stratum-direct-wal`, `stratum-mmap`, `stratum-uring`, `stratum-queue`, `stratum-ebr`, `stratum-skiplist`, `stratum-lab` | Aligned `O_DIRECT` group WAL, owner-bound `mmap` reader, Linux `io_uring` single-shot/multishot, bounded MPMC queue, EBR, atomic skiplist, environment probes |

## HTTP API Summary

Mutations require the explicit `X-Stratum-Demo: 1` header and bind strictly to loopback.

| Endpoint | Method | Description |
|---|---|---|
| `/v1/health` | `GET` | Liveness and readiness state (including latched storage errors) |
| `/v1/capabilities` | `GET` | Reported backend feature and boundary metadata |
| `/v1/stats` | `GET` | Sequences, memtable/table inventory, admission reservations, counters |
| `/v1/events` | `GET` | Bounded ring buffer of recent engine and maintenance events |
| `/v1/keys` | `GET` | Current state of the eight reserved demo keys (`demo/000`–`demo/007`) |
| `/v1/kv/{key_hex}` | `GET` / `PUT` / `DELETE` | Exact-byte point lookup, durable put, or durable tombstone |
| `/v1/seed`, `/v1/reset` | `POST` | Sequentially populate or tombstone the reserved demo keys |
| `/v1/flush`, `/v1/compact` | `POST` | Trigger explicit memtable flush or policy compaction |
| `/v1/replication` | `GET` | Read-only status snapshot of configured external `stratum-replicated` peers |
| `/v1/shutdown` | `POST` | Orderly drain and shutdown of the HTTP owner and background workers |

## Building, Testing & Verification

```sh
# Format, lint, and run the full Rust workspace test suite (offline)
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked --offline -- -D warnings
cargo test --workspace --all-targets --locked --offline
cargo test --workspace --doc --locked --offline

# Frontend API boundary tests and production build
pnpm --dir ui test:api
pnpm --dir ui build

# Container gateway smoke test, format compatibility, and documentation links
python3 tools/container_test.py
python3 tools/compat-formats.py
python3 tools/docs-check.py
```

Separate Loom model-checking workspaces (outside the production dependency graph) verify concurrent data structures:

```sh
cargo test --locked --manifest-path verification/queue/Cargo.toml -- --test-threads=1
cargo test --locked --manifest-path verification/ebr/Cargo.toml -- --test-threads=1
cargo test --locked --manifest-path verification/skiplist/Cargo.toml -- --test-threads=1
```

## Operations & Scope Boundaries

- [Docker Operations](docs/operations/docker.md): container build, volume retention, and readiness checks.
- [Backup & Restore](docs/operations/backup-restore.md): offline `stratum-admin` workflows (writer must be stopped first).
- [Troubleshooting](docs/operations/troubleshooting.md): diagnosing lock conflicts, HTTP 503 backpressure, and uncertain writes.

**Explicit non-goals of the default HTTP service:** range scans, SQL, multi-key transactions, online backup, automatic failover, authentication, TLS, and remote public exposure. Safe default reads and writes use buffered OS I/O; Linux-specific features (`O_DIRECT`, `epoll`, `io_uring`, AVX2) are opt-in and require native Linux qualification.

## License

MIT License — Copyright (c) 2026 Umed Jadhav. See [LICENSE](LICENSE). Frontend packages and external Loom verification harnesses retain their respective licenses.
