# Stratum

An MIT-licensed Rust LSM storage engine built from first principles, paired with a durable local key-value HTTP service and a React diagnostic companion.

Follow a key from memory through checked bytes, WAL sync, immutable tables, catalog publication, compaction and recovery. Separate laboratories explore concurrency, Linux I/O and replication. The default demo runs the actual buffered storage engine, not a mock database.

**Status: learning project / local proof of concept, version 0.1.0.** Not a production-qualified database, managed service or CNCF-affiliated project. APIs and formats are experimental; do not store irreplaceable data.

[Docker operations](docs/operations/docker.md) · [Backup & restore](docs/operations/backup-restore.md) · [Troubleshooting](docs/operations/troubleshooting.md) · [License](LICENSE)

## Why Stratum?

- Run acknowledged writes and recover exact bytes after restarting.
- Inspect actual sequences, table inventory, maintenance outcomes and bounded observations in a seven-view companion.
- Verify invariants using simple implementations, deterministic independent oracles, and minimized failure tests.
- Study advanced components without assuming they are integrated into every request path. Rust runtime dependencies are std/core/alloc and owned workspace crates only; frontend and verification dependencies have separate boundaries.

## Quickstart with Docker

Install Docker Engine or Docker Desktop with Compose v2 and start its daemon. Open a terminal in your checkout. No host Rust, Node, pnpm, cloud account or credentials are required. Obtain the checkout from the repository URL where you found this README; no public upstream URL or prebuilt image registry is assumed.

```sh
docker compose up --build --wait
```

Open **http://127.0.0.1:5173**, select **Live engine**, then **Walkthrough** to explicitly seed eight example keys. A new database starts empty. The same URL proxies the actual API:

```sh
curl --fail-with-body http://127.0.0.1:5173/v1/health
curl --fail-with-body -X PUT -H 'X-Stratum-Demo: 1' --data-binary 'hello durable world' http://127.0.0.1:5173/v1/kv/68656c6c6f
curl --fail-with-body http://127.0.0.1:5173/v1/kv/68656c6c6f
docker compose stop
docker compose up --wait
curl --fail-with-body http://127.0.0.1:5173/v1/kv/68656c6c6f
```

The hex key is UTF-8 `hello`. Successful PUT returns `durable: true` and a sequence. GET returns `value_hex`; compare the exact bytes after reopening. Flush changes placement, not the durability of an earlier acknowledged write.

Data lives in the project's named `stratum-data` volume under `/data/demo/db`. `docker compose down` retains it. **Do not use `down --volumes` or volume pruning on data you want to keep.** The image runs as UID 10001, publishes only host loopback, and keeps the Rust listener on private container loopback. This is a local demo boundary, not authentication or TLS.

First build needs internet for images and frontend packages. See [Docker operations](docs/operations/docker.md) for tested scope and limitations.

## Run natively

Install Rust **1.98.0**, Python **3.9+**, Node **26.13.0** (frontend supports 22.12+), and pnpm **11.19.0**:

```sh
python3 tools/dev.py
```

Open the printed URL and retain the printed **Data** path. Ctrl-C drains owned processes. Reopen using `python3 tools/dev.py --data-dir /absolute/printed/path`. Use `--mode preview` for built assets.

The native shop showcase runs with `python3 tools/showcase.py` and performs actual independent key updates, not transactions. The synthetic demo mode is an isolated browser model: its latency, throughput and replica state are not engine measurements. Docker serves the companion and single-node engine, not the native shop process or three-peer cluster.

## What works today?

| Workflow | Entry point | Boundary |
|---|---|---|
| Durable point PUT / GET / DELETE | HTTP, Explorer | Real buffered WAL and restart recovery |
| Flush / policy compaction | Walkthrough, Storage, HTTP | Actual tables and catalog publication |
| State and activity | Overview, Activity, Internals | Bounded observations; diagram is educational |
| Inspect / backup / restore | Offline `stratum-admin` | Stop writer first; fresh destinations |
| Admission under pressure | HTTP, admission example | Logical reservations, not RSS or disk-free estimates |
| Fixed-leader replication | `stratum-replica` | Separate lab, no follower promotion |
| Elections and quorum commit | `stratum-consensus` | Separate three-member Raft lab |
| Committed history to real storage | `stratum-replicated` | Separate durable peers; manual elections |
| Linux I/O, AVX2, queues, EBR, skiplist | Workspace crates | Independent components with targeted test harnesses |

Default HTTP does not support general scans, online backup, transactions, replicated writes, automatic failover, remote deployment, authentication, TLS or per-stage tracing. `/v1/keys` covers only `demo/000`–`demo/007`; `/v1/reset` tombstones only those keys. Seed/reset are sequential and may partially complete.

## Architecture

```text
Browser / curl
  -> local gateway (Docker) or Vite proxy (native)
  -> serialized HTTP Demo owner
  -> admission + Background coordinator
  -> foreground: buffered WAL append -> sync -> memory publication -> ACK
  -> maintenance workers: build table -> foreground catalog publication
```

Safe default reads are buffered. Direct WAL, mmap, io_uring, multishot receive, sharded transports, concurrent skiplist and EBR are not implicitly enabled. A lost response may hide a committed write: never automatically retry mutations; recover and inspect first.

## Operations and verification

- [Docker operations](docs/operations/docker.md): container build, lifecycle, volumes, and readiness checks.
- [Backup and restore](docs/operations/backup-restore.md): offline inspection, copy, and restore with `stratum-admin`.
- [Troubleshooting](docs/operations/troubleshooting.md): common failure modes, diagnostics, and limits.

```sh
cargo run --locked --offline -p stratum-storage --example storage-lab -- trace
cargo run --locked --offline -p stratum-storage --example storage-lab -- history
```

The history checks 10,000 operations with seed 424242.

## License

[MIT](LICENSE), copyright 2026 Umed Jadhav. Frontend dependencies and external verification crates retain their respective licenses.
