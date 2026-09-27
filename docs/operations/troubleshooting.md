# Troubleshooting

Preserve logs and data before investigating. Do not delete a directory, prune a
volume, kill unrelated listeners, weaken checks, or retry uncertain writes to
make a demo look healthy.

| Symptom | Check | Safe next action |
|---|---|---|
| docker not found / daemon unavailable | docker version; Docker app/daemon state | Install/start Docker; native setup is an alternative |
| Compose lacks --wait | docker compose version | Upgrade or start detached and explicitly check readiness |
| Image/package download fails | Build log, registry/proxy/network | Fix network and rerun build; do not relax pins/lockfiles |
| Port is occupied | Compose error, existing local listener | Select STRATUM_HTTP_PORT=5187; preserve unrelated process |
| Gateway returns 403 | Exact Host/Origin and X-Stratum-Demo header | Use printed 127.0.0.1 URL and explicit mutation header |
| Root is unmarked or has unknown files | Startup log and selected root | Choose a fresh child or correct previously marked root; never erase unknown contents |
| Permission denied in volume | Mount type and UID/GID 10001 ownership | Use fresh named volume; resolve operator-owned permissions without privileged mode |
| Writer lock refused | Running demo/admin/peer processes | Confirm owning writer has stopped; never remove lock to bypass ownership |
| Health live but not ready | health readiness_reason, stats, backend log | Preserve state and investigate latched storage/maintenance failure; recover before writes |
| HTTP 503 / Rejected | admission and inventory fields | Run supported maintenance if safe; reject does not mean enlarge limits blindly |
| Timeout, 502, Indeterminate or failed send | Exact attempted operation and logs | Outcome may be durable; stop/recover/inspect, no automatic retry |
| 404 on GET | Exact decoded key bytes | Missing differs from empty; keys list covers only eight demo keys |
| Compact says not scheduled | Policy and table state | Inspect actual scheduling/installation; do not infer failure or installation |
| Linux capability unavailable | Actual operation probe and environment | Keep portable fallback; container/kernel string is not proof |
| Rust version mismatch | rustc --version and toolchain file | Install 1.98.0; do not weaken the pin |

## Collect a useful report

    docker compose ps
    docker compose logs --tail=200 demo
    curl --fail-with-body http://127.0.0.1:5173/v1/health
    curl --fail-with-body http://127.0.0.1:5173/v1/capabilities
    curl --fail-with-body http://127.0.0.1:5173/v1/stats

Substitute the actual configured port/project. For native runs retain printed
Data and log paths. Include source revision/dirty state, compiler/runtime versions,
OS/architecture, filesystem, exact commands and hex inputs, expected versus actual
outcome, and minimal reproduction. Redact secrets and user data. Do not post
private database files.

## Limits that are not bugs

Synthetic scale results are modeled, not benchmarks. Explorer lists only reserved
keys; the HTTP API is not a general scan/SQL/transaction service. Replication
labs do not enable automatic failover or replicated Explorer writes. Session
counters reset on restart while data and sequences recover. Logical usage is not
RSS or free disk. Offline backup is not online backup.
