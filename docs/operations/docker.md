# Docker development and demo operations

The image runs the actual portable Rust demo plus built companion assets. It is
not a production server image. [Compose](../../compose.yaml) publishes only
127.0.0.1 on the host. The backend retains its private 127.0.0.1:7878 listener;
a Python standard-library gateway shares the container and forwards /v1 once.
The backend's Host/Origin/mutation-header rules remain intact. The gateway adds
latency, has a serial owner and bounded application bodies/outputs; it is not a
hardened public proxy or replacement for authentication/TLS.

## Build and run

    docker compose up --build --wait
    docker compose ps
    docker compose logs --tail=100 demo

Open http://127.0.0.1:5173, select Live engine and seed explicitly through
Walkthrough, or run the curl API commands in [README.md](../../README.md).
The image builds Rust 1.98.0, Node 26.13.0 and pnpm 11.19.0 with checked-in
lockfiles. Rust Cargo builds offline; images, rustup components, frontend
installation and Debian packages need network on first build. Versioned base tags
are not immutable digest pins; resolve/review digests for a release. No Docker
socket, host network, privileged mode or host source mount is needed by the demo.

## Configuration

| Setting | Default | Meaning |
|---|---|---|
| STRATUM_HTTP_PORT | 5173 | Host port and exact allowed browser origin |
| Compose project name | Checkout directory | Namespace for containers and volumes |
| Gateway port | 8080 inside container | Only published listener |
| Backend port | 7878 inside container | Private loopback; not published |
| Data mount | /data | Named persistent volume |
| Demo root | /data/demo | Marker plus db child |
| Runtime user | UID/GID 10001 | Unprivileged image user |

    STRATUM_HTTP_PORT=5187 docker compose -p stratum-lab up --build --wait

Use the same port/project options for subsequent stop/up/logs/run commands.
Changing project name changes the volume namespace; it does not migrate data.
An alternative instance with a new project and port is the safe way to start
fresh. The gateway expects the printed 127.0.0.1 URL, not localhost/LAN aliases.
The native adapter has its own loopback policy and default port 7878.

## Lifecycle and retained volume

    docker compose stop
    docker compose up --wait
    docker compose down

Stop sends SIGTERM to the gateway. It closes its public listener, requests backend
/v1/shutdown, waits for drain/join and reports failure if orderly shutdown is
unconfirmed. Compose allows 45 seconds. If storage does not finish, forced process
termination requires recovery and may leave uncertain operations. Never treat a
forced stop as a successful drained shutdown.

Down retains the named volume. Do not use down --volumes, volume prune or manual
file deletion on data you want to retain. Do not manually create /data/demo: the
backend exclusively creates/marks a new root, or validates an existing marked one.
Docker initializes a fresh volume from image /data ownership, so UID 10001 can
create the child. Existing bind mounts or foreign volumes may not have that
ownership; do not solve permissions by running the service privileged.

## Verify readiness and recovery

Health checks probe the actual backend readiness after recovery; a container
running is not automatically ready. Check both health and a real API request.
After a durable write, stop/up in the same project and compare exact value_hex.
The [native smoke tool](../../tools/container_test.py) checks gateway lifecycle,
header policy, exact bytes, reset isolation and reopen. Native smoke does not
prove Docker volume/port behavior; run the full Docker Compose stop/reopen check
or CI workflow separately.

## Rust development inside Docker

    docker compose --profile dev build dev
    docker compose --profile dev run --rm dev
    docker compose --profile dev run --rm dev cargo fmt --all -- --check
    docker compose --profile dev run --rm dev cargo clippy --workspace --all-targets --locked --offline -- -D warnings

The source mount is read-only; target and scratch use isolated named volumes.
Edit source with your host editor. The dev service has no network after image
build. It provides Rust, not Node or a fully provisioned external verification
workspace. Run native UI and Loom verification checks directly on the host.
Linux container success is not native AVX2, direct-I/O, io_uring, NVMe or
power-loss qualification.

## Image rebuilds and offline access

After source changes, rerun up --build --wait. Rebuild does not erase the volume.
Do not pull a guessed public Stratum image; none is promised. The image contains
only compiled binaries, built frontend, gateway, license and runtime packages.
The allowlist [dockerignore](../../.dockerignore) excludes scratch, historical
evidence, media, node_modules and build outputs from the build context.

For inspection/backups use [offline operations](backup-restore.md). The demo image
includes stratum-admin. Keep writer and inspector mutually exclusive; a backup
must not be copied from a live writer. See [Troubleshooting](troubleshooting.md).
