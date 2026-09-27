# Offline inspection, backup and restore

stratum-admin supports stopped-writer operations, not online backup. It acquires
the engine's permanent owner lock and refuses a live writer. Copy destinations
must be fresh; source files and partial failure output are retained. Never erase
an existing destination to retry.

## Native demo

Request /v1/shutdown or stop the combined launcher and confirm it exited. The
engine root is db inside the marked demo root:

    cargo run --locked --offline -p stratum-admin -- inspect "$PWD/scratch/my-demo/db"
    cargo run --locked --offline -p stratum-admin -- backup "$PWD/scratch/my-demo/db" "$PWD/scratch/my-backup"
    cargo run --locked --offline -p stratum-admin -- restore "$PWD/scratch/my-backup" "$PWD/scratch/my-restored-db"

Choose new paths on first run. The backup and restored engine directory are not
marked HTTP demo containers. Do not pass them blindly as --data-dir.
`tools/compat-check.py --rehearsal` covers adopting a restored engine under a
fresh marked demo container. Same-build restore
is not proof of future binary/format compatibility.

## Container demo

Use the same Compose project/port options as startup, then stop the writer:

    docker compose stop demo
    docker compose run --rm --no-deps --entrypoint stratum-admin demo inspect /data/demo/db
    docker compose run --rm --no-deps --entrypoint stratum-admin demo backup /data/demo/db /data/backup-001
    docker compose run --rm --no-deps --entrypoint stratum-admin demo restore /data/backup-001 /data/restored-db-001

No ports are published by these one-off commands. The stopped service and one-off
admin share the same named data volume and UID. Use fresh numbered destinations
if retrying. Never restart the service while admin is operating; lock refusal is
an additional defense, not a workflow substitute. /data/restored-db-001 is an
engine directory, not a marked demo root; the commands do not switch the service
to that copy. Follow the explicit compatibility rehearsal before adopting it.

A copy in the same Docker volume is a learning backup, not protection from volume
loss. For an export of an already completed backup while still stopped:

    mkdir -p scratch
    docker compose run --rm --no-deps --entrypoint tar demo -C /data -cf - backup-001 > scratch/backup-001.tar

The redirection creates/overwrites that host archive: choose a fresh filename.
Check command success and preserve the manifest for restore validation. Do not
archive a live database as a substitute for validated offline backup. The image
does not claim encryption, off-site redundancy or a disaster-recovery SLA.

## Failure and compatibility

Keep raw diagnostics, source/backup manifest, exact binary version and paths.
Incomplete outputs are not success. Do not copy around a lock failure, edit a
manifest to hide corruption or report corruption as absence. Use a new destination
and inspect the underlying error. See [troubleshooting](troubleshooting.md). No backup or
same-build rehearsal establishes OS-crash or physical power-loss qualification.
