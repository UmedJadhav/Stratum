# Stratum companion

A local React workspace for the actual Stratum durable key-value engine. This is
an educational PoC, with seven usable views and explicit storage operations. The
engine remains authoritative.

## Run the whole application

From the repository root, with Python 3.9+, Rust 1.98.0, Node.js >=22.12.0 and
pnpm 11.19.0 on PATH:

```sh
python3 tools/dev.py
```

The launcher builds the Rust backend, prepares the locked frontend dependencies,
starts both services and prints the UI URL, actual API port, data directory and
log directory. Open the printed `http://127.0.0.1:5173` URL. Use the exact printed
origin; switching to `localhost` can fail the configured origin check.

New runs use a unique private directory under `scratch/`. No data is deleted and
no keys are seeded automatically. Choose another UI port if necessary:

```sh
python3 tools/dev.py --ui-port 5187
```

To serve the production build locally with the same API proxy:

```sh
python3 tools/dev.py --mode preview
```

For explicit startup seeding, add `--seed`. This overwrites only the eight
reserved keys once; it is not required because the walkthrough has a seed action.
A first installation needs package registry access. There are no remote fonts,
cloud accounts or paid services; installed dependencies support local use.

Press Ctrl+C to stop owned services and retain data. Reuse the exact restart
command printed by the launcher. Its shape is:

```sh
python3 tools/dev.py --data-dir /absolute/retained-demo-root --mode dev --ui-port 5173
```

Replace the example path with the printed path. An existing unmarked directory,
even an empty one, is refused. Do not delete existing data to initialize a demo.

## Frontend-only development

```sh
pnpm --dir ui install --frozen-lockfile
pnpm --dir ui build
pnpm --dir ui dev
```

The default proxy target is `http://127.0.0.1:7878`. If starting the backend
manually, it needs a dedicated absolute data root and
`--allow-origin http://127.0.0.1:5173`. For a different API port, set
`STRATUM_API=http://127.0.0.1:PORT` when running the frontend. Dev and preview both
use a same-origin `/v1` proxy, change Host to the backend, and bind loopback with a
strict port. `pnpm --dir ui preview` serves the existing `dist` build; use the
combined launcher for the simplest reproducible setup. Static files alone do not
provide the required API proxy. Vite preview is a local demo path, not a production
hosting claim.

Dependencies are exact in `package.json` and resolved in `pnpm-lock.yaml`.
React/react-dom 19.3.0, Vite 8.3.2 and TypeScript 7.0.2 form the implementation
boundary; no component library, router or external service is required.

## A ten-minute learning path

1. **Overview:** confirm Connected. Read the sequence, active logical payload and
   current table inventory. Unavailable metrics are not zero.
2. **Walkthrough:** click **Seed 8 demo keys**. These are real writes to
   `demo/000`–`demo/007`. Observe the eight-key presence list; it is not a full scan.
3. Click **Read demo/000**, then **Edit / delete in explorer**. Write a value and
   explicitly read it back. Compare returned text and exact hex. An empty value
   is present data; deleting creates a tombstone and subsequent reads are missing.
4. Return to Walkthrough and **Flush first generation**. Read the actual result:
   `scheduled`, `completed`, and installation delta. Inspect Storage's tables.
5. **Write second version**, then **Flush second generation**. These are separate
   explicit actions. **Compact if needed** and read `demo/000` again: physical
   layout can change while the newer logical value remains visible.
6. Open **Activity** for actual bounded adapter observations, and **Internals**
   to select conceptual storage layers. The diagram does not trace a particular
   request, and event elapsed time is not WAL latency.
7. In Explorer, delete a selected key using its confirmation. Alternatively use
   **Reset demo keys…**, then **Confirm reset 8 keys**. Reset only tombstones the
   eight reserved keys; it preserves unrelated user keys and all database files.

Steps are independently callable, not a transaction. The displayed “last result”
is historical, not proof that a condition still holds. Seed/reset are sequential
and non-atomic: an error can leave an applied prefix. Reported `completed_keys`
survives the API error and appears in the visible result. A new explicit retry
would assign new sequences; the UI never retries mutations automatically.

## Recovery and offline administration

Write and read a recognizable value before restarting. Record its exact bytes
and sequence externally. The optional walkthrough capture keeps demo/000's value
and a previously observed engine sequence floor in memory. It is not persistent:
page reload, navigating through Overview/Explorer, or Vite reconnect-triggered
reload can discard it. Keep an external record for a reliable recovery exercise.

Use Ctrl+C in the launcher, or explicitly confirm **Shut down engine…**. The
shutdown API drains and exits the backend; the launcher then cleans up its owned
frontend. Run its printed retained-directory restart command without `--seed`,
reconnect, and read the same key. Compare bytes and ensure the current sequence is
at least the recorded floor. **Verify captured value** compares the in-memory
reference if it survived; it does not prove that a process restart occurred.
The browser cannot restart a process.

Stop the engine before running offline tools from the repository root:

```sh
cargo run -p stratum-admin -- inspect /absolute/retained-demo-root/db
cargo run -p stratum-admin -- backup /absolute/retained-demo-root/db /absolute/fresh-backup
cargo run -p stratum-admin -- restore /absolute/fresh-backup /absolute/fresh-database
```

These are examples requiring your real paths. Use fresh destinations; preserve
originals and partial outputs on failure. A restored raw database is not itself a
marked demo root. See [backup and restore](../docs/operations/backup-restore.md) for the admin workflow.
There is no online backup/restore endpoint in this companion.

## Read the code by layer

- `src/main.tsx`: mounts React StrictMode and imports the local stylesheet.
- `src/api.ts`: HTTP boundary, 12-second client timeout, explicit mutation header,
  text/hex encoding and byte limits, large integer preservation, typed snapshots
  and errors that retain partial-response data. Stopping a wait does not cancel
  engine work. Lost or malformed mutation replies have uncertain outcomes.
- `src/App.tsx`: shell/navigation, overview, explorer and shared request ownership.
  One lock prevents polling and foreground operations from overlapping in this
  page. Reconnect, write/read results and stale/offline state are explicit.
  A cancellable initial timer avoids StrictMode's first-mount abort race.
- `src/Companion.tsx`: walkthrough, Storage, Activity, Internals and optional
  recovery reference. Every action calls the shared command boundary. In Live engine mode, no fake
  engine, synthetic metrics or hidden mutation sequence is used.
- `src/style.css`: responsive rail/workspace, panels, forms, focus indicators and
  narrow-screen layouts; system fonts keep the UI local.
- `vite.config.ts`: loopback target validation and matching dev/preview proxies.

## Bounds and error semantics

Automatic refresh makes five sequential GETs every five seconds: health, stats,
capabilities, events and seed keys. That is five requests per cycle, approximately
one request/second at steady state. It does not imply measured low overhead.
Hidden tabs skip polling; an in-flight foreground operation skips the poll. A
failed refresh stops automatic polling until explicit reconnect or a successful
explicit action refresh. Actions and manual refresh add cycles beyond that rate.
These reads contribute to the adapter request/event counters.

Events replace the previous newest-128 array; no client event history grows.
At most 64 tables are rendered, while counts use the complete returned inventory;
the server response itself is not capped to 64 tables. Keys are at most 256 decoded
bytes and values 65,536 bytes, including empty. One result is retained per current
view; there is no persistent query history. Polling overhead and a telemetry
performance budget have **not been measured**.

Offline metrics are stale and labeled. Unready health disables mutations. A
rejection, failure, partial seed/reset, or unknown outcome is visible; no automatic
mutation retry follows it. On transport loss, cancellation or uncertainty, inspect
and read before another explicit attempt. The client deadline cannot stop storage
work already accepted by the service.

## Acceptance checklist and limits

Check desktop and narrow navigation, keyboard-only control access and focus,
UTF-8/hex and empty/missing behavior, confirmed delete/reset isolation, actual
maintenance no-op/work results, events/capabilities, offline/reconnect and retained
recovery. Label any injected partial/error/uncertain responses separately from
actual engine failures. A responsive screenshot is not an accessibility audit.

Unsupported through this adapter: arbitrary scans, replicated writes/failover controls, online
backup, Linux transport/shard telemetry, per-key paths, WAL byte/timing metrics,
RSS, disk headroom, cloud/auth/billing features. Production qualification and
Linux experiments remain separate.

## Admission snapshot in Storage

Storage's **Room for the next write** panel displays the optional
`stats.snapshot.admission` returned by the portable HTTP adapter. It shows the
reported mode and scope, logical request/byte reservations, reserved disk bytes,
directory allowance, inventory completeness and nullable reservation headroom.
It also shows rejected mutations, lost responses, uncertain results, storage calls
in flight, response-credit ownership and the last reported error. An older backend
without this additive field displays **Unavailable**; the UI does not infer zero
usage or an open mode. Null headroom also remains unavailable.

The allowance is logical file accounting, not filesystem free space or RSS.
Inventory is collected only when workers and pending jobs are absent. A serialized
stats snapshot is not a live trace; the last error can remain after pressure has
cleared. Explicit maintenance may restore admission, but is not a promise that the
next write will be admitted. Lost response credits can be released even though a
mutation's outcome remains unknown. Inspect/read before another explicit action;
there is no retry or synthetic overload control. This panel uses the existing stats
poll and makes no extra requests or production guarantee.

## Appearance

Use the visible **Theme** selector in the top bar: **System**, **Light** or **Dark**.
System is the default and follows OS appearance changes while selected. A choice
is stored locally as `stratum-theme`; no preference is sent to the backend. If
storage is blocked, the selected theme still works for this tab and the control
shows “This tab only”; reload falls back to the available preference/system.
A small pre-render script applies the saved/system theme before React to avoid a
light flash. Dark styling covers all seven views, pending placeholders, admission,
errors, forms and diagrams. Surfaces change immediately rather than sweeping
through a large transition; reduced-motion behavior remains respected.

## Read-only Replication view

Replication inspects actual configured replicated loopback processes. Explorer
continues to use the independent single-node HTTP database; changing views never
switches its data path. The initial six views remain unchanged. The new view shows
each member's role, known leader, term, commit index, consensus apply index, durable
application checkpoint and pending messages. Decimal strings remain exact. Missing
peers have unavailable observations, not zero counters or a healthy follower role.
No lag/quorum/lease/health score is inferred from the independent samples.

For the complete native scenario (which cleans up its own children), run:

```sh
python3 tools/replicated-demo.py
```

For a cluster that stays running while the browser inspects it, follow the manual
commands in [the setup guide](public/replication-guide.html), start members 0/1/2 on ports
39000/39001/39002 with cluster ID 9986 and independent consensus/application roots.
Then start the HTTP/UI launcher with the matching observation configuration:

```sh
python3 tools/dev.py --replica-cluster 9986 --replica-peers 127.0.0.1:39000,127.0.0.1:39001,127.0.0.1:39002
```

The launcher configures observation only; it does not start or elect peer processes.
The browser links to a locally served [setup guide](public/replication-guide.html).
Both flags are required together; members map in address order. The printed restart
command preserves the configuration. No flags means unconfigured (`peers:[]`),
not an unavailable or zero-progress cluster. An older HTTP endpoint returning404
shows unsupported distinctly. No lifecycle/election/mutation action is in the UI.

One extra GET `/v1/replication` is made on view entry when the shared request slot
is free, and during the existing five-second/manual refresh while that view is
visible. A busy slot defers it to the current refresh or next cycle. It adds no
peer-probe latency to subsequent refreshes of other views. A probe already sent
can complete after navigation; no concurrent browser request bypasses the lock.
Hidden tabs skip probes. Up to three fixed peer observations and one last-known
snapshot are retained, with a loading skeleton only before the first result.
Endpoint errors preserve last-known data with stale labels and do not set the
single-node connection offline. All-unavailable peers can still be a successful
HTTP observation request; this is not a statement of cluster health.

The adapter performs up to three bounded concurrent status probes per GET; its
server-side frame bounds are separate from client rendering bounds. Fixed members,
manual election and a single host remain explicit learning limitations.

## Synthetic demo — no backend needed

Open `/?mode=demo` or choose **Data source → Synthetic demo** in the top bar.
The same seven views now read one coherent browser-only model. No demo endpoint
uses fetch, no live database is read or mutated, and a live failure never silently
falls back to synthetic data. Switching mode aborts obsolete reads and remounts the
workspace to clear visible results, notices, snapshots and peer observations.
The selector is disabled while work is outstanding, including live mutations.

For a static, backend-free build from the repository root:

```sh
pnpm --dir ui install --frozen-lockfile
pnpm --dir ui build
python3 -m http.server 5190 --bind 127.0.0.1 --directory ui/dist
```

Open `http://127.0.0.1:5190/?mode=demo`. This deliberately has no API proxy. Selecting
Live engine on that server will show unavailable; use `tools/dev.py` for live work.

The initial seed20261004 produces a small shop: carts, orders, shipments, inventory,
catalog, sessions, feature flags and analytics, with binary and empty-key samples.
It pre-rolls36 deterministic workload steps through the same model and drains its
initial maintenance, then pauses. Charts therefore contain varied seeded history,
not decorative random series. **Run workload**, **Pause workload** and **Step +1
second** control model time. A tick runs approximately every1.2 wall-clock seconds
while visible and unlocked; no timer work runs in hidden tabs or Live mode.

Use the **Scenario** selector for a shop day, flash sale, quiet hours, slow storage,
a slow follower, lost quorum, next-write lost ACK, or crash/replay. Scenario changes
retain data and peer state; use **Reset simulation…** with the same seed to reproduce
an identical start. That full reset clears the synthetic workspace. Browser reload
also starts afresh; the model is not persisted. The theme preference remains local.

### Explore the model

- **Overview:** select chart series for writes/reads/deletes, active memory, L0,
  queued maintenance, modeled latency, pre-apply rejection, cache hits/misses and
  peer lag. Scrub exact samples with keyboard arrows; Latest resumes following.
- **Explorer:** filter the synthetic catalog, load a key, then Read key. Edit text
  or hex, including empty/binary values. Writes and deletes change model state and
  append chart observations even while paused. Unknown keys remain missing.
- **Walkthrough:** seed/read/update/two flushes/compact/reset operate on the model.
  Reserved reset only tombstones demo/000–007. Use the recovery laboratory to stop,
  restart, crash/replay or latch readiness failure; no terminal is needed.
- **Storage:** flushes install modeled physical records; compaction reconciles
  versions and retains tombstones. Slow storage builds a two-job queue and can
  reject before application. Drain model queue or explicit maintenance relieves it.
- **Activity:** adapter counters count UI/API calls only; workload counts appear in
  charts. Bounded events identify synthetic writes, maintenance, faults and controls.
- **Internals:** model-specific explanations expose WAL record count, physical
  versions and the modeled16-key LRU cache. No invented RSS/hardware measurement.
- **Replication:** synthetic peer traffic is independent of Explorer writes. Stop,
  slow, recover and manually elect peers. Without two available members or an
  elected leader, modeled replica commit stops. Steps advance bounded catch-up.

A lost-ACK scenario applies the next explicit key mutation once then returns
Indeterminate; read the key before another attempt. A pressure rejection before
application preserves sequence/data. Partial seed/reset keeps a completed prefix.
The synthetic WAL is just browser memory: crash/replay teaches the invariant but
is not evidence of Rust/fsync/power-loss correctness.

Bounds:256 retained keys including tombstones,2MiB logical data,64KiB per value,
256B keys,2 maintenance jobs,12 tables /8MiB modeled physical data,16 cache entries,
128 events,128 rolling cost samples,120 chart samples, one timer. Manual flushes
at capacity trigger logged synthetic safety consolidation; charts distinguish
logical latest data from retained physical versions. Costs are deterministic rules
based on bytes, table search/cache and queued/slow storage, not benchmarks.

## Projected scale and capacity edge cases

Synthetic demo includes **Think in millions. Inspect a small sample.** Its capacity
presets model1M–100M keys while keeping the representative Explorer catalog bounded
at256 keys. The projected universe is a fixed-size arithmetic description, not
millions of stored records. Sample WAL sequences/table IDs remain distinct from
projected traffic totals and replica indexes; neither is a real-engine benchmark.

Choose **1M · steady**, **100M · write storm**, **100M · cold reads**, **Storage
limit** or **Follower backlog**. A preset resets only the aggregate ledger, advances
20 actual model seconds, then pauses. It retains sample keys and peer availability.
Use Run/Step afterward; full simulation reset reproduces the original seeded model.

Open **Scale controls & recovery** to set projected key population, average record
size, request rate, sustained/burst pattern, hot-key skew, cache budget, storage
allowance and compaction service budget. Config changes keep debt and totals; they
do not silently discard backlog. Useful exercises:

1. **Write storm:** offered writes exceed the bounded compaction debt allowance.
   Inspect Projected write rejections /compaction debt chart series and Storage's
   admission state. Sample writes also reject before changing sequence/data while
   the aggregate gate is over its pressure watermark.
2. **Recover pressure:** lower target rate (zero offers a drain-only interval),
   increase modeled service, then Step; or **Service backlog ×5** without adding
   new traffic. This services five explicit quanta without advancing the displayed
   tick. It also drains the small sample queue. Restart alone does not add capacity.
3. **Storage limit:** projected base data exceeds the configured allowance's95%
   admission ceiling. Compaction can reclaim obsolete versions but cannot erase
   that base population. Increase allowance or reduce projected keys/record size.
4. **Cold reads:** expand the projected dataset, lower skew and cache budget.
   Compare projected misses and response-cost series. The projected arithmetic
   cache is separate from the small Explorer's16-key LRU model.
5. **Follower backlog:** a slow peer's500-index apply budget falls behind the
   separate projected replica stream. Replication shows both the projected ledger
   and the existing small-stream cards, explicitly distinguished. Normalize/recover
   peers and Step. Stop two peers or the leader: projected commit halts until quorum
   and a manually selected available leader return. No automatic election/sharding.

### Finite capacity equations

One advanced model second offers `rate × phase multiplier` requests:65% reads and
35% writes. Burst-cycle multipliers are2,1,0.2,0 over20 ticks; maximum1,000,000 offered
requests per tick. The workload iterates only over a small representative sample,
not that aggregate count. Admission is the lesser of proposed writes, remaining
256MiB debt capacity divided by record-bytes × amplification, and remaining
storage reserve divided by record bytes. Amplification is an illustrative4–8 work
units per byte derived from skew. Above85% debt or95% storage occupancy, sample
writes are also gated. These are teaching constants, not measured engine limits.

Each admitted aggregate update adds one obsolete version's bytes and corresponding
compaction debt. Service reclaims the same integer proportion of obsolete bytes;
fully serviced debt leaves only the projected base universe. The footprint is
`projected keys × record bytes + obsolete bytes`, never actual filesystem usage.
Read hit ratio depends on cache budget versus a hot1% and cold99% working set,
weighted by configured skew and deterministic warm-up. Response cost combines a
hit/miss coefficient with queue fraction and write/service ratio; it is not timing.

The independent projected replica stream proposes15% of offered traffic. Two
available members plus an available manually selected leader permit commit.
Normal/slow apply budgets are50,000/500 indexes per model second. These equations
illustrate lag and availability; they do not implement or verify Raft semantics.

Cumulative counts/indexes use exact BigInt and serialize as decimal strings.
`total offered = total reads + total admitted writes + total rejected writes`.
Byte/count per-step arithmetic stays inside safe integer ranges. Chart geometry
uses floating-point coordinates, while selected projected backlog indexes display
exact decimal values. Aggregate state is constant-size scalar configuration/counters
plus the already bounded120-point history: scaling keys never scales allocations.

New capacity fixtures verify deterministic conservation, pressure and recovery,
cache effects, unavailable leader/quorum, exact >2^53 counters, input validation,
100M projected-key bounds and zero fetches. Existing
sample/live behavior stays available; **Return to sample-only mode** disables the
aggregate gate while retaining its ledger until the next preset/full reset.
