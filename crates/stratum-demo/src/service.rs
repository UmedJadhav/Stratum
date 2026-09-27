use crate::admission::{self, Admission};
use crate::http::{MAX_BODY, Request, Response, json};
use std::{
    collections::VecDeque,
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::Path,
    time::Instant,
};
use stratum_admission::Terminal;
use stratum_background::{Background, Error as B, Options};
use stratum_engine::Error as E;
use stratum_protocol::Status;
use stratum_wal::Error as W;
const MARKER: &[u8] = b"STRATUM-DEMO-v1\n";
const MAX_KEY: usize = 256;
const EVENT_LIMIT: usize = 128;
const OPS: [&str; 12] = [
    "health",
    "capabilities",
    "stats",
    "events",
    "keys",
    "get",
    "put",
    "delete",
    "flush",
    "compact",
    "demo_control",
    "replication",
];

#[derive(Default, Clone, Copy)]
struct Count {
    requests: u64,
    succeeded: u64,
    not_found: u64,
    rejected: u64,
    failed: u64,
}
struct Event {
    id: u64,
    elapsed_ms: u128,
    kind: &'static str,
    detail: String,
}
/// Owns the real durable engine and bounded adapter telemetry. Never shared.
pub struct Demo {
    engine: Option<Background>,
    replication: Option<crate::ReplicationConfig>,
    admission: Admission,
    request_deadline: Instant,
    start: Instant,
    events: VecDeque<Event>,
    next_event: u64,
    counts: [Count; 12],
    degraded: Option<String>,
    stopping: bool,
    http_rejections: u64,
    reply_failures: u64,
    put_bytes: u64,
    read_bytes: u64,
}
impl Demo {
    /// Open only a new or correctly marked dedicated absolute root; no deletion.
    pub fn open(root: &Path) -> Result<Self, Box<dyn std::error::Error>> {
        if !root.is_absolute()
            || root
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            return Err("data directory must be absolute without parent traversal".into());
        }
        match fs::create_dir(root) {
            Ok(()) => {
                let mut marker = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(root.join("STRATUM-DEMO"))?;
                marker.write_all(MARKER)?;
                marker.sync_all()?;
                File::open(root)?.sync_all()?;
                if let Some(parent) = root.parent() {
                    File::open(parent)?.sync_all()?;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                if !fs::symlink_metadata(root)?.file_type().is_dir() {
                    return Err("demo root must be a real directory".into());
                }
                let marker = root.join("STRATUM-DEMO");
                if !fs::symlink_metadata(&marker)?.file_type().is_file() {
                    return Err("demo marker must be a regular file".into());
                }
                let mut contents = Vec::new();
                File::open(marker)?.take(64).read_to_end(&mut contents)?;
                if contents != MARKER {
                    return Err("existing root is not a marked Stratum demo".into());
                }
                for entry in fs::read_dir(root)? {
                    let name = entry?.file_name();
                    if name != "STRATUM-DEMO" && name != "db" {
                        return Err("unknown content in demo root".into());
                    }
                }
            }
            Err(e) => return Err(e.into()),
        }
        let db = root.join("db");
        match fs::symlink_metadata(&db) {
            Ok(meta) if !meta.file_type().is_dir() => {
                return Err("db must be a real directory".into());
            }
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
        let mut options = Options::default();
        options.engine.memory.max_key_bytes = MAX_KEY;
        options.engine.memory.max_value_bytes = MAX_BODY;
        options.engine.flush_entries = 32;
        options.engine.compaction.l0_trigger = 2;
        options.engine.table.max_file_bytes = admission::OUTPUT_CAP;
        options.engine.compaction.max_output_bytes = admission::OUTPUT_CAP;
        options.engine.compaction.max_disk_bytes = admission::DIRECTORY_ALLOWANCE;
        let engine = Background::open(&db, options)?;
        let admission = Admission::new(db, admission::config())?;
        let mut demo = Self {
            engine: Some(engine),
            replication: None,
            admission,
            request_deadline: Instant::now(),
            start: Instant::now(),
            events: VecDeque::with_capacity(EVENT_LIMIT),
            next_event: 1,
            counts: [Count::default(); 12],
            degraded: None,
            stopping: false,
            http_rejections: 0,
            reply_failures: 0,
            put_bytes: 0,
            read_bytes: 0,
        };
        demo.event(
            "recovery_complete",
            "safe buffered engine opened; previous WAL/catalog recovery returned successfully"
                .into(),
        );
        Ok(demo)
    }
    /// Attach validated startup-only read-only peer targets.
    pub fn with_replication(mut self, config: Option<crate::ReplicationConfig>) -> Self {
        self.replication = config;
        self
    }
    fn engine(&mut self) -> &mut Background {
        self.engine
            .as_mut()
            .expect("engine exists until terminal shutdown response")
    }
    fn event(&mut self, kind: &'static str, detail: String) {
        if self.events.len() == EVENT_LIMIT {
            self.events.pop_front();
        }
        self.events.push_back(Event {
            id: self.next_event,
            elapsed_ms: self.start.elapsed().as_millis(),
            kind,
            detail,
        });
        self.next_event = self.next_event.saturating_add(1);
    }
    pub(crate) fn http_rejection(&mut self) {
        self.http_rejections = self.http_rejections.saturating_add(1);
    }
    pub(crate) fn reply_failure(&mut self) {
        self.reply_failures = self.reply_failures.saturating_add(1);
    }
    pub(crate) fn response_finished(&mut self, delivered: bool) -> io::Result<()> {
        self.admission
            .response_finished(delivered)
            .map_err(io::Error::other)
    }
    pub(crate) fn stopped(&self) -> bool {
        self.stopping
    }
    fn inspect_maintenance(&mut self) {
        let before = self.engine().stats().installed;
        self.engine().poll();
        let after = self.engine().stats().installed;
        if after > before {
            self.event(
                "table_install_observed",
                format!(
                    "{} durable table installations observed during poll",
                    after - before
                ),
            );
        }
        self.capture_failures();
    }
    fn capture_failures(&mut self) {
        let failures = self.engine().take_failures();
        if !failures.is_empty() {
            let reason = format!(
                "{} background maintenance failure(s); reopen required",
                failures.len()
            );
            self.event("maintenance_failure", reason.clone());
            self.degraded = Some(reason);
        }
    }
    pub(crate) fn handle(&mut self, request: Request) -> Response {
        self.request_deadline = request.deadline;
        self.inspect_maintenance();
        let index = op(&request);
        self.counts[index].requests = self.counts[index].requests.saturating_add(1);
        self.event("ingress", format!("validated {} request", OPS[index]));
        let response = self.route(request);
        let count = &mut self.counts[index];
        match response.code {
            200 => count.succeeded = count.succeeded.saturating_add(1),
            404 => count.not_found = count.not_found.saturating_add(1),
            400..=499 | 503 => count.rejected = count.rejected.saturating_add(1),
            _ => count.failed = count.failed.saturating_add(1),
        }
        response
    }
    fn route(&mut self, r: Request) -> Response {
        let expected = if r.path.starts_with("/v1/kv/") {
            None
        } else {
            match r.path.as_str() {
                "/v1/replication" | "/v1/health" | "/v1/capabilities" | "/v1/stats"
                | "/v1/events" | "/v1/keys" => Some("GET"),
                "/v1/seed" | "/v1/reset" | "/v1/flush" | "/v1/compact" | "/v1/shutdown" => {
                    Some("POST")
                }
                _ => return Response::error(404, "UnknownCommand", "unknown API path"),
            }
        };
        if expected.is_some_and(|m| m != r.method)
            || (expected.is_none() && !matches!(r.method.as_str(), "GET" | "PUT" | "DELETE"))
        {
            return Response::error(405, "UnknownCommand", "method not allowed for this path");
        }
        if r.method != "GET" && r.path != "/v1/shutdown" && self.degraded.is_some() {
            return Response::error(
                503,
                "Rejected",
                "storage degraded; reopen before mutations or maintenance",
            );
        }
        if let Some(encoded) = r.path.strip_prefix("/v1/kv/") {
            let key = match unhex(encoded) {
                Some(key) => key,
                None => {
                    return Response::error(
                        400,
                        "Rejected",
                        "key must be even hex, maximum 256 bytes",
                    );
                }
            };
            return match r.method.as_str() {
                "GET" => match self.engine().get(&key) {
                    Ok(Some(value)) => {
                        self.read_bytes = self.read_bytes.saturating_add(value.len() as u64);
                        Response::ok(format!(
                            "\"key_hex\":{},\"value_hex\":{},\"value_bytes\":{}",
                            json(encoded),
                            json(&hex(&value)),
                            value.len()
                        ))
                    }
                    Ok(None) => Response::error(404, "NotFound", "key absent"),
                    Err(e) => self.storage_error(e, false),
                },
                "PUT" => self.mutate(&key, Some(&r.body)),
                "DELETE" => self.mutate(&key, None),
                _ => unreachable!(),
            };
        }
        match r.path.as_str() {
            "/v1/health" => {
                let ready = self.degraded.is_none();
                let reason = self
                    .degraded
                    .as_deref()
                    .map(json)
                    .unwrap_or_else(|| "null".into());
                let mut response = Response::ok(format!(
                    "\"live\":true,\"ready\":{ready},\"readiness_reason\":{reason}"
                ));
                if !ready {
                    response.code = 503;
                }
                response
            }
            "/v1/capabilities" => Response::ok(format!(
                "\"api_version\":1,\"service_version\":{},\"mode\":\"portable_serialized_background\",\"durability\":\"synced_wal\",\"max_key_bytes\":256,\"max_value_bytes\":65536,\"max_header_bytes\":8192,\"event_capacity\":128,\"flush_entries\":32,\"compaction_l0_trigger\":2,\"explorer_scope\":\"seed_keys_only\",\"supported\":[\"replication_observation\",\"get\",\"put\",\"delete\",\"flush\",\"compact_if_needed\",\"seed\",\"reset_seed_keys\",\"shutdown\"],\"unsupported\":[\"full_scan\",\"replication_mutations\",\"backup\",\"linux_shard_telemetry\",\"per_stage_tracing\"],\"build_id\":null,\"build_id_reason\":\"no build revision injected\"",
                json(env!("CARGO_PKG_VERSION"))
            )),
            "/v1/replication" => crate::replication::observe(self.replication.as_ref()),
            "/v1/stats" => Response::ok(format!("\"snapshot\":{}", self.snapshot())),
            "/v1/events" => {
                let entries = self
                    .events
                    .iter()
                    .map(|e| {
                        format!(
                            "{{\"id\":{},\"elapsed_ms\":{},\"kind\":{},\"detail\":{}}}",
                            e.id,
                            e.elapsed_ms,
                            json(e.kind),
                            json(&e.detail)
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(",");
                Response::ok(format!(
                    "\"scope\":\"session_adapter_observations\",\"capacity\":128,\"next_id\":{},\"events\":[{entries}]",
                    self.next_event
                ))
            }
            "/v1/keys" => {
                let mut keys = Vec::new();
                for n in 0..8 {
                    let key = seed_key(n);
                    match self.engine().get(key.as_bytes()) {
                        Ok(value) => keys.push(format!(
                            "{{\"key_hex\":{},\"label\":{},\"present\":{},\"value_bytes\":{}}}",
                            json(&hex(key.as_bytes())),
                            json(&key),
                            value.is_some(),
                            value
                                .as_ref()
                                .map(|v| v.len().to_string())
                                .unwrap_or_else(|| "null".into())
                        )),
                        Err(e) => return self.storage_error(e, false),
                    }
                }
                Response::ok(format!(
                    "\"scope\":\"seed_keys_only\",\"complete_database_scan\":false,\"keys\":[{}]",
                    keys.join(",")
                ))
            }
            "/v1/seed" | "/v1/reset" => {
                let reset = r.path == "/v1/reset";
                for n in 0..8 {
                    let key = seed_key(n);
                    let value = format!("Stratum sample {n:03}: durable local demo");
                    let mut reply = self.mutate(
                        key.as_bytes(),
                        if reset { None } else { Some(value.as_bytes()) },
                    );
                    if reply.code != 200 {
                        reply.body.pop();
                        reply
                            .body
                            .push_str(&format!(",\"completed_keys\":{n},\"atomic\":false}}"));
                        return reply;
                    }
                }
                Response::ok(format!(
                    "\"completed_keys\":8,\"atomic\":false,\"scope\":\"seed_keys_only\",\"last_sequence\":{}",
                    self.engine().last_sequence()
                ))
            }
            "/v1/flush" | "/v1/compact" => {
                self.engine().drain();
                self.capture_failures();
                if self.degraded.is_some() {
                    return Response::error(
                        500,
                        "Failure",
                        "maintenance failed while draining; reopen required",
                    );
                }
                let before = self.engine().stats().installed;
                let result = if r.path == "/v1/flush" {
                    self.engine().flush()
                } else {
                    self.engine().compact_if_needed()
                };
                match result {
                    Err(e) => self.storage_error(e, false),
                    Ok(scheduled) => {
                        self.event(
                            "maintenance_scheduled",
                            format!("{} scheduled={scheduled}", r.path),
                        );
                        self.engine().drain();
                        self.capture_failures();
                        let installed = self.engine().stats().installed.saturating_sub(before);
                        if installed > 0 {
                            self.event(
                                "table_install_observed",
                                format!(
                                    "{installed} durable table installation(s) observed after drain"
                                ),
                            );
                        }
                        if self.degraded.is_some() {
                            return Response::error(
                                500,
                                "Failure",
                                "maintenance completion failed; retained WAL remains for recovery",
                            );
                        }
                        Response::ok(format!(
                            "\"scheduled\":{scheduled},\"completed\":true,\"installed_delta\":{installed},\"snapshot\":{}",
                            self.snapshot()
                        ))
                    }
                }
            }
            "/v1/shutdown" => {
                self.event(
                    "shutdown",
                    "stop admission, drain and join engine workers".into(),
                );
                let report = self
                    .engine
                    .take()
                    .expect("terminal engine ownership")
                    .shutdown();
                self.stopping = true;
                if report.failures.is_empty() && self.degraded.is_none() {
                    Response::ok("\"shutdown\":true".into())
                } else {
                    Response::error(
                        500,
                        "Failure",
                        "shutdown completed with storage failures; inspect retained data on reopen",
                    )
                }
            }
            _ => unreachable!(),
        }
    }
    fn mutate(&mut self, key: &[u8], value: Option<&[u8]>) -> Response {
        self.inspect_maintenance();
        if self.degraded.is_some() {
            return Response::error(503, "Rejected", "storage degraded; reopen before mutation");
        }
        if let Err(error) = self.admission.before(
            self.engine.as_ref().expect("live engine"),
            self.request_deadline,
        ) {
            self.event(
                "admission_rejected",
                format!("{error}; no next mutation submitted"),
            );
            return Response::error(
                503,
                "Rejected",
                &format!(
                    "admission {error}; poll or flush/compact before retry; no automatic retry"
                ),
            );
        }
        let result = match value {
            Some(v) => self.engine().put(key, v),
            None => self.engine().delete(key),
        };
        let terminal = match &result {
            Ok(_) => Terminal::Durable,
            Err(e) if mutation_status(e) == Status::Rejected => Terminal::FailedBeforeMutation,
            Err(_) => Terminal::Uncertain,
        };
        self.admission
            .terminal(terminal, self.engine.as_ref().expect("live engine"));
        match result {
            Ok(sequence) => {
                self.put_bytes = self
                    .put_bytes
                    .saturating_add((key.len() + value.map_or(0, <[u8]>::len)) as u64);
                self.event("durable_ack", format!("sequence {sequence}: Background returned after WAL sync and memory visibility; no per-stage timings"));
                Response::ok(format!("\"sequence\":{sequence},\"durable\":true"))
            }
            Err(e) => self.storage_error(e, true),
        }
    }
    fn storage_error(&mut self, e: B, mutation: bool) -> Response {
        let status = if mutation {
            mutation_status(&e)
        } else {
            Status::Failure
        };
        let severe = matches!(status, Status::Failure | Status::Indeterminate)
            || matches!(
                &e,
                B::Maintenance(_)
                    | B::MaintenancePending
                    | B::Stopped
                    | B::Engine(E::Poisoned | E::Wal(W::Poisoned))
            );
        let reason = format!("{e}");
        // Engine messages contain coarse errors, never request keys/values.
        self.event("storage_error", reason.chars().take(512).collect());
        if severe {
            self.degraded =
                Some("observed storage failure; reopen and inspect before retry".into());
        }
        let code = if status == Status::Rejected { 503 } else { 500 };
        Response::error(code, &format!("{status:?}"), &reason)
    }
    fn snapshot(&mut self) -> String {
        let _ = self
            .admission
            .refresh(self.engine.as_ref().expect("live engine"));
        let usage = self.engine().usage();
        let stats = self.engine().stats();
        let sequence = self.engine().last_sequence();
        let tables = self.engine().table_info();
        let tables = tables
            .iter()
            .map(|t| {
                format!(
                    "{{\"id\":{},\"level\":{},\"bytes\":{},\"records\":{}}}",
                    t.id, t.level, t.file_bytes, t.records
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let counts = self.counts.iter().zip(OPS).map(|(c, name)| format!("{}:{{\"requests\":{},\"succeeded\":{},\"not_found\":{},\"rejected\":{},\"failed\":{}}}", json(name), c.requests, c.succeeded, c.not_found, c.rejected, c.failed)).collect::<Vec<_>>().join(",");
        format!(
            concat!(
                "{{\"scope\":\"engine_open_session\",\"last_sequence\":{},\"ready\":{},\"admission\":{},",
                "\"usage\":{{\"active_payload_bytes\":{},\"immutable_payload_bytes\":{},\"immutable_entries\":{},\"generations\":{},\"pending\":{},\"charged_index_bytes\":{},\"charged_filter_bytes\":{},\"accounting\":\"logical_not_rss\"}},",
                "\"maintenance\":{{\"prepared\":{},\"installed\":{},\"failed\":{},\"output_bytes\":{},\"input_records\":{},\"output_records\":{},\"counters_incomplete\":{}}},",
                "\"tables\":[{}],\"requests\":{{{}}},\"http_rejections\":{},\"reply_failures\":{},\"acknowledged_mutation_logical_bytes\":{},\"get_value_bytes\":{},",
                "\"unavailable\":{{\"active_entries\":null,\"wal_bytes\":null,\"recovered_records\":null,\"disk_headroom_bytes\":null,\"per_stage_latency\":null,\"linux_queue_metrics\":null,\"reason\":\"not exposed by portable Background API; no estimates substituted\"}}}}"
            ),
            sequence,
            self.degraded.is_none(),
            self.admission.json(),
            usage.active_payload_bytes,
            usage.immutable_payload_bytes,
            usage.immutable_entries,
            usage.generations,
            usage.pending,
            usage.charged_index_bytes,
            usage.charged_filter_bytes,
            stats.prepared,
            stats.installed,
            stats.failed,
            stats.output_bytes,
            stats.input_records,
            stats.output_records,
            stats.counters_incomplete,
            tables,
            counts,
            self.http_rejections,
            self.reply_failures,
            self.put_bytes,
            self.read_bytes
        )
    }
}
fn op(r: &Request) -> usize {
    match r.path.as_str() {
        "/v1/health" => 0,
        "/v1/capabilities" => 1,
        "/v1/stats" => 2,
        "/v1/events" => 3,
        "/v1/keys" => 4,
        "/v1/flush" => 8,
        "/v1/compact" => 9,
        "/v1/replication" => 11,
        p if p.starts_with("/v1/kv/") => match r.method.as_str() {
            "GET" => 5,
            "PUT" => 6,
            "DELETE" => 7,
            _ => 10,
        },
        _ => 10,
    }
}
fn seed_key(n: usize) -> String {
    format!("demo/{n:03}")
}
fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}
fn unhex(s: &str) -> Option<Vec<u8>> {
    if s.len() > MAX_KEY * 2 || !s.len().is_multiple_of(2) || !s.is_ascii() {
        return None;
    }
    s.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
            let a = char::from(pair[0]).to_digit(16)?;
            let b = char::from(pair[1]).to_digit(16)?;
            u8::try_from(a * 16 + b).ok()
        })
        .collect()
}
// Same exhaustive mapping as stratum-net's durable adapter, without its network stack.
fn mutation_status(error: &B) -> Status {
    match error {
        B::Backpressure | B::MaintenancePending | B::Stopped | B::Maintenance(_) | B::Worker(_) => {
            Status::Rejected
        }
        B::Engine(E::Indeterminate(_) | E::Wal(W::Indeterminate { .. })) => Status::Indeterminate,
        B::Engine(
            E::Poisoned
            | E::Flushing
            | E::Limit(_)
            | E::Locked
            | E::Wal(W::Admission(_) | W::Encoding(_) | W::Poisoned | W::InvalidLimits | W::Locked),
        ) => Status::Rejected,
        B::Engine(
            E::Io(_)
            | E::Table(_)
            | E::Corrupt(_)
            | E::Merge(_)
            | E::Wal(W::Corruption { .. } | W::Replay { .. } | W::Io { .. }),
        ) => Status::Failure,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Config, serve};
    use std::net::{TcpListener, TcpStream};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    fn root(label: &str) -> std::path::PathBuf {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
        fs::create_dir_all(&scratch).unwrap();
        scratch.canonicalize().unwrap().join(format!(
            "demo-{label}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }
    fn req(port: u16, method: &str, path: &str) -> String {
        let mut socket = TcpStream::connect(("127.0.0.1", port)).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        write!(socket, "{method} {path} HTTP/1.1\r\nHost: localhost:{port}\r\nX-Stratum-Demo: 1\r\nContent-Length: 0\r\n\r\n").unwrap();
        let mut text = String::new();
        socket.read_to_string(&mut text).unwrap();
        text
    }
    #[test]
    fn failed_real_maintenance_is_unready_over_socket_and_recovers() {
        let path = root("failed-maintenance");
        let mut demo = Demo::open(&path).unwrap();
        demo.engine().put(b"retained", b"durable").unwrap();
        demo.engine()
            .inject_fault(stratum_background::Fault::FileSync);
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let bind = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            serve(
                listener,
                Config {
                    bind,
                    allow_origin: None,
                },
                demo,
            )
            .unwrap()
        });
        let flush = req(bind.port(), "POST", "/v1/flush");
        assert!(flush.starts_with("HTTP/1.1 500"), "{flush}");
        let health = req(bind.port(), "GET", "/v1/health");
        assert!(health.starts_with("HTTP/1.1 503") && health.contains("\"ready\":false"));
        assert!(req(bind.port(), "POST", "/v1/seed").starts_with("HTTP/1.1 503"));
        assert!(req(bind.port(), "GET", "/v1/kv/72657461696e6564").contains("64757261626c65"));
        assert!(req(bind.port(), "POST", "/v1/shutdown").starts_with("HTTP/1.1 500"));
        server.join().unwrap();
        let mut reopened = Demo::open(&path).unwrap();
        assert_eq!(
            reopened.engine().get(b"retained").unwrap(),
            Some(b"durable".to_vec())
        );
    }
    #[test]
    fn uncertainty_taxonomy_and_json_escaping() {
        let uncertain = B::Engine(E::Wal(W::Indeterminate {
            stage: stratum_wal::Stage::SyncStart,
            source: io::Error::other("sync error"),
        }));
        assert_eq!(mutation_status(&uncertain), Status::Indeterminate);
        assert_eq!(mutation_status(&B::Backpressure), Status::Rejected);
        assert_eq!(
            mutation_status(&B::Engine(E::Corrupt("bad checksum"))),
            Status::Failure
        );
        assert_eq!(json("\"\\\n\u{0000}é"), "\"\\\"\\\\\\n\\u0000é\"");
    }
    #[test]
    fn dedicated_root_never_adopts_unknown_data() {
        let path = root("unknown");
        fs::create_dir(&path).unwrap();
        fs::write(path.join("keep"), b"sentinel").unwrap();
        assert!(Demo::open(&path).is_err());
        assert_eq!(fs::read(path.join("keep")).unwrap(), b"sentinel");
        assert!(Demo::open(Path::new("relative")).is_err());
    }
    struct Pause(std::sync::Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>);
    impl Pause {
        fn release(&self) {
            let (lock, cv) = &*self.0;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
    }
    impl Drop for Pause {
        fn drop(&mut self) {
            self.release();
        }
    }

    #[test]
    fn admission_http_partial_seed_reset_recover_exactly_and_drain_reopens() {
        for reset in [false, true] {
            let path = root(if reset {
                "admission-reset"
            } else {
                "admission-seed"
            });
            let mut demo = Demo::open(&path).unwrap();
            let seeded = if reset {
                for n in 0..8 {
                    demo.engine()
                        .put(seed_key(n).as_bytes(), b"original")
                        .unwrap();
                }
                8
            } else {
                0
            };
            for n in seeded..31 {
                demo.engine()
                    .put(format!("prefill-{n}").as_bytes(), b"v")
                    .unwrap();
            }
            let pause = Pause(std::sync::Arc::new((
                std::sync::Mutex::new(false),
                std::sync::Condvar::new(),
            )));
            let worker = std::sync::Arc::clone(&pause.0);
            demo.engine().observe(std::sync::Arc::new(move |event, _| {
                if event == stratum_background::Event::Started {
                    let (lock, cv) = &*worker;
                    let (released, timeout) = cv
                        .wait_timeout_while(lock.lock().unwrap(), Duration::from_secs(10), |v| !*v)
                        .unwrap();
                    assert!(*released && !timeout.timed_out());
                }
            }));
            let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
            let bind = listener.local_addr().unwrap();
            let server = std::thread::spawn(move || {
                serve(
                    listener,
                    Config {
                        bind,
                        allow_origin: None,
                    },
                    demo,
                )
                .unwrap()
            });
            let response = req(
                bind.port(),
                "POST",
                if reset { "/v1/reset" } else { "/v1/seed" },
            );
            assert!(response.starts_with("HTTP/1.1 503"), "{response}");
            assert!(
                response.contains("\"completed_keys\":2,\"atomic\":false"),
                "{response}"
            );
            assert!(req(bind.port(), "PUT", "/v1/kv/72656a6563746564").starts_with("HTTP/1.1 503"));
            let stats = req(bind.port(), "GET", "/v1/stats");
            assert!(stats.contains("\"inventory_complete\":false"), "{stats}");
            assert!(stats.contains("\"reserved_requests\":0"), "{stats}");
            assert!(req(bind.port(), "GET", "/v1/health").starts_with("HTTP/1.1 200"));
            pause.release();
            assert!(req(bind.port(), "POST", "/v1/flush").starts_with("HTTP/1.1 200"));
            assert!(req(bind.port(), "PUT", "/v1/kv/61636b").starts_with("HTTP/1.1 200"));
            let stats = req(bind.port(), "GET", "/v1/stats");
            assert!(stats.contains("\"reserved_requests\":0"), "{stats}");
            // The accepted PUT may start automatic compaction; drain that too.
            assert!(req(bind.port(), "POST", "/v1/compact").starts_with("HTTP/1.1 200"));
            let stats = req(bind.port(), "GET", "/v1/stats");
            assert!(stats.contains("\"inventory_complete\":true"), "{stats}");
            assert!(req(bind.port(), "POST", "/v1/shutdown").starts_with("HTTP/1.1 200"));
            server.join().unwrap();
            let mut reopened = Demo::open(&path).unwrap();
            for n in 0..8 {
                let value = reopened.engine().get(seed_key(n).as_bytes()).unwrap();
                assert_eq!(
                    value.is_some(),
                    if reset { n >= 2 } else { n < 2 },
                    "reset={reset} n={n}"
                );
                if reset && n >= 2 {
                    assert_eq!(value, Some(b"original".to_vec()));
                }
                if !reset && n < 2 {
                    assert_eq!(
                        value,
                        Some(format!("Stratum sample {n:03}: durable local demo").into_bytes())
                    );
                }
            }
            assert_eq!(reopened.engine().get(b"rejected").unwrap(), None);
            assert_eq!(reopened.engine().get(b"ack").unwrap(), Some(Vec::new()));
        }
    }
    #[test]
    fn admission_lost_response_releases_terminal_credits_without_cancelling_write() {
        let path = root("lost-admitted-response");
        let mut demo = Demo::open(&path).unwrap();
        let response = demo.handle(Request {
            deadline: Instant::now() + Duration::from_secs(3),
            method: "PUT".into(),
            path: "/v1/kv/6c6f7374".into(),
            body: b"durable".to_vec(),
        });
        assert_eq!(response.code, 200);
        assert_eq!(demo.admission.controller.snapshot().ingress.count, 1);
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (stream, _) = listener.accept().unwrap();
        stream.shutdown(std::net::Shutdown::Both).unwrap();
        assert!(!crate::http::finish_response(stream, response, &mut demo).unwrap());
        drop(client);
        assert_eq!(demo.reply_failures, 1);
        assert_eq!(demo.admission.lost_responses, 1);
        assert_eq!(demo.admission.controller.snapshot().ingress.count, 0);
        assert_eq!(demo.admission.controller.snapshot().disk_reserved, 0);
        // New capacity is available; no retry of the lost write occurred.
        let reply = demo.handle(Request {
            deadline: Instant::now() + Duration::from_secs(3),
            method: "PUT".into(),
            path: "/v1/kv/6e657874".into(),
            body: b"next".to_vec(),
        });
        assert_eq!(reply.code, 200);
        drop(reply);
        demo.response_finished(true).unwrap();
        assert_eq!(demo.engine().last_sequence(), 2);
        assert!(demo.engine.take().unwrap().shutdown().failures.is_empty());
        let mut reopened = Demo::open(&path).unwrap();
        assert_eq!(
            reopened.engine().get(b"lost").unwrap(),
            Some(b"durable".to_vec())
        );
    }
    #[test]
    fn admission_deadline_and_bad_inventory_reject_without_mutation() {
        let path = root("admission-inventory");
        let mut demo = Demo::open(&path).unwrap();
        let request = || Request {
            deadline: Instant::now() + Duration::from_secs(3),
            method: "PUT".into(),
            path: "/v1/kv/6e6f".into(),
            body: b"no".to_vec(),
        };
        let mut expired = request();
        expired.deadline = Instant::now();
        assert_eq!(demo.handle(expired).code, 503);
        demo.response_finished(true).unwrap();
        // Prime a complete observation, then invalidate it with an unexpected entry.
        demo.admission
            .refresh(demo.engine.as_ref().unwrap())
            .unwrap();
        assert!(demo.admission.disk.unwrap().complete);
        fs::write(path.join("db/unexpected"), b"do not ignore").unwrap();
        assert_eq!(demo.handle(request()).code, 503);
        demo.response_finished(true).unwrap();
        assert!(!demo.admission.disk.unwrap().complete);
        assert_eq!(demo.engine().last_sequence(), 0);
        assert_eq!(demo.engine().get(b"no").unwrap(), None);
        assert_eq!(demo.admission.controller.snapshot().ingress.count, 0);
        // Read/shutdown don't require complete mutation inventory.
        assert_eq!(
            demo.handle(Request {
                deadline: Instant::now(),
                method: "GET".into(),
                path: "/v1/health".into(),
                body: Vec::new()
            })
            .code,
            200
        );
    }
    #[test]
    fn admission_terminal_uncertain_storage_result_keeps_response_credit() {
        let path = root("uncertain-result");
        let mut demo = Demo::open(&path).unwrap();
        demo.admission
            .before(
                demo.engine.as_ref().unwrap(),
                Instant::now() + Duration::from_secs(3),
            )
            .unwrap();
        // Controlled terminal error taxonomy, not an injected native sync failure.
        let error = B::Engine(E::Wal(W::Indeterminate {
            stage: stratum_wal::Stage::SyncStart,
            source: io::Error::other("test terminal error"),
        }));
        assert_eq!(mutation_status(&error), Status::Indeterminate);
        demo.admission
            .terminal(Terminal::Uncertain, demo.engine.as_ref().unwrap());
        let response = demo.storage_error(error, true);
        assert!(response.body.contains("Indeterminate"));
        assert_eq!(demo.admission.controller.snapshot().ingress.count, 1);
        drop(response);
        demo.response_finished(false).unwrap();
        assert_eq!(demo.admission.controller.snapshot().ingress.count, 0);
        assert_eq!(demo.admission.storage_uncertain, 1);
        assert!(demo.degraded.is_some());
    }
}
