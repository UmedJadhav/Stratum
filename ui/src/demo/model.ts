import { CapacityModel, type CapacityConfig } from './capacity.js';
/** Browser-only teaching model. No filesystem, network, timers, or wall-clock randomness. */
export type RecordVersion = { key: string; value: string | null; sequence: number };
type Table = { id: number; level: number; rows: RecordVersion[]; bytes: number };
type Job = { kind: 'flush' | 'compact'; rows: RecordVersion[]; inputIds: number[]; remaining: number };
type Counter = { requests: number; succeeded: number; not_found: number; rejected: number; failed: number };
export type Sample = { projectedOffered: number; projectedWrites: number; projectedRejected: number; projectedBacklog: number; projectedStorage: number; projectedMisses: number; projectedCost: number; projectedLag: string; tick: number; phase: string; reads: number; writes: number; deletes: number; rejected: number; latency: number; active: number; l0: number; queued: number; hits: number; misses: number; lag: number };
export type Peer = { node: 0 | 1 | 2; available: boolean; slow: boolean; role: 'Follower' | 'Candidate' | 'Leader'; term: number; commit: number; applied: number; application: number; pending: number };
export type SimReply = { code: number; body: { status: string; [key: string]: unknown } };
const encoder = new TextEncoder();
export const encode = (s: string) => toHex(encoder.encode(s));
export const toHex = (bytes: Uint8Array) => Array.from(bytes, b => b.toString(16).padStart(2, '0')).join('');
const size = (r: RecordVersion) => r.key.length / 2 + (r.value?.length ?? 0) / 2 + 16;
const latest = (rows: RecordVersion[]) => { const map = new Map<string, RecordVersion>(); for (const r of rows) if (!map.has(r.key) || map.get(r.key)!.sequence < r.sequence) map.set(r.key, r); return [...map.values()]; };
export const business = [
  ['catalog/espresso-01', { sku: 'ESP-01', name: 'House espresso', stock: 86, price_cents: 1450, origin: 'Coorg' }],
  ['inventory/bengaluru', { warehouse: 'Bengaluru', reserved: 24, available: 320, reorder_at: 40 }],
  ['cart/c-1042', { customer: 'Mira Rao', items: ['ESP-01', 'FILTER-02'], total_cents: 2890, state: 'checkout' }],
  ['order/o-2081', { customer: 'Arjun Shah', city: 'Pune', total_cents: 3290, state: 'processing' }],
  ['shipment/s-0803', { carrier: 'Parcel Post', city: 'Mumbai', state: 'in_transit', scans: ['packed', 'collected'] }],
  ['session/u-901', { customer: 'Leah Chen', locale: 'en-IN', cart_items: 3, last_route: '/coffee' }],
  ['feature/weekend-sale', { enabled: true, discount_pct: 12, experiment: 'autumn-26' }],
  ['analytics/hour-09', { views: 1320, checkouts: 74, abandoned: 19, region: 'west' }],
] as const;
export class DemoModel {
  capacity = new CapacityModel();
  readonly limits = { keys: 256, valueBytes: 65536, totalBytes: 2 * 1024 * 1024, history: 120, events: 128, cache: 16, jobs: 2 };
  seed: number; randomState: number; tick = 0; sequence = 0; nextTable = 1; nextEvent = 1;
  running = false; online = true; degraded = false; scenario = 'balanced'; phase = 'Ready';
  logical = new Map<string, RecordVersion>(); active: RecordVersion[] = []; wal: RecordVersion[] = [];
  tables: Table[] = []; jobs: Job[] = []; cache = new Map<string, true>();
  events: { id: number; elapsed_ms: number; kind: string; detail: string }[] = []; history: Sample[] = [];
  counters: Record<string, Counter> = {}; installed = 0; prepared = 0; outputBytes = 0; inputRecords = 0; outputRecords = 0;
  rejected = 0; lostReplies = 0; uncertain = 0; lastError: string | null = null; lastLatency = 0;
  reads = 0; writes = 0; deletes = 0; hits = 0; misses = 0; latencies: number[] = [];
  leader: 0 | 1 | 2 | null = 0; term = 1; replicaIndex = 0; replicaApplied: number | null = 0;
  peers: Peer[] = []; loseNextAck = false; pressure = false; slowDisk = false; recovered = 0;
  constructor(seed = 20261004) { this.seed = seed >>> 0; this.randomState = this.seed || 1; this.initialize(); for(let i=0;i<36;i++)this.step(); this.drain(); this.sample(this.reads,this.writes,this.deletes,this.rejected,this.hits,this.misses); this.running=false; this.event('seeded_history', '36 deterministic workload steps pre-rolled through the same model. Paused for inspection.'); }
  random() { let x = this.randomState; x ^= x << 13; x ^= x >>> 17; x ^= x << 5; this.randomState = x >>> 0; return this.randomState / 4294967296; }
  event(kind: string, detail: string) { this.events.push({ id: this.nextEvent++, elapsed_ms: this.tick * 1000, kind, detail: detail.slice(0, 512) }); if (this.events.length > 128) this.events.shift(); }
  initialize() {
    this.peers = [0, 1, 2].map(node => ({ node: node as 0|1|2, available: true, slow: false, role: node === 0 ? 'Leader' : 'Follower', term: 1, commit: 0, applied: 0, application: 0, pending: 0 }));
    for (let i = 0; i < 32; i++) { const [name, value] = business[i % 8]; this.write(encode(i < 8 ? name : `${name}/batch-${Math.floor(i / 8)}`), encode(JSON.stringify({ ...value, revision: 1, note: 'Synthetic shop data' })), false); if (i === 15 || i === 27) this.flush(); }
    for (let i = 0; i < 8; i++) this.write(encode(`demo/${String(i).padStart(3, '0')}`), encode(JSON.stringify({ ...business[i][1], demo_key: i, revision: 1 })), false);
    this.write('', '', false); this.write(encode('asset/binary-logo'), 'ff0080cafe', false);
    this.event('simulation_ready', `Synthetic shop seeded with ${this.logical.size} keys. Seed ${this.seed}. Browser memory only.`);
    this.sample(0, 0, 0, 0, 0, 0);
  }
  bytesUsed() { return [...this.logical.values()].reduce((n, r) => n + size(r), 0); }
  activeBytes() { return this.active.reduce((n, r) => n + size(r), 0); }
  recordLatency(ms: number) { this.lastLatency = Math.round(ms * 100) / 100; this.latencies.push(this.lastLatency); if (this.latencies.length > 128) this.latencies.shift(); }
  reject(reason: string): SimReply { this.rejected++; this.lastError = reason; this.event('admission_rejected', reason); return { code: 503, body: { status: 'Rejected', error: reason } }; }
  write(key: string, value: string | null, admission = true): SimReply {
    if (!this.online) return { code: 503, body: { status: 'Rejected', error: 'Synthetic engine is stopped; use Restart simulation.' } };
    if (key.length / 2 > 256 || (value?.length ?? 0) / 2 > 65536) return this.reject('Synthetic byte limit exceeded.');
    if (admission && (this.degraded || this.jobs.length >= 2 || this.pressure && this.active.length >= 6)) return this.reject('Synthetic maintenance pressure: drain work or flush before another explicit write.');
    if (admission && this.capacity.blockingReason) return this.reject(`Synthetic capacity admission: ${this.capacity.blockingReason}`);
    const previous = this.logical.get(key);
    const next: RecordVersion = { key, value, sequence: this.sequence + 1 };
    if ((!previous && this.logical.size >= 256) || this.bytesUsed() - (previous ? size(previous) : 0) + size(next) > this.limits.totalBytes) return this.reject('Synthetic dataset capacity reached (256 keys / 2 MiB logical bytes). Reset the simulation to reclaim its sandbox.');
    this.sequence++; this.logical.set(key, next); this.active.push(next); this.wal.push(next); this.cache.delete(key);
    value === null ? this.deletes++ : this.writes++;
    this.recordLatency(.35 + size(next) / 3500 + this.jobs.length * 1.7 + (this.slowDisk ? 7 : 0));
    if (admission && this.active.length >= 32) this.scheduleFlush();
    this.event('durable_ack', `Synthetic WAL accepted sequence ${this.sequence}; ${value === null ? 'tombstone' : size(next) + ' modeled bytes'}. No real disk sync.`);
    return { code: 200, body: { status: 'Success', sequence: this.sequence, durable: true, synthetic: true } };
  }
  read(key: string) {
    this.reads++; const hit = this.cache.has(key); hit ? this.hits++ : this.misses++;
    this.cache.delete(key); this.cache.set(key, true); if (this.cache.size > 16) this.cache.delete(this.cache.keys().next().value!);
    this.recordLatency(hit ? .08 : .2 + this.tables.length * .22 + this.jobs.length * .6 + (this.slowDisk ? 2 : 0));
    const record = this.logical.get(key);
    return record?.value !== null && record?.value !== undefined ? { code: 200, body: { status: 'Success', key_hex: key, value_hex: record.value, value_bytes: record.value.length / 2 } } : { code: 404, body: { status: 'NotFound', error: 'Synthetic key absent' } };
  }
  scheduleFlush() {
    if (!this.active.length || this.jobs.length >= 2) return false;
    this.jobs.push({ kind: 'flush', rows: this.active.splice(0), inputIds: [], remaining: this.slowDisk ? 5 : 2 }); this.prepared++;
    this.event('maintenance_scheduled', 'Synthetic generation frozen; flush entered the bounded two-job queue.'); return true;
  }
  scheduleCompact() {
    if (this.tables.filter(t => t.level === 0).length < 2 || this.jobs.length >= 2 || this.jobs.some(j => j.kind === 'compact')) return false;
    this.jobs.push({ kind: 'compact', rows: this.tables.flatMap(t => t.rows), inputIds: this.tables.map(t => t.id), remaining: this.slowDisk ? 6 : 3 }); this.prepared++;
    this.event('maintenance_scheduled', 'Synthetic policy compaction queued; latest versions and tombstones are retained.'); return true;
  }
  complete(job: Job) {
    const rows = job.kind === 'compact' ? latest(job.rows) : job.rows;
    if (job.kind === 'compact') this.tables = this.tables.filter(t => !job.inputIds.includes(t.id));
    const bytes = 128 + rows.reduce((n, r) => n + size(r), 0); this.tables.push({ id: this.nextTable++, level: job.kind === 'compact' ? 1 : 0, rows, bytes });
    const represented = new Set(this.tables.flatMap(t => t.rows.map(r => r.sequence)));
    this.wal = this.wal.filter(r => !represented.has(r.sequence));
    if (this.tables.length > 12 || this.tables.reduce((n, t) => n + t.bytes, 0) > 8 * 1024 * 1024) {
      const retained = latest(this.tables.flatMap(t => t.rows));
      this.tables = [{ id: this.nextTable++, level: 1, rows: retained, bytes: 128 + retained.reduce((n, r) => n + size(r), 0) }];
      this.event('model_capacity_consolidation', 'Synthetic safety consolidation enforced the 12-table / 8 MiB physical-model bound. Latest values and tombstones retained.');
    }
    this.installed++; this.outputBytes += bytes; this.inputRecords += job.rows.length; this.outputRecords += rows.length;
    this.event('table_install_observed', `Synthetic ${job.kind}: ${job.rows.length} input → ${rows.length} output records; ${bytes} file-model bytes.`);
  }
  drain() { while (this.jobs.length) this.complete(this.jobs.shift()!); }
  flush() { const before = this.installed; this.drain(); const scheduled = this.scheduleFlush(); this.drain(); return { status: 'Success', scheduled, completed: true, installed_delta: this.installed - before, snapshot: this.snapshot() }; }
  compact() { const before = this.installed; this.drain(); const scheduled = this.scheduleCompact(); this.drain(); return { status: 'Success', scheduled, completed: true, installed_delta: this.installed - before, snapshot: this.snapshot() }; }
  restart(crash = false) {
    if (!crash) this.drain();
    const restored = latest([...this.tables.flatMap(t => t.rows), ...this.wal]);
    this.logical = new Map(restored.map(r => [r.key, r])); this.recovered = this.wal.length; this.active = [...this.wal]; this.jobs = []; this.cache.clear(); this.online = true; this.degraded = false;
    this.event('recovery_complete', `Synthetic ${crash ? 'crash/replay' : 'restart'} reconstructed ${restored.length} latest records; replayed ${this.recovered} in-memory WAL records. Not filesystem recovery.`);
  }
  setPeer(node: number, action: 'down' | 'recover' | 'slow' | 'elect') {
    const peer = this.peers[node]; if (!peer) return;
    if (action === 'down') { peer.available = false; if (this.leader === node) { this.leader = null; peer.role = 'Follower'; } }
    if (action === 'recover') { peer.available = true; peer.slow = false; peer.role = this.leader === node ? 'Leader' : 'Follower'; }
    if (action === 'slow') peer.slow = !peer.slow;
    if (action === 'elect') {
      if (!peer.available || this.peers.filter(p => p.available).length < 2) { this.event('election_refused', 'Synthetic election requires two available members.'); return; }
      this.term++; this.leader = peer.node; for (const p of this.peers) { p.role = p.node === node ? 'Leader' : 'Follower'; if (p.available) p.term = this.term; }
    }
    this.event('peer_scenario', `Synthetic node ${node}: ${action}; elections are manual.`); this.updatePeers();
  }
  updatePeers() {
    for (const peer of this.peers) {
      if (!peer.available) { peer.pending = this.replicaIndex - peer.application; continue; }
      if (this.leader !== null) { peer.term = this.term; peer.commit = this.replicaIndex; const budget = peer.slow ? (this.tick % 3 === 0 ? 1 : 0) : 5; peer.applied = Math.min(peer.commit, peer.applied + budget); peer.application = peer.applied; }
      peer.pending = Math.max(0, this.replicaIndex - peer.application);
    }
    const available = this.peers.filter(p => p.available);
    this.replicaApplied = available.length ? Math.min(...available.map(p => p.application)) : null;
  }
  configureCapacity(patch: Partial<CapacityConfig>) {
    this.capacity.configure(patch);
    this.event('capacity_configuration', `Projected universe ${this.capacity.config.records} keys, ${this.capacity.config.rate} requests per model second. No records allocated; sample keys remain separate.`);
  }
  capacityPreset(name: string) {
    this.capacity.resetLedger();
    const common: CapacityConfig = {records:1000000,rate:10000,recordBytes:512,hotPercent:85,cacheMiB:64,diskGiB:64,serviceMiB:32,pattern:'steady'};
    const presets: Record<string,Partial<CapacityConfig>> = {
      billion:{records:1000000000,rate:500000,recordBytes:1024,diskGiB:2048,cacheMiB:4096,serviceMiB:128,pattern:'bursty'},
      outage:{records:100000000,rate:200000,serviceMiB:0},
      steady: {}, storm:{records:100000000,rate:500000,hotPercent:97,serviceMiB:4,pattern:'bursty'},
      cold:{records:100000000,rate:100000,hotPercent:5,cacheMiB:1,serviceMiB:128},
      storage:{records:100000000,rate:50000,recordBytes:1024,diskGiB:64},
      lag:{records:10000000,rate:200000,serviceMiB:128},
    };
    this.configureCapacity({...common,...(presets[name]??{})});
    if(name==='lag'){this.peers[2].slow=true;this.event('capacity_slow_peer','Synthetic projected follower 2 uses the slow apply budget.');}
    this.event('capacity_preset', `Capacity preset ${name}; aggregate ledger reset. Sample keys, sample tables and peer availability preserved.`);
  }
  setScenario(name: string) {
    this.scenario = name; this.pressure = name === 'pressure'; this.slowDisk = name === 'pressure'; this.loseNextAck = name === 'lost-ack';
    if (name === 'slow-peer') this.peers[2].slow = true;
    if (name === 'partition') { this.setPeer(2, 'down'); this.setPeer(1, 'down'); }
    if (name === 'recovery') this.restart(true);
    this.event('scenario_selected', `Synthetic scenario ${name}. Existing data and peer state retained; reset seed for an identical start.`);
  }
  step() {
    if (!this.online) { this.running = false; return; }
    const before = [this.reads, this.writes, this.deletes, this.rejected, this.hits, this.misses]; this.tick++;
    for (const job of this.jobs) job.remaining--; while (this.jobs[0]?.remaining <= 0) this.complete(this.jobs.shift()!);
    const wasBlocked=this.capacity.blockingReason;
    this.capacity.advance(this.tick,{leader:this.leader,peers:this.peers});
    if(this.capacity.enabled && (this.capacity.rejected || wasBlocked!==this.capacity.blockingReason))this.event('capacity_pressure', `Projected traffic ${this.capacity.offered}: ${this.capacity.writes} admitted writes, ${this.capacity.rejected} pre-apply rejections; ${this.capacity.backlogBytes} queued work bytes. ${this.capacity.blockingReason??'Admission below watermark.'}`);
    const cycle = this.tick % 24; this.phase = this.scenario === 'quiet' || cycle >= 19 ? 'Idle / read tail' : this.scenario === 'flash-sale' || cycle < 7 ? 'Checkout burst' : 'Steady browsing';
    const count = this.phase === 'Idle / read tail' ? 1 : this.phase === 'Checkout burst' ? 14 : 6;
    for (let i = 0; i < count; i++) {
      const hot = this.random() < (this.capacity.enabled ? this.capacity.config.hotPercent / 100 : .75); const index = hot ? Math.floor(this.random() * 4) : Math.floor(this.random() * 32);
      const [name, base] = business[index % 8]; const key = encode(index < 8 ? name : `${name}/batch-${Math.floor(index / 8)}`);
      const choice = this.random();
      if (choice < .48 || this.phase === 'Idle / read tail') this.read(key);
      else if (choice < .56) this.write(key, null);
      else this.write(key, encode(JSON.stringify({ ...base, revision: this.tick, stock: Math.floor(this.random() * 240), visits: this.tick * 7 + i, notes: 'Packed with care. '.repeat(1 + Math.floor(this.random() * 38)) })));
      if (this.active.length >= 12) this.scheduleFlush();
    }
    if (this.tables.filter(t => t.level === 0).length >= 3) this.scheduleCompact();
    // Independent synthetic replicated workload. It is never an Explorer mirror.
    if (this.leader !== null && this.peers.filter(p => p.available).length >= 2 && this.phase !== 'Idle / read tail') this.replicaIndex += this.phase === 'Checkout burst' ? 3 : 1;
    this.updatePeers(); this.sample(...before as [number,number,number,number,number,number]);
  }
  sample(reads: number, writes: number, deletes: number, rejected: number, hits: number, misses: number) {
    const latency = this.latencies.length ? this.latencies.reduce((a,b) => a+b,0) / this.latencies.length : 0;
    this.history.push({ projectedOffered:this.capacity.offered,projectedWrites:this.capacity.writes,projectedRejected:this.capacity.rejected,projectedBacklog:this.capacity.backlogBytes,projectedStorage:this.capacity.physicalBytes,projectedMisses:this.capacity.cacheMisses,projectedCost:this.capacity.modeledCostMs,projectedLag:this.capacity.maxLag.toString(), tick: this.tick, phase: this.phase, reads: this.reads - reads, writes: this.writes - writes, deletes: this.deletes - deletes, rejected: this.rejected - rejected, latency: Math.round(latency * 100) / 100, active: this.activeBytes(), l0: this.tables.filter(t => t.level === 0).length, queued: this.jobs.length, hits: this.hits - hits, misses: this.misses - misses, lag: Math.max(...this.peers.map(p => this.replicaIndex - p.application)) });
    if (this.history.length > 120) this.history.shift();
  }
  snapshot() {
    return { capacity: this.capacity.snapshot(), scope: 'synthetic_browser_session', synthetic: true, last_sequence: this.sequence, ready: this.online && !this.degraded,
      usage: { active_payload_bytes: this.activeBytes(), immutable_payload_bytes: this.jobs.filter(j => j.kind === 'flush').flatMap(j => j.rows).reduce((n,r) => n + size(r),0), immutable_entries: this.jobs.filter(j => j.kind === 'flush').reduce((n,j) => n+j.rows.length,0), generations: this.jobs.filter(j => j.kind === 'flush').length, pending: this.jobs.length, charged_index_bytes: this.tables.reduce((n,t)=>n+t.rows.length*12,0), charged_filter_bytes: this.tables.reduce((n,t)=>n+Math.ceil(t.rows.length*1.5),0), accounting: 'synthetic_logical_model' },
      maintenance: { prepared: this.prepared, installed: this.installed, failed: 0, output_bytes: this.outputBytes, input_records: this.inputRecords, output_records: this.outputRecords, counters_incomplete: false },
      tables: this.tables.map(t=>({id:t.id,level:t.level,bytes:t.bytes,records:t.rows.length})), requests: structuredClone(this.counters),
      admission: { scope: 'synthetic_bounded_model', accounting:'simulation_not_rss_or_free_space', reserved_requests:0,reserved_bytes:0,disk_reserved_bytes:this.jobs.reduce((n,j)=>n+j.rows.reduce((m,r)=>m+size(r),0),0),directory_allowance_bytes:2097152,inventory_complete:this.jobs.length===0,reservation_headroom_bytes:this.jobs.length ? null : Math.max(0,2097152-this.bytesUsed()),mode:!this.online?'Stopped':this.degraded?'Stopped':this.jobs.length>=2 || this.pressure && this.active.length>=6 || !!this.capacity.blockingReason?'Pressure':'Open',rejected_mutations:this.rejected,lost_mutation_responses:this.lostReplies,uncertain_storage_results:this.uncertain,last_rejection_or_inventory_error:this.lastError,storage_calls_in_flight:0,response_credit_held:false },
      unavailable: { active_entries:null,wal_bytes:null,recovered_records:null,disk_headroom_bytes:null,per_stage_latency:null,linux_queue_metrics:null,reason:'Live API metrics stay unavailable here. Extra model telemetry is separately labeled Synthetic demo.' } };
  }
  handle(path: string, method = 'GET', body?: Uint8Array): SimReply {
    const expected = ['/seed','/reset','/flush','/compact','/shutdown'].includes(path) ? 'POST' : 'GET';
    if (!path.startsWith('/kv/') && method !== expected) return {code:405,body:{status:'UnknownCommand',error:'Wrong method for synthetic endpoint; no mutation performed.'}};
    if (!this.online) return {code:503,body:{status:'Rejected',error:'Synthetic engine stopped. Use Restart simulation in the demo controls.'}};
    const op = path.startsWith('/kv/') ? method.toLowerCase() : path.slice(1); const count = this.counters[op] ??= {requests:0,succeeded:0,not_found:0,rejected:0,failed:0}; count.requests++;
    if (method !== 'GET' || path.startsWith('/kv/')) this.event('ingress', `Synthetic ${method} ${path.startsWith('/kv/') ? '/kv/{key}' : path}`);
    let reply: SimReply;
    if (path.startsWith('/kv/')) {
      const key = path.slice(4).toLowerCase();
      if (!/^(?:[0-9a-f]{2})*$/.test(key) || key.length>512) reply = this.reject('Invalid synthetic key bytes.');
      else if(method==='GET') reply=this.read(key);
      else if(method==='PUT'||method==='DELETE') { reply=this.write(key,method==='DELETE'?null:toHex(body??new Uint8Array())); if(reply.code===200&&this.loseNextAck){this.loseNextAck=false;this.lostReplies++;this.uncertain++;this.event('lost_ack','Synthetic mutation applied; acknowledgment intentionally lost. Read before another attempt.');reply={code:500,body:{status:'Indeterminate',error:'Synthetic lost ACK after apply. The key changed; inspect it. No retry sent.'}};} }
      else reply={code:405,body:{status:'UnknownCommand',error:'Unsupported synthetic method'}};
    } else if(path==='/seed'||path==='/reset') {
      reply={code:200,body:{status:'Success',completed_keys:8,atomic:false,scope:'seed_keys_only',last_sequence:this.sequence}};
      for(let i=0;i<8;i++){const r=this.write(encode(`demo/${String(i).padStart(3,'0')}`),path==='/reset'?null:encode(JSON.stringify({...business[i][1],demo_key:i,revision:1})));if(r.code!==200){reply={...r,body:{...r.body,completed_keys:i,atomic:false}};break;} }
      if(reply.code===200)reply.body.last_sequence=this.sequence;
    } else if(path==='/flush') reply={code:200,body:this.flush()};
    else if(path==='/compact') reply={code:200,body:this.compact()};
    else if(path==='/health')reply={code:200,body:{status:'Success',live:true,ready:!this.degraded,readiness_reason:this.degraded?'Synthetic failure latched; restart model.':null}};
    else if(path==='/stats')reply={code:200,body:{status:'Success',snapshot:this.snapshot()}};
    else if(path==='/events')reply={code:200,body:{status:'Success',scope:'synthetic_browser_observations',capacity:128,next_id:this.nextEvent,events:this.events.map(e=>({...e}))}};
    else if(path==='/keys')reply={code:200,body:{status:'Success',scope:'seed_keys_only',complete_database_scan:false,keys:Array.from({length:8},(_,i)=>{const label=`demo/${String(i).padStart(3,'0')}`;const r=this.logical.get(encode(label));return {label,key_hex:encode(label),present:r?.value!==null&&r?.value!==undefined,value_bytes:r?.value===null||r?.value===undefined?null:r.value.length/2};})}};
    else if(path==='/capabilities')reply={code:200,body:{status:'Success',api_version:1,service_version:'synthetic-1',mode:'browser_only_simulation',durability:'in_memory_simulated_wal',max_key_bytes:256,max_value_bytes:65536,event_capacity:128,flush_entries:12,compaction_l0_trigger:2,supported:['get','put','delete','flush','compact_if_needed','seed','reset_seed_keys','shutdown','synthetic_restart','synthetic_peer_controls'],unsupported:['real_durability','real_backup','real_replication','production_metrics']}};
    else if(path==='/replication')reply={code:200,body:{status:'Success',configured:true,mode:'fixed_three_member_loopback',election_control:'manual',cluster_id:String(this.seed),peers:this.peers.map(p=>({node:p.node,address:`synthetic://peer-${p.node}`,available:p.available,observation:p.available?{role:p.role,leader:this.leader,term:String(p.term),commit:String(p.commit),applied:String(p.applied),application:String(p.application),pending_messages:String(p.pending)}:null,error:p.available?null:'Synthetic peer stopped by scenario control; no network probe.'}))}};
    else if(path==='/shutdown'){this.drain();this.online=false;this.running=false;this.event('shutdown','Synthetic engine stopped. Browser memory retained until full reset/reload.');reply={code:200,body:{status:'Success',shutdown:true}};}
    else reply={code:404,body:{status:'UnknownCommand',error:'Unsupported synthetic endpoint'}};
    if(reply.code===200)count.succeeded++;else if(reply.code===404)count.not_found++;else if(reply.code<500||reply.code===503)count.rejected++;else count.failed++;
    return reply;
  }
}
