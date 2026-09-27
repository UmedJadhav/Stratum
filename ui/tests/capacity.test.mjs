// Constant-size pedagogical capacity model; not an engine benchmark or real workload test.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { CapacityModel, QUEUE_BYTES } from '../test-results/api-boundary/demo/capacity.js';
import { DemoModel } from '../test-results/api-boundary/demo/model.js';
import { changeMode, resetDemo, demoAction } from '../test-results/api-boundary/demo/store.js';
import { request } from '../test-results/api-boundary/api.js';
const topology=()=>({leader:0,peers:[0,1,2].map(node=>({node,available:true,slow:false}))});
const capacityView = readFileSync(new URL('../src/demo/CapacityLab.tsx', import.meta.url), 'utf8');

test('CAPACITY CHART: projected arithmetic has separate labeled axes, patterned discrete series and stable identity', () => {
  assert.match(capacityView, /left scale/);
  assert.match(capacityView, /right scale/);
  assert.match(capacityView, /trafficY\(point.offered\)/);
  assert.match(capacityView, /debtY\(point.debt\)/);
  assert.match(capacityView, /capacity-key debt/);
  assert.match(capacityView, /c\.history\.includes\(selectedPoint\)/);
  assert.match(capacityView, /inspected\.debt\.toLocaleString\(\).*bytes\(inspected\.debt\)/);
  assert.match(capacityView, /expired?/);
  assert.doesNotMatch(capacityView, /<polyline/);
  assert.match(capacityView, /c\.history\.length===1/);
});

test('CAPACITY: offered request conservation, deterministic progression and bounded queue',()=>{
  const a=new CapacityModel(),b=new CapacityModel();a.configure({rate:500000,pattern:'bursty',serviceMiB:4});b.configure({...a.config});
  for(let i=0;i<80;i++){a.advance(i,topology());b.advance(i,topology());assert.equal(a.offered,a.reads+a.writes+a.rejected);assert.ok(a.backlogBytes<=QUEUE_BYTES);assert.ok(Number.isSafeInteger(a.physicalBytes));}
  assert.equal(a.totalOffered,a.totalReads+a.totalWrites+a.totalRejected);assert.deepEqual(a.snapshot(),b.snapshot());assert.ok(a.totalRejected>0n);
});
test('CAPACITY: storage reserve blocks before apply and compaction cannot remove base universe',()=>{
  const c=new CapacityModel();c.configure({records:100000000,recordBytes:4096,diskGiB:64});c.advance(1,topology());
  assert.equal(c.writes,0);assert.ok(c.rejected>0);assert.match(c.blockingReason,/storage/);const base=c.baseBytes;c.maintain(20);assert.equal(c.baseBytes,base);assert.match(c.blockingReason,/storage/);
  c.configure({diskGiB:1024});c.advance(2,topology());assert.ok(c.writes>0);
});
test('CAPACITY: lower offered traffic and maintenance clear debt, reclaim only obsolete bytes',()=>{
  const c=new CapacityModel();c.configure({rate:500000,serviceMiB:1});for(let i=0;i<10;i++)c.advance(i,topology());assert.ok(c.backlogBytes>QUEUE_BYTES*.85);assert.ok(c.obsoleteBytes>0);
  const base=c.baseBytes;c.configure({rate:0,serviceMiB:256});c.advance(11,topology());assert.equal(c.backlogBytes,0);assert.equal(c.obsoleteBytes,0);assert.equal(c.physicalBytes,base);assert.equal(c.blockingReason,null);
});
test('CAPACITY: cache footprint/skew produces consequential miss differences',()=>{
  const hot=new CapacityModel(),cold=new CapacityModel();hot.configure({records:1000000,hotPercent:99,cacheMiB:256});cold.configure({records:100000000,hotPercent:5,cacheMiB:1});
  for(let i=0;i<12;i++){hot.advance(i,topology());cold.advance(i,topology());}
  assert.ok(hot.hitPercent>90);assert.ok(cold.hitPercent<5);assert.ok(cold.modeledCostMs>hot.modeledCostMs);
});
test('CAPACITY: slow peer lags, quorum and leader loss stop commit, recovery catches up',()=>{
  const c=new CapacityModel();c.configure({rate:200000});const t=topology();t.peers[2].slow=true;
  for(let i=0;i<10;i++)c.advance(i,t);assert.ok(c.maxLag>0n);assert.ok(c.replicaApplied[2]<c.replicaCommit);
  t.peers[1].available=t.peers[2].available=false;const index=c.replicaCommit;c.advance(11,t);assert.equal(c.replicaCommit,index);assert.ok(c.replicaRejected>0);
  t.peers[1].available=t.peers[2].available=true;t.leader=null;c.advance(12,t);assert.equal(c.replicaCommit,index);
  t.leader=1;t.peers[2].slow=false;c.configure({rate:0});for(let i=0;i<20;i++)c.advance(i,t);assert.equal(c.maxLag,0n);
});
test('CAPACITY: cumulative counters remain exact beyond Number safe range and serialize as strings',()=>{
  const c=new CapacityModel();c.configure({rate:10000});c.totalOffered=9007199254740993n;c.totalReads=9007199254740993n;c.replicaCommit=9007199254740993n;c.replicaApplied=[9007199254740993n,9007199254740993n,9007199254740993n];c.advance(1,topology());
  assert.equal(c.totalOffered,9007199254750993n);assert.equal(c.totalOffered,c.totalReads+c.totalWrites+c.totalRejected);assert.equal(c.snapshot().total_offered,'9007199254750993');assert.equal(c.snapshot().replica_commit,'9007199254742493');assert.doesNotThrow(()=>JSON.stringify(c.snapshot()));
});
test('CAPACITY: config rejects unsafe/out-of-range/fractional inputs without changing state',()=>{
  const c=new CapacityModel(),before={...c.config};for(const patch of [{records:1e20},{rate:-1},{rate:1.5},{hotPercent:100},{diskGiB:0},{pattern:'automatic-shards'}])assert.throws(()=>c.configure(patch));assert.deepEqual(c.config,before);assert.equal(c.enabled,false);
});
test('CAPACITY: millions of projected keys allocate no logical records; physical/sample bounds persist',()=>{
  const m=new DemoModel(45),keys=m.logical.size;m.capacityPreset('storm');for(let i=0;i<160;i++)m.step();assert.equal(m.logical.size,keys);assert.ok(m.tables.length<=12);assert.ok(m.history.length<=120);assert.ok(m.events.length<=128);assert.ok(m.capacity.backlogBytes<=QUEUE_BYTES);assert.equal(m.capacity.config.records,100000000);
});
test('CAPACITY: pressure rejects sample write without sequence change; explicit recovery restores it',()=>{
  const m=new DemoModel(46);m.flush();m.capacityPreset('storage');const sequence=m.sequence;assert.equal(m.write('aaaa','ff').body.status,'Rejected');assert.equal(m.sequence,sequence);assert.equal(m.logical.has('aaaa'),false);
  m.configureCapacity({diskGiB:256});assert.equal(m.write('aaaa','ff').code,200);
});
test('CAPACITY ISOLATION: scale controls, snapshots and replica projections never fetch',async t=>{
  let calls=0;t.mock.method(globalThis,'fetch',()=>{calls++;throw new Error('forbidden');});changeMode('demo');resetDemo(47);t.after(()=>changeMode('live'));
  demoAction(m=>m.capacityPreset('lag'));demoAction(m=>{for(let i=0;i<20;i++)m.step();});
  const stats=await request('/stats',new AbortController().signal);assert.equal(stats.snapshot.capacity.enabled,true);assert.equal(typeof stats.snapshot.capacity.replica_commit,'string');assert.equal(calls,0);
});

test('CAPACITY: billion-key projection preserves sample size and bounded inspectable history',()=>{
  const m=new DemoModel(91),keys=m.logical.size;m.capacityPreset('billion');
  for(let i=0;i<140;i++)m.step();
  assert.equal(m.capacity.config.records,1000000000);assert.equal(m.logical.size,keys);
  assert.equal(m.capacity.history.length,120);assert.equal(m.capacity.history.at(-1).second,m.tick);
  assert.ok(m.capacity.totalRejected>0n);assert.ok(m.capacity.physicalBytes<m.capacity.allowanceBytes);
  for(const p of m.capacity.history){assert.ok(p.admitted+p.rejected<=p.offered);assert.ok(p.debt<=QUEUE_BYTES);}
  const copy=m.capacity.snapshot();copy.history[0].offered=-1;assert.ok(m.capacity.history[0].offered>=0);
  m.capacity.resetLedger();assert.deepEqual(m.capacity.history,[]);
});
test('CAPACITY: halted maintenance retains debt, rejects at capacity and recovers without losing totals',()=>{
  const c=new CapacityModel();c.configure({records:100000000,rate:200000,serviceMiB:0});
  for(let i=0;i<10;i++)c.advance(i,topology());
  assert.ok(c.rejected>0);assert.equal(c.drainSeconds,null);const debt=c.backlogBytes,obsolete=c.obsoleteBytes,total=c.totalOffered;
  c.maintain(20);assert.equal(c.backlogBytes,debt);assert.equal(c.obsoleteBytes,obsolete);
  assert.ok(Number.isFinite(c.modeledCostMs));assert.doesNotThrow(()=>JSON.stringify(c.snapshot()));
  c.configure({rate:0,serviceMiB:64});for(let i=10;i<20;i++)c.advance(i,topology());
  assert.equal(c.backlogBytes,0);assert.equal(c.obsoleteBytes,0);assert.equal(c.drainSeconds,0);assert.equal(c.totalOffered,total);
  assert.equal(c.totalOffered,c.totalReads+c.totalWrites+c.totalRejected);
});
test('CAPACITY: changing record size invalidates cache warmth',()=>{
  const c=new CapacityModel();c.configure({});for(let i=0;i<10;i++)c.advance(i,topology());
  assert.equal(c.warm,1);c.configure({recordBytes:4096});assert.equal(c.warm,0);
});
