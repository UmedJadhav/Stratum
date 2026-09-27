// Synthetic model tests: neither a real storage engine nor a performance benchmark.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { DemoModel, encode } from '../test-results/api-boundary/demo/model.js';
import { changeMode, demoModel, demoRequest, resetDemo, demoAction } from '../test-results/api-boundary/demo/store.js';
import { request, ApiError } from '../test-results/api-boundary/api.js';
const data = m => [...m.logical].map(([k,v])=>[k,v.value,v.sequence]);
const signal = () => new AbortController().signal;
const fresh = seed => new DemoModel(seed);
const chartFile = readFileSync(new URL('../src/demo/DemoConsole.tsx', import.meta.url), 'utf8');
const chartSource = chartFile.slice(chartFile.indexOf('function HistoryChart'));

test('DEMO CHART: duplicate pre-roll tick samples have distinct render identities and keyboard inspection', () => {
  const model = fresh(47);
  const [beforeDrain, afterDrain] = model.history.slice(-2);
  assert.equal(beforeDrain.tick, 36);
  assert.equal(afterDrain.tick, 36);
  assert.notStrictEqual(beforeDrain, afterDrain);

  const identities = new WeakMap();
  let nextIdentity = 1;
  const identityFor = sample => {
    if (!identities.has(sample)) identities.set(sample, nextIdentity++);
    return identities.get(sample);
  };
  assert.notEqual(identityFor(beforeDrain), identityFor(afterDrain));
  assert.ok(chartFile.includes('const chartSampleIds = new WeakMap<Sample, number>()'));
  assert.ok(chartSource.includes('key={chartSampleId(sample)}'));
  assert.ok(chartSource.includes('type="range"'));
  assert.ok(chartSource.includes('onChange={e=>setInspected(history[Number(e.target.value)]??null)}'));
  assert.ok(chartSource.includes('selected[chosen]'));
});

test('DEMO CHART: synthetic history labels provenance, units, discrete samples and stable sample identity', () => {
  assert.match(chartSource, /Synthetic small history/);
  assert.match(chartSource, /events can share a second/);
  assert.ok(chartSource.includes('history.indexOf(inspected)'));
  assert.match(chartSource, /inspected!==null&&index<0/);
  assert.match(chartSource, /No values are inferred between samples/);
  assert.ok(chartSource.includes('BigInt(selected[chosen])'));
  assert.match(chartSource, /history.length===1/);
});

test('DEMO: same seed, same pre-roll/history; different seed produces different operations', () => {
  const a=fresh(47),b=fresh(47),c=fresh(48);
  assert.deepEqual(data(a),data(b)); assert.deepEqual(a.history,b.history); assert.equal(a.tick,36); assert.equal(a.running,false); assert.equal(a.jobs.length,0);
  assert.notDeepEqual(data(a),data(c)); assert.ok(a.history.length>=36);
  assert.ok(new Set(a.history.map(s=>s.writes)).size>3); assert.ok(new Set(a.history.map(s=>s.phase)).size>=3);
});
test('DEMO: exact byte PUT/GET, zero-byte key/value, tombstone distinct from empty', () => {
  const m=fresh(5); let r=m.handle('/kv/','PUT',new Uint8Array()); assert.equal(r.body.durable,true);
  assert.equal(m.handle('/kv/').body.value_hex,'');
  r=m.handle('/kv/ff00','PUT',new Uint8Array([255,0,128])); assert.equal(r.code,200); assert.equal(m.handle('/kv/ff00').body.value_hex,'ff0080');
  assert.equal(m.handle('/kv/ff00','DELETE').code,200); assert.equal(m.handle('/kv/ff00').body.status,'NotFound');
});
test('DEMO: seed/reset namespace preserves business and arbitrary keys', () => {
  const m=fresh(6); m.handle('/kv/abcd','PUT',new Uint8Array([9])); const before=new Map([...m.logical].filter(([k])=>!k.startsWith(encode('demo/'))).map(([k,r])=>[k,r.value]));
  assert.equal(m.handle('/seed','POST').body.completed_keys,8); m.flush(); assert.equal(m.handle('/reset','POST').body.completed_keys,8);
  for(const [k,v]of before) assert.equal(m.logical.get(k).value,v);
  for(let i=0;i<8;i++) assert.equal(m.read(encode(`demo/00${i}`)).body.status,'NotFound');
});
test('DEMO: flush contains physical versions and compaction/replay preserves newest tombstones', () => {
  const m=fresh(7);m.flush(); m.handle('/kv/aa','PUT',new Uint8Array([1]));m.handle('/kv/aa','PUT',new Uint8Array([2]));m.flush();m.handle('/kv/aa','DELETE');m.flush();
  const before=data(m);assert.ok(m.tables.flatMap(t=>t.rows).filter(r=>r.key==='aa').length>=3);
  const result=m.compact();assert.equal(result.scheduled,true);assert.deepEqual(data(m),before);
  assert.equal(m.tables.flatMap(t=>t.rows).filter(r=>r.key==='aa').length,1);
  m.restart(true);assert.equal(m.read('aa').body.status,'NotFound');
});
test('DEMO: rejected-before-apply does not change sequence/value; maintenance relieves pressure', () => {
  const m=fresh(8);m.flush();m.pressure=true;
  for(let i=0;i<6;i++)assert.equal(m.write('aa',encode(String(i))).code,200);
  const seq=m.sequence,value=m.logical.get('aa').value;
  assert.equal(m.write('aa',encode('no')).body.status,'Rejected');assert.equal(m.sequence,seq);assert.equal(m.logical.get('aa').value,value);
  m.flush();assert.equal(m.write('aa',encode('yes')).code,200);
});
test('DEMO: partial seed keeps exact completed prefix on pressure rejection', () => {
  const m=fresh(9);m.flush();m.pressure=true;
  const before=new Map(m.logical); const seq=m.sequence; const reply=m.handle('/seed','POST');
  assert.equal(reply.body.status,'Rejected');assert.equal(reply.body.completed_keys,6);assert.equal(reply.body.atomic,false);assert.equal(m.sequence,seq+6);
  for(let i=6;i<8;i++){const k=encode(`demo/00${i}`);assert.deepEqual(m.logical.get(k),before.get(k));}
});
test('DEMO: lost ACK applies exactly once and read resolves bytes; no automatic retry', () => {
  const m=fresh(10);m.flush();m.loseNextAck=true;const seq=m.sequence;
  const reply=m.handle('/kv/aa','PUT',new Uint8Array([42]));assert.equal(reply.body.status,'Indeterminate');assert.equal(m.sequence,seq+1);assert.equal(m.read('aa').body.value_hex,'2a');assert.equal(m.lostReplies,1);
});
test('DEMO: crash/replay reconstructs active + queued WAL and keeps sequence; shutdown/restart works', () => {
  const m=fresh(11);m.flush();m.write('bb','ff00');m.scheduleFlush();m.write('cc','');const before=data(m).sort(),seq=m.sequence;
  m.restart(true);assert.deepEqual(data(m).sort(),before);assert.equal(m.sequence,seq);assert.equal(m.jobs.length,0);
  assert.equal(m.handle('/shutdown','POST').body.shutdown,true);assert.equal(m.handle('/health').code,503);m.restart();assert.equal(m.handle('/health').body.ready,true);assert.equal(m.read('cc').body.value_hex,'');
});
test('DEMO: stop/slow/catchup/manual election and no-quorum commit freeze', () => {
  const m=fresh(12);m.setPeer(2,'down');const checkpoint=m.peers[2].application;
  for(let i=0;i<12;i++)m.step();assert.equal(m.peers[2].application,checkpoint);assert.ok(m.peers[2].pending>0);
  m.setPeer(2,'recover');m.scenario='quiet';for(let i=0;i<35;i++)m.step();assert.equal(m.peers[2].application,m.replicaIndex);
  m.setPeer(0,'down');assert.equal(m.leader,null);const index=m.replicaIndex;for(let i=0;i<5;i++)m.step();assert.equal(m.replicaIndex,index);
  m.setPeer(1,'elect');assert.equal(m.leader,1);m.setPeer(2,'down');m.scenario='flash-sale';for(let i=0;i<5;i++)m.step();assert.equal(m.replicaIndex,index);
  m.setPeer(1,'down');assert.equal(m.replicaApplied,null);assert.ok(m.peers.every(p=>!p.available));
});
test('DEMO: 1000 manual overwrite/flush cycles stay physically bounded and recover latest bytes', () => {
  const m=fresh(13);m.flush();
  for(let i=0;i<1000;i++){assert.equal(m.write('aabb',encode(String(i))).code,200);m.flush();assert.ok(m.tables.length<=12);assert.ok(m.tables.reduce((n,t)=>n+t.bytes,0)<=8*1024*1024);assert.ok(m.wal.length<=96);}
  m.restart(true);assert.equal(m.read('aabb').body.value_hex,encode('999'));assert.ok(m.events.length<=128);assert.ok(m.history.length<=120);
});
test('DEMO: long evolving workload stays within key/byte/history/cache/queue/table bounds', () => {
  const m=fresh(14);for(let i=0;i<600;i++)m.step();
  assert.ok(m.logical.size<=256);assert.ok(m.bytesUsed()<=2097152);assert.ok(m.history.length<=120);assert.ok(m.events.length<=128);assert.ok(m.cache.size<=16);assert.ok(m.jobs.length<=2);assert.ok(m.tables.length<=12);
});
test('DEMO: wrong methods never mutate seed/reset/shutdown or sequence', () => {
  const m=fresh(15);const seq=m.sequence;
  for(const path of ['/seed','/reset','/flush','/compact','/shutdown'])assert.equal(m.handle(path,'GET').code,405);
  assert.equal(m.handle('/health','POST').code,405);assert.equal(m.sequence,seq);assert.equal(m.online,true);
});
test('DEMO ISOLATION: every synthetic endpoint + lifecycle/scenario controls works with fetch forbidden', async t => {
  let fetches=0;t.mock.method(globalThis,'fetch',()=>{fetches++;throw new Error('Synthetic transport must not fetch');});changeMode('demo');resetDemo(16);
  t.after(()=>changeMode('live'));
  for(const path of ['/health','/stats','/events','/keys','/capabilities','/replication'])assert.equal((await request(path,signal())).status,'Success');
  await request('/kv/ff',signal(),'PUT',new Uint8Array([0,255]));assert.equal((await request('/kv/ff',signal())).value_hex,'00ff');
  await request('/kv/ff',signal(),'DELETE');assert.equal((await request('/kv/ff',signal())).status,'NotFound');
  for(const path of ['/flush','/seed','/flush','/compact','/reset','/shutdown'])assert.equal((await request(path,signal(),'POST')).status,'Success');
  demoAction(m=>m.restart());demoAction(m=>m.setScenario('slow-peer'));demoAction(m=>m.step());demoAction(m=>m.setPeer(1,'down'));demoAction(m=>m.setPeer(1,'recover'));demoAction(m=>m.setPeer(1,'elect'));
  assert.equal((await request('/replication',signal())).peers.length,3);assert.equal(fetches,0);
});
test('DEMO ISOLATION: aborted call cannot apply; explicit mutation updates paused chart', async t=>{
  t.mock.method(globalThis,'fetch',()=>{throw new Error('forbidden');});changeMode('demo');resetDemo(17);t.after(()=>changeMode('live'));
  const before=demoModel().sequence,controller=new AbortController();controller.abort();
  await assert.rejects(request('/kv/aa',controller.signal,'PUT',new Uint8Array([2])),ApiError);assert.equal(demoModel().sequence,before);
  const history=demoModel().history.length;demoRequest('/kv/aa','PUT',new Uint8Array([2]));assert.equal(demoModel().history.length,history+1);assert.equal(demoModel().history.at(-1).writes,1);assert.equal(demoModel().running,false);
});
test('MODE ISOLATION: Live never falls back; mode captured for an outstanding read', async t=>{
  changeMode('live');let resolve;let calls=0;t.mock.method(globalThis,'fetch',()=>{calls++;return new Promise(r=>resolve=r);});
  const pending=request('/health',signal());changeMode('demo');resolve(new Response(JSON.stringify({status:'Success',source:'live'})));assert.equal((await pending).source,'live');assert.equal(calls,1);
  changeMode('live');t.mock.method(globalThis,'fetch',async()=>{throw new TypeError('live offline');});await assert.rejects(request('/health',signal()),/Engine unavailable/);assert.equal(demoModel().online,true);
});

test('DEMO: seeded paused state immediately admits seed; metadata polling preserves timeline', () => {
  const m=fresh(23);assert.equal(m.jobs.length,0);assert.equal(m.handle('/seed','POST').body.completed_keys,8);
  const events=structuredClone(m.events),sequence=m.sequence;
  for(let i=0;i<40;i++)for(const path of ['/health','/stats','/capabilities','/events','/keys','/replication'])assert.equal(m.handle(path).code,200);
  assert.deepEqual(m.events,events);assert.equal(m.sequence,sequence);assert.equal(m.counters.stats.requests,40);
});
