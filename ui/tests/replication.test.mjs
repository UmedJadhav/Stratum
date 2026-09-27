// Read-only client fixtures; no real peer process or election is exercised.
import test from 'node:test';
import assert from 'node:assert/strict';
import { replicationReply } from '../test-results/api-boundary/replication.js';
import { request, ApiError } from '../test-results/api-boundary/api.js';
const base = { status: 'Success', configured: false, mode: 'fixed_three_member_loopback', election_control: 'manual', cluster_id: null, peers: [] };
const cluster = () => ({ ...base, configured: true, cluster_id: '18446744073709551615', peers: [0,1,2].map(node => ({ node, address: `127.0.0.1:${39000+node}`, available: true, error: null, observation: { role: node === 0 ? 'Leader' : 'Follower', leader: 0, term: '9007199254740993', commit: '9', applied: '8', application: '7', pending_messages: '0' } })) });
test('REPLICATION FIXTURE: unconfigured is a valid empty configuration', () => { assert.equal(replicationReply(base).configured, false); });
test('REPLICATION FIXTURE: exact strings preserve term/cluster and distinct progress', () => {
  const result = replicationReply(cluster());
  assert.equal(result.cluster_id, '18446744073709551615'); assert.equal(result.peers[0].observation.term, '9007199254740993');
  assert.equal(result.peers[0].observation.commit, '9'); assert.equal(result.peers[0].observation.applied, '8'); assert.equal(result.peers[0].observation.application, '7');
});
test('REPLICATION FIXTURE: unavailable peer and unknown leader remain null', () => {
  const reply = cluster(); reply.peers[1] = { ...reply.peers[1], available: false, observation: null, error: 'peer deadline' }; reply.peers[2].observation.leader = null;
  const result = replicationReply(reply); assert.equal(result.peers[1].observation, null); assert.equal(result.peers[2].observation.leader, null);
});
for (const [name, mutate] of [
  ['too many peers', r => r.peers.push(r.peers[0])], ['missing peer', r => r.peers.pop()],
  ['unordered peer identity', r => r.peers.reverse()], ['numeric term', r => r.peers[0].observation.term = 4],
  ['invalid role', r => r.peers[0].observation.role = 'Healthy'], ['invented leader', r => r.peers[0].observation.leader = 3],
  ['negative index', r => r.peers[0].observation.commit = '-1'], ['oversized counter', r => r.peers[0].observation.applied = '18446744073709551616'],
  ['missing checkpoint', r => delete r.peers[0].observation.application], ['unavailable with invented observation', r => r.peers[0].available = false],
  ['unbounded error', r => r.peers[0].error = 'x'.repeat(1025)], ['wrong mode', r => r.mode = 'cloud'],
]) test(`REPLICATION FIXTURE: reject ${name}`, () => { const r = cluster(); mutate(r); assert.throws(() => replicationReply(r), /inspection contract/); });
test('REPLICATION FIXTURE: older 404 retains HTTP status as unsupported signal, one GET', async t => {
  const calls = []; t.mock.method(globalThis, 'fetch', async (...args) => { calls.push(args); return new Response(JSON.stringify({ status: 'UnknownCommand', error: 'unknown API path' }), { status: 404 }); });
  await assert.rejects(request('/replication', new AbortController().signal), e => e instanceof ApiError && e.httpStatus === 404 && e.uncertain === false);
  assert.equal(calls.length, 1); assert.equal(calls[0][0], '/v1/replication'); assert.equal(calls[0][1].method, 'GET'); assert.equal(calls[0][1].headers['X-Stratum-Demo'], undefined);
});
test('REPLICATION FIXTURE: transport failure is read-only uncertainty=false and one GET', async t => {
  let calls = 0; t.mock.method(globalThis, 'fetch', async () => { calls++; throw new TypeError('fixture offline'); });
  await assert.rejects(request('/replication', new AbortController().signal), e => e instanceof ApiError && e.uncertain === false && e.httpStatus === undefined); assert.equal(calls, 1);
});
