// Client boundary fixtures only. No real server, crash or storage failure is exercised.
import test from 'node:test';
import assert from 'node:assert/strict';
import { request, ApiError, bytes, hex, decoded } from '../test-results/api-boundary/api.js';

const signal = () => new AbortController().signal;
const response = (body, status = 200) => new Response(typeof body === 'string' ? body : JSON.stringify(body), { status });
function fixture(t, implementation) {
  const calls = [];
  t.mock.method(globalThis, 'fetch', async (...args) => { calls.push(args); return implementation(...args); });
  t.after(() => { assert.equal(calls.length, 1, 'exactly one fetch; no automatic retry'); t.mock.restoreAll(); });
  return calls;
}
function errorCheck(uncertain, pattern) {
  return error => { assert.ok(error instanceof ApiError); assert.equal(error.uncertain, uncertain); assert.match(error.message, pattern); return true; };
}

test('CLIENT FIXTURE: preserves u64 sequence and does not alter number-like strings', async t => {
  fixture(t, () => response('{"status":"Success","sequence":18446744073709551615,"durable":true,"label":"9007199254740993"}'));
  const reply = await request('/kv/61', signal(), 'PUT', bytes('v', 'text', 65536));
  assert.equal(reply.sequence, '18446744073709551615');
  assert.equal(reply.label, '9007199254740993');
});
test('CLIENT FIXTURE: empty key and value are a zero-byte PUT with explicit mutation header', async t => {
  const calls = fixture(t, () => response({ status: 'Success', sequence: 1, durable: true }));
  await request('/kv/', signal(), 'PUT', bytes('', 'hex', 65536));
  assert.equal(calls[0][0], '/v1/kv/');
  assert.equal(calls[0][1].headers['X-Stratum-Demo'], '1');
  assert.equal(calls[0][1].body.size, 0);
  assert.equal(calls[0][1].method, 'PUT');
});
test('CLIENT FIXTURE: empty GET value remains present', async t => {
  const calls = fixture(t, () => response({ status: 'Success', key_hex: '', value_hex: '', value_bytes: 0 }));
  const reply = await request('/kv/', signal());
  assert.equal(reply.status, 'Success'); assert.equal(reply.value_hex, ''); assert.equal(reply.value_bytes, 0);
  assert.equal(calls[0][1].headers['X-Stratum-Demo'], undefined);
});
test('CLIENT FIXTURE: NotFound GET is separate from empty success', async t => {
  fixture(t, () => response({ status: 'NotFound', error: 'key absent' }, 404));
  const reply = await request('/kv/61', signal());
  assert.equal(reply.status, 'NotFound'); assert.equal(reply.value_hex, undefined);
});
for (const path of ['/seed', '/reset']) test(`CLIENT FIXTURE: ${path} retains non-atomic partial completion`, async t => {
  fixture(t, () => response({ status: 'Rejected', error: 'admission limit', completed_keys: 3, atomic: false }, 503));
  await assert.rejects(request(path, signal(), 'POST'), error => {
    assert.ok(error instanceof ApiError); assert.equal(error.uncertain, false);
    assert.equal(error.reply.completed_keys, 3); assert.equal(error.reply.atomic, false);
    assert.equal(error.reply.status, 'Rejected'); assert.match(error.message, /Completed 3 of 8 keys; non-atomic/); return true;
  });
});
for (const [status, uncertain, code] of [['Rejected', false, 503], ['Indeterminate', true, 500], ['Failure', true, 500]]) {
  test(`CLIENT FIXTURE: ${status} mutation uncertainty=${uncertain}`, async t => {
    fixture(t, () => response({ status, error: 'fixture only' }, code));
    await assert.rejects(request('/kv/61', signal(), 'DELETE'), errorCheck(uncertain, new RegExp(status)));
  });
}
for (const [name, body] of [['truncated JSON', '{"status":'], ['HTML proxy error', '<html>gateway failed</html>'], ['missing status', '{}'], ['wrong status type', '{"status":42}'], ['incomplete durable ACK', '{"status":"Success"}']]) {
  test(`CLIENT FIXTURE: ${name} leaves mutation outcome unknown`, async t => {
    fixture(t, () => response(body));
    await assert.rejects(request('/kv/61', signal(), 'PUT', bytes('v', 'text', 65536)), errorCheck(true, /Outcome unknown/));
  });
}
test('CLIENT FIXTURE: lost mutation reply does not retry', async t => {
  fixture(t, () => { throw new TypeError('fixture connection loss'); });
  await assert.rejects(request('/kv/61', signal(), 'DELETE'), errorCheck(true, /Outcome unknown/));
});
test('CLIENT FIXTURE: body read failure after headers is uncertain', async t => {
  fixture(t, () => ({ ok: true, status: 200, text: async () => { throw new Error('fixture body loss'); } }));
  await assert.rejects(request('/kv/61', signal(), 'DELETE'), errorCheck(true, /Outcome unknown/));
});
test('CLIENT FIXTURE: timeout uses 12000ms deadline and never resends mutation', async t => {
  t.mock.method(AbortSignal, 'timeout', duration => { assert.equal(duration, 12000); return AbortSignal.abort(new DOMException('fixture deadline', 'TimeoutError')); });
  fixture(t, (_url, options) => { options.signal.throwIfAborted(); throw new Error('Expected timeout'); });
  await assert.rejects(request('/kv/61', signal(), 'DELETE'), errorCheck(true, /Outcome unknown/));
});
test('CLIENT FIXTURE: caller cancellation stops waiting, no mutation retry', async t => {
  const controller = new AbortController();
  fixture(t, (_url, options) => new Promise((_resolve, reject) => {
    options.signal.addEventListener('abort', () => reject(options.signal.reason), { once: true });
    queueMicrotask(() => controller.abort());
  }));
  await assert.rejects(request('/kv/61', controller.signal, 'DELETE'), errorCheck(true, /Outcome unknown/));
});
test('CLIENT FIXTURE: lost read reply is unavailable, not mutation uncertainty', async t => {
  fixture(t, () => { throw new TypeError('fixture offline'); });
  await assert.rejects(request('/kv/61', signal()), errorCheck(false, /Engine unavailable/));
});
test('CLIENT FIXTURE: unready health remains inspectable', async t => {
  fixture(t, () => response({ status: 'Success', live: true, ready: false, readiness_reason: 'fixture degraded' }, 503));
  const reply = await request('/health', signal()); assert.equal(reply.ready, false); assert.equal(reply.live, true);
});
test('pure encoding: exact binary, empty, malformed hex, UTF-8 and byte limits', () => {
  assert.equal(hex(bytes('ff0080', 'hex', 3)), 'ff0080'); assert.equal(decoded('ff0080'), null);
  assert.equal(decoded(''), ''); assert.equal(hex(bytes('', 'text', 0)), '');
  assert.throws(() => bytes('f', 'hex', 256), /even number/);
  assert.throws(() => bytes('gg', 'hex', 256), /hexadecimal/);
  assert.throws(() => bytes('é'.repeat(129), 'text', 256), /258/);
  assert.equal(bytes('é'.repeat(128), 'text', 256).length, 256);
  assert.throws(() => bytes('a'.repeat(65537), 'text', 65536), /maximum/);
});

for (const path of ['/seed', '/reset', '/flush', '/compact', '/shutdown']) test(`CLIENT FIXTURE: incomplete ${path} acknowledgment is uncertain`, async t => {
  fixture(t, () => response({ status: 'Success' }));
  await assert.rejects(request(path, signal(), 'POST'), errorCheck(true, /Outcome unknown/));
});
for (const [path, fields] of [
  ['/seed', { completed_keys: 8, atomic: false, last_sequence: 8 }],
  ['/reset', { completed_keys: 8, atomic: false, last_sequence: 16 }],
  ['/flush', { scheduled: true, completed: true, installed_delta: 1, snapshot: {} }],
  ['/compact', { scheduled: false, completed: true, installed_delta: 0, snapshot: {} }],
  ['/shutdown', { shutdown: true }],
]) test(`CLIENT FIXTURE: valid ${path} acknowledgment remains usable`, async t => {
  fixture(t, () => response({ status: 'Success', ...fields }));
  const reply = await request(path, signal(), 'POST');
  assert.equal(reply.status, 'Success');
  for (const [key, value] of Object.entries(fields)) assert.deepEqual(reply[key], value);
});
