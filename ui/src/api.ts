import { currentMode, demoRequest } from './demo/store.js';
export type Reply = { status: string; error?: string; [key: string]: unknown };
export type AdmissionSnapshot = {
  scope: string;
  accounting: string;
  reserved_requests: number | string;
  reserved_bytes: number | string;
  disk_reserved_bytes: number | string;
  directory_allowance_bytes: number | string;
  inventory_complete: boolean;
  reservation_headroom_bytes: number | string | null;
  mode: string;
  rejected_mutations: number | string;
  lost_mutation_responses: number | string;
  uncertain_storage_results: number | string;
  last_rejection_or_inventory_error: string | null;
  storage_calls_in_flight: number | string;
  response_credit_held: boolean;
};
export type Snapshot = {
  admission?: AdmissionSnapshot | null;
  last_sequence: number | string; ready: boolean;
  usage: { active_payload_bytes: number; immutable_payload_bytes: number; generations: number; pending: number; charged_index_bytes: number; charged_filter_bytes: number };
  maintenance: { prepared: number; installed: number; failed: number; output_bytes: number; input_records: number; output_records: number; counters_incomplete: boolean };
  unavailable: Record<string, unknown>;
  requests: Record<string, { requests: number; succeeded: number; not_found: number; rejected: number; failed: number }>;
  tables: { id: number | string; level: number; bytes: number; records: number }[];
};
export class ApiError extends Error {
  constructor(message: string, public uncertain: boolean, public reply?: Reply, public httpStatus?: number) { super(message); }
}
// Preserve integers beyond JavaScript's exact range, including u64 sequences.
function parse(text: string): Reply {
  return JSON.parse(text.replace(/"(?:[^"\\]|\\.)*"|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/g, token => {
    if (/^-?\d+$/.test(token) && !Number.isSafeInteger(Number(token))) return JSON.stringify(token);
    return token;
  }));
}
export async function request(path: string, signal: AbortSignal, method = 'GET', body?: Uint8Array): Promise<Reply> {
  const transport = currentMode(); // Capture once; never fallback or consult the mode again mid-operation.
  const mutation = method !== 'GET';
  const timeout = AbortSignal.timeout(12000);
  let reply: Reply;
  let response: Response;
  try {
    signal.throwIfAborted();
    if (transport === 'demo') {
      const simulated = demoRequest(path, method, body);
      response = new Response(JSON.stringify(simulated.body), { status: simulated.code });
    } else response = await fetch('/v1' + path, { method, signal: AbortSignal.any([signal, timeout]), cache: 'no-store',
      headers: mutation ? { 'X-Stratum-Demo': '1', ...(method === 'PUT' ? { 'Content-Type': 'application/octet-stream' } : {}) } : {},
      body: body ? new Blob([new Uint8Array(body)]) : undefined });
    reply = parse(await response.text());
    if (!reply || typeof reply.status !== 'string') throw new Error('Invalid API reply');
    if (mutation && reply.status === 'Success') {
      const unsigned = (value: unknown) => typeof value === 'number' ? Number.isSafeInteger(value) && value >= 0 : typeof value === 'string' && /^(0|[1-9][0-9]*)$/.test(value);
      const valid = path.startsWith('/kv/') ? reply.durable === true && unsigned(reply.sequence)
        : path === '/seed' || path === '/reset' ? reply.completed_keys === 8 && reply.atomic === false && unsigned(reply.last_sequence)
        : path === '/flush' || path === '/compact' ? typeof reply.scheduled === 'boolean' && reply.completed === true && unsigned(reply.installed_delta) && typeof reply.snapshot === 'object' && reply.snapshot !== null
        : path === '/shutdown' ? reply.shutdown === true : false;
      if (!response.ok || !valid) throw new Error('Incomplete mutation acknowledgment');
    }

  } catch {
    throw new ApiError(mutation ? 'Reply unavailable. Outcome unknown: the write may have committed. Read the key and inspect the engine before another explicit attempt. No retry was sent.' : 'Engine unavailable or request cancelled. Check the local server, then reconnect.', mutation);
  }
  if (response.status === 404 && reply.status === 'NotFound') return reply;
  if (path === '/health' && reply.status === 'Success') return reply;
  if (!response.ok || reply.status !== 'Success') {
    const uncertain = mutation && ['Indeterminate', 'Failure'].includes(reply.status);
    throw new ApiError(`${reply.status}: ${reply.error ?? 'Request failed'}.${reply.completed_keys !== undefined ? ` Completed ${reply.completed_keys} of 8 keys; non-atomic operation, an applied prefix remains.` : ''}${uncertain ? ' Outcome may be uncertain; inspect before retrying. No retry was sent.' : ''}`, uncertain, reply, response.status);
  }
  return reply;
}
export function bytes(value: string, mode: string, limit: number): Uint8Array {
  if (mode === 'hex' && (!/^[0-9a-f]*$/i.test(value) || value.length % 2)) throw new Error('Hex must contain an even number of hexadecimal characters, without spaces.');
  const result = mode === 'hex' ? Uint8Array.from(value.match(/../g) ?? [], v => parseInt(v, 16)) : new TextEncoder().encode(value);
  if (result.length > limit) throw new Error(`Input is ${result.length.toLocaleString()} bytes; maximum is ${limit.toLocaleString()}.`);
  return result;
}
export const hex = (value: Uint8Array) => Array.from(value, b => b.toString(16).padStart(2, '0')).join('');
export function decoded(value: string) {
  try { return new TextDecoder('utf-8', { fatal: true }).decode(bytes(value, 'hex', 65536)); }
  catch { return null; }
}
