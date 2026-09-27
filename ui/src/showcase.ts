export type Profile = 'steady' | 'burst' | 'read-heavy' | 'churn';
export type TrafficSample = { elapsed_seconds: number; operation: string; key: string; latency_ms: number; outcome: string; durable: boolean | null; sequence: string | null; error: string | null };
export type ShopRecord = { key: string; key_hex: string; kind: string; present: boolean | null; value: unknown; value_hex: string | null; value_bytes: number | null };
export type Showcase = {
  schema_version: 1; source: 'real_engine'; application: 'local_shop'; running: boolean; busy: boolean; profile: Profile;
  backend_url: string; started_at: string; elapsed_seconds: number;
  operations: { total: number; reads: number; writes: number; deletes: number; errors: number; uncertain: number };
  rates: { window_seconds: number; operations_per_second: number };
  latency: { last_ms: number | null; mean_ms: number | null; p95_ms: number | null; scope: string };
  history: TrafficSample[]; records: ShopRecord[];
  last_error: null | { message: string; uncertain: boolean; key: string; operation: string };
};
const object = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v);
const count = (v: unknown) => typeof v === 'number' && Number.isSafeInteger(v) && v >= 0;
const measured = (v: unknown) => typeof v === 'number' && Number.isFinite(v) && v >= 0;
const nullable = (v: unknown) => v === null || measured(v);
const text = (v: unknown): v is string => typeof v === 'string' && v.length <= 8192;
const hex = (v: unknown): v is string => text(v) && /^[0-9a-f]*$/.test(v) && v.length % 2 === 0;
export const profiles: { value: Profile; name: string; description: string }[] = [
  { value: 'steady', name: 'Shop day', description: 'About 2 requests/s, mixing browsing with order and inventory updates.' },
  { value: 'burst', name: 'Checkout bursts', description: 'Up to 10 requests/s for short bursts, with quieter intervals and hot keys.' },
  { value: 'read-heavy', name: 'Browse & discover', description: 'About 4 requests/s, mostly reading the catalog with occasional updates.' },
  { value: 'churn', name: 'Cart turnover', description: 'About 3 requests/s, creating and deleting carts alongside reads.' },
];
export function parseShowcase(v: unknown): Showcase {
  const invalid = () => { throw new Error('Invalid showcase observations. No replacement metrics were generated.'); };
  if (!object(v) || v.schema_version !== 1 || v.source !== 'real_engine' || v.application !== 'local_shop' || typeof v.running !== 'boolean' || typeof v.busy !== 'boolean' || !profiles.some(p => p.value === v.profile) || !text(v.backend_url) || !text(v.started_at) || !measured(v.elapsed_seconds)) return invalid();
  if (!object(v.operations) || !['total','reads','writes','deletes','errors','uncertain'].every(k => count((v.operations as Record<string, unknown>)[k]))) return invalid();
  if (!object(v.rates) || !measured(v.rates.window_seconds) || !measured(v.rates.operations_per_second) || !object(v.latency) || !['last_ms','mean_ms','p95_ms'].every(k => nullable((v.latency as Record<string, unknown>)[k])) || !text(v.latency.scope)) return invalid();
  if (!Array.isArray(v.history) || v.history.length > 120 || !v.history.every(s => object(s) && measured(s.elapsed_seconds) && text(s.operation) && text(s.key) && measured(s.latency_ms) && text(s.outcome) && (s.durable === null || typeof s.durable === 'boolean') && (s.sequence === null || typeof s.sequence === 'string' && /^\d+$/.test(s.sequence)) && (s.error === null || text(s.error)))) return invalid();
  if (!Array.isArray(v.records) || v.records.length > 48 || !v.records.every(r => object(r) && text(r.key) && hex(r.key_hex) && r.key_hex.length <= 512 && text(r.kind) && (r.present === null || typeof r.present === 'boolean') && (r.value_hex === null || hex(r.value_hex) && r.value_hex.length <= 131072) && (r.value_bytes === null || count(r.value_bytes)))) return invalid();
  if (v.last_error !== null && (!object(v.last_error) || !text(v.last_error.message) || typeof v.last_error.uncertain !== 'boolean' || !text(v.last_error.key) || !text(v.last_error.operation))) return invalid();
  return v as Showcase;
}
export async function showcaseRequest(signal: AbortSignal, control?: { action: 'start' | 'pause' | 'step'; profile?: Profile }): Promise<Showcase> {
  let response: Response;
  try {
    response = await fetch(`/showcase/${control ? 'control' : 'status'}`, {
      method: control ? 'POST' : 'GET', cache: 'no-store', signal: AbortSignal.any([signal, AbortSignal.timeout(12000)]),
      ...(control ? { headers: { 'Content-Type': 'application/json', 'X-Stratum-Demo': '1' }, body: JSON.stringify(control) } : {}),
    });
  } catch {
    throw new Error(control ? 'Control reply unavailable. Traffic may already have started or paused. Refresh its status before sending another command; no retry was sent.' : 'Traffic application unavailable. Start tools/showcase.py, then reconnect.');
  }
  if (!response.ok) throw new Error(`Traffic application returned HTTP ${response.status}. Refresh to inspect its state.`);
  try { return parseShowcase(await response.json()); }
  catch (error) { throw new Error(control ? `Control outcome unconfirmed. Refresh before another command. ${(error as Error).message}` : (error as Error).message); }
}
