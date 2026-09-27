import { DemoModel } from './model.js';
export type DataMode = 'live' | 'demo';
let mode: DataMode = typeof window !== 'undefined' && new URLSearchParams(window.location.search).get('mode') === 'demo' ? 'demo' : 'live';
let model: DemoModel | undefined;
let revision = 0;
const listeners = new Set<() => void>();
export const currentMode = () => mode;
export const demoModel = () => model ??= new DemoModel();
export const getRevision = () => revision;
export const subscribeDemo = (listener: () => void) => { listeners.add(listener); return () => { listeners.delete(listener); }; };
export function publishDemo() { revision++; for (const listener of listeners) listener(); }
export function changeMode(next: DataMode) {
  if (model) model.running = false;
  mode = next;
  if (typeof window !== 'undefined') { const url = new URL(window.location.href); url.searchParams.set('mode', next); window.history.replaceState(null, '', url); }
  publishDemo();
}
export function resetDemo(seed: number) { model = new DemoModel(seed); publishDemo(); }
export function demoAction(action: (model: DemoModel) => void) { const m = demoModel(); const before: [number,number,number,number,number,number] = [m.reads,m.writes,m.deletes,m.rejected,m.hits,m.misses]; const last=m.history.at(-1); action(m); if(m.history.at(-1)===last)m.sample(...before); publishDemo(); }
export function demoRequest(path: string, method: string, body?: Uint8Array) { const m=demoModel(); const before: [number,number,number,number,number,number]=[m.reads,m.writes,m.deletes,m.rejected,m.hits,m.misses]; const result = m.handle(path, method, body); if(method!=='GET')m.sample(...before); publishDemo(); return result; }
