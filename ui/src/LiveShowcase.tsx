import { useEffect, useRef, useState } from 'react';
import { profiles, showcaseRequest, type Profile, type Showcase, type TrafficSample } from './showcase';
import Loading from './Loading';
import './showcase.css';
const number = (n: number) => n.toLocaleString(undefined, { maximumFractionDigits: 2 });
const latency = (n: number | null) => n === null ? '—' : `${n.toLocaleString(undefined, { maximumFractionDigits: 3 })} ms`;
export default function LiveShowcase({ page, pickKey, refresh }: { page: string; pickKey: (key: string) => void; refresh: () => void }) {
  const [data, setData] = useState<Showcase>(); const [profile, setProfile] = useState<Profile>('steady');
  const [error, setError] = useState(''); const [waiting, setWaiting] = useState(false); const [filter, setFilter] = useState('');
  const [selected, setSelected] = useState<string>(); const [observed, setObserved] = useState('');
  const firstSnapshot = useRef(true); const lock = useRef(false); const current = useRef<AbortController | undefined>(undefined); const mounted = useRef(true);
  const fresh = useRef(refresh); fresh.current = refresh;
  async function load(action?: 'start' | 'pause' | 'step') {
    if (lock.current) return;
    lock.current = true; const controller = new AbortController(); current.current = controller;
    if (action) setWaiting(true);
    try {
      const next = await showcaseRequest(controller.signal, action ? { action, ...(action === 'pause' ? {} : { profile }) } : undefined);
      if (mounted.current) { setData(next); if (firstSnapshot.current) { setProfile(next.profile); firstSnapshot.current = false; } setError(''); setObserved(new Date().toLocaleTimeString()); if (action) fresh.current(); }
    } catch (e) { if (mounted.current && !controller.signal.aborted) setError((e as Error).message); }
    finally { lock.current = false; if (mounted.current) setWaiting(false); }
  }
  useEffect(() => {
    mounted.current = true; void load();
    const timer = window.setInterval(() => { if (!document.hidden) void load(); }, 2000);
    return () => { mounted.current = false; current.current?.abort(); window.clearInterval(timer); };
  }, []);
  const record = data?.records.find(r => r.key === selected);
  const catalog = data?.records.filter(r => `${r.key} ${r.kind}`.includes(filter.toLowerCase())) ?? [];
  return <section className="live-showcase" aria-label="Real traffic application">
    <div className="live-shop-heading"><div><h2>A working shop, backed by Stratum</h2><span className="source-caption">Native shop application · real engine</span><p>Generated orders, carts and inventory become real key-value requests. Every result below comes from the Rust engine; charts measure local HTTP round trips.</p></div><span className="badge">{waiting ? 'Sending control…' : error ? 'Needs attention' : data ? data.running ? 'Traffic running' : data.busy ? 'Finishing request' : 'Traffic paused' : 'Connecting'}</span></div>
    <div className="live-shop-controls"><label>Application traffic<select aria-label="Application traffic" value={profile} disabled={waiting || !data} onChange={e => setProfile(e.target.value as Profile)}>{profiles.map(p => <option key={p.value} value={p.value}>{p.name}</option>)}</select></label><button className="primary" disabled={waiting || !data || Boolean(error)} onClick={() => void load('start')}>{data?.running ? 'Apply traffic profile' : 'Start real traffic'}</button><button className="secondary" disabled={waiting || !data} onClick={() => void load('pause')}>Pause traffic</button><button className="secondary" disabled={waiting || !data || data.running || data.busy || Boolean(error)} onClick={() => void load('step')}>One real operation</button><button className="secondary" disabled={waiting} onClick={() => void load()}>Refresh traffic</button></div>
    <p className="live-shop-description">{profiles.find(p => p.value === profile)?.description} {data && profile !== data.profile ? 'Press Start or Apply to activate this selection.' : ''} Traffic runs in the native application until paused, even if you leave this page or switch data sources.</p>
    {error && <div className="alert" role="alert"><strong>Traffic status unavailable</strong><p>{error} {data ? 'Retaining the last observed snapshot.' : ''}</p></div>}
    {!data && !error && <Loading label="Loading traffic application" rows={3}/>}
    {data && <>
      {data.last_error && <div className="alert" role="alert"><strong>{data.last_error.uncertain ? 'Engine outcome uncertain' : 'Application request failed'}</strong><p>{data.last_error.message}</p><small>{data.last_error.key} · No mutation retry. A subsequent explicit start/step first reconciles an uncertain key by reading it.</small></div>}
      <div className="live-shop-metrics"><div><span>Actual requests</span><strong>{number(data.operations.total)}</strong><small>{number(data.operations.reads)} reads · {number(data.operations.writes)} writes · {number(data.operations.deletes)} deletes</small></div><div><span>Measured request rate</span><strong>{number(data.rates.operations_per_second)} /s</strong><small>Trailing {number(data.rates.window_seconds)} seconds · attempted requests</small></div><div><span>Observed p95 latency</span><strong>{latency(data.latency.p95_ms)}</strong><small>Last {data.history.length}/120 requests, including errors</small></div><div><span>Errors / uncertain</span><strong>{data.operations.errors} / {data.operations.uncertain}</strong><small>Actual responses and transport outcomes</small></div></div>
      {['Overview','Activity','Storage'].includes(page) && <MeasuredHistory samples={data.history} startedAt={data.started_at}/>}
      {['Overview','Explorer','Walkthrough'].includes(page) && <div className="live-shop-catalog"><div className="field-heading"><h3>Application catalog</h3><span className="badge">48 known keys · not a scan</span></div><label htmlFor="live-catalog-filter">Find an order, cart or inventory key</label><input id="live-catalog-filter" value={filter} onChange={e => setFilter(e.target.value)} placeholder="Filter by key or kind" maxLength={100}/><div className="live-record-grid">{catalog.slice(0, 8).map(r => <button className="catalog-key" key={r.key} aria-pressed={selected === r.key} onClick={() => setSelected(r.key)}><code>{r.key}</code><small>{r.present === null ? 'Not yet observed / uncertain' : r.present ? `${r.value_bytes ?? 'Unknown'} bytes · present` : 'Observed missing'}</small></button>)}</div><small>{catalog.length} matches; showing up to 8. Records are last observed values, not an atomic snapshot. Use Explorer for a fresh read.</small>{record && <div className="live-record-detail"><h3>{record.key}</h3><pre>{record.present === null ? 'No confirmed observation yet.' : record.present === false ? 'The engine last returned NotFound or acknowledged a deletion.' : record.value === null ? `Exact bytes (hex): ${record.value_hex}` : JSON.stringify(record.value, null, 2)}</pre><button className="secondary" onClick={() => { pickKey(record.key_hex); window.requestAnimationFrame(() => { const editor = document.getElementById('key'); editor?.scrollIntoView({ block: 'center', behavior: 'instant' }); editor?.focus({ preventScroll: true }); }); }}>Inspect this key in Explorer ↗</button></div>}</div>}
      {page === 'Internals' && <p className="live-shop-description">The application sends one bounded request at a time: shop state → HTTP adapter → WAL sync → engine acknowledgment → measured result. Each key is independent; the application does not claim multi-key transactions. Engine memory/table counters below remain separate from client measurements.</p>}
      {page === 'Replication' && <p className="live-shop-description">Shop traffic uses the single-node HTTP database. The three-peer observations below describe a separate replicated laboratory; shop writes do not implicitly replicate.</p>}
      <small className="live-shop-footnote">Observed {observed} · uptime {number(data.elapsed_seconds)}s · measured client latency includes transport and errors, not individual storage-stage timing. Pause traffic before controlled walkthrough comparisons.</small>
    </>}
  </section>;
}
function MeasuredHistory({ samples, startedAt }: { samples: TrafficSample[]; startedAt: string }) {
  const [selection, setSelection] = useState<{ identity: string; elapsed: number } | null>(null);
  // Elapsed time is monotonic, millisecond-rounded and unique at the bounded
  // application rate, so it remains stable when older points roll out.
  const identity = (sample: TrafficSample) => JSON.stringify([startedAt, sample.elapsed_seconds, sample.operation, sample.key, sample.outcome, sample.sequence, sample.latency_ms, sample.error]);
  const selectedIndex = selection === null ? samples.length - 1 : samples.findIndex(sample => identity(sample) === selection.identity);
  const selected = selectedIndex >= 0 ? samples[selectedIndex] : undefined;
  const maximum = samples.reduce((value, sample) => Math.max(value, sample.latency_ms), 0);
  const domain = maximum === 0 ? 1 : niceUpperBound(maximum);
  const first = samples[0]?.elapsed_seconds ?? 0;
  const last = samples.at(-1)?.elapsed_seconds ?? 0;
  const x = (sample: TrafficSample) => samples.length === 1 || first === last ? 345 : 58 + (sample.elapsed_seconds - first) / (last - first) * 574;
  const y = (value: number) => 130 - value / domain * 104;
  const ticks = [0, domain / 2, domain];
  return <section className="history-chart live-history" aria-labelledby="live-history-title">
    <div className="chart-heading"><div><h3 id="live-history-title">Measured local HTTP latency</h3><p>One point per completed shop request; points are not connected or interpolated.</p></div><span className="badge">Measured HTTP · ms</span></div>
    {samples.length === 0 ? <>{selection !== null && <div className="live-history-expired" role="status"><p>The inspected sample at t+{axisElapsed(selection.elapsed)} s is no longer in the retained window. No replacement was selected.</p><button className="chart-latest" type="button" onClick={() => setSelection(null)}>Clear expired selection</button></div>}<p className="live-history-empty">No measured requests in the retained window. Start traffic or choose one real operation to collect a sample.</p></> : <>
      <p className="live-history-description" id="live-history-description">Vertical axis: client round-trip latency in milliseconds, from zero to {axisNumber(domain)} ms. Horizontal axis: elapsed seconds since the shop application started. Showing {samples.length} of at most 120 retained requests.</p>
      <div className="live-history-plot-scroll" tabIndex={0} role="region" aria-label="Scrollable measured HTTP latency plot">
      <svg className="live-history-plot" viewBox="0 0 660 174" role="img" aria-labelledby="live-history-title live-history-description">
        {ticks.map((tick, index) => { const position = y(tick); return <g key={index}><line x1="58" x2="632" y1={position} y2={position} className="live-chart-grid"/><text x="50" y={position + 4} textAnchor="end" className="live-chart-axis">{axisNumber(tick, domain)}</text></g>; })}
        <line x1="58" x2="58" y1="26" y2="130" className="live-chart-axis-line"/><line x1="58" x2="632" y1="130" y2="130" className="live-chart-axis-line"/>
        {last === first ? <text x="345" y="151" textAnchor="middle" className="live-chart-axis">t+{axisElapsed(first)} s · one observed time</text> : <><text x="58" y="151" className="live-chart-axis">t+{axisElapsed(first)} s</text><text x="632" y="151" textAnchor="end" className="live-chart-axis">t+{axisElapsed(last)} s</text></>}
        <text x="345" y="169" textAnchor="middle" className="live-chart-axis-title">Elapsed time · seconds</text><text x="14" y="79" textAnchor="middle" className="live-chart-axis-title" transform="rotate(-90 14 79)">Latency · ms</text>
        {samples.map(sample => <circle key={identity(sample)} cx={x(sample)} cy={y(sample.latency_ms)} r={identity(sample) === selection?.identity || (selection === null && sample === selected) ? 5 : 3.5} className="live-chart-point"><title>{"t+" + sample.elapsed_seconds + " s · " + latency(sample.latency_ms) + " · " + sample.operation + " · " + sample.outcome}</title></circle>)}
      </svg>
      </div>
      {selected ? <div className="live-history-inspector">
        <label htmlFor="live-history-sample">Inspect retained request {selectedIndex + 1} of {samples.length}</label>
        <input id="live-history-sample" aria-describedby="live-history-description" aria-valuetext={"Request at elapsed " + selected.elapsed_seconds + " seconds"} type="range" min="0" max={samples.length - 1} value={selectedIndex} onChange={event => { const sample = samples[Number(event.target.value)]; setSelection({ identity: identity(sample), elapsed: sample.elapsed_seconds }); }}/>
        <button className="chart-latest" type="button" onClick={() => setSelection(null)}>Latest request</button>
        <dl className="live-sample-detail">
          <div><dt>Client round trip</dt><dd>{latency(selected.latency_ms)}</dd></div><div><dt>Sample identity</dt><dd>t+{axisElapsed(selected.elapsed_seconds)} s</dd></div>
          <div><dt>Operation / outcome</dt><dd>{selected.operation} · {selected.outcome}</dd></div><div><dt>Key</dt><dd><code>{selected.key}</code></dd></div>
          <div><dt>Sequence</dt><dd>{selected.sequence ?? "Not provided"}</dd></div><div><dt>Durability</dt><dd>{selected.durable === null ? "Not applicable / not reported" : selected.durable ? "Durable acknowledgment" : "Not durable"}</dd></div>
          {selected.error && <div><dt>Request detail</dt><dd>{selected.error}</dd></div>}
        </dl>
      </div> : <div className="live-history-expired" role="status"><p>The inspected sample (t+{axisElapsed(selection!.elapsed)} s) expired from the 120-request window. No different request was selected.</p><button className="chart-latest" type="button" onClick={() => setSelection(null)}>Inspect latest request</button></div>}
      <p className="live-history-note">Client-observed HTTP round-trip time includes local transport and engine response. It is not WAL, fsync, or individual storage-stage timing.</p>
    </>}
  </section>;
}
function niceUpperBound(value: number) {
  if (!Number.isFinite(value) || value <= 0) return 1;
  const magnitude = 10 ** Math.floor(Math.log10(value));
  const scaled = value / magnitude;
  const upper = (scaled <= 1 ? 1 : scaled <= 2 ? 2 : scaled <= 5 ? 5 : 10) * magnitude;
  return Number.isFinite(upper) ? upper : value;
}
function axisNumber(value: number, domain = value) {
  const precision = domain > 0 && domain < 1 ? Math.min(9, Math.max(3, Math.ceil(-Math.log10(domain)) + 2)) : 2;
  return value.toLocaleString(undefined, { maximumFractionDigits: precision });
}
function axisElapsed(value: number) { return value.toLocaleString(undefined, { maximumFractionDigits: 3 }); }
