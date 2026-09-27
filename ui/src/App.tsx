import { useEffect, useRef, useState } from 'react';
import { ApiError, bytes, decoded, hex, request, type Snapshot, type Reply } from './api';

import Companion from './Companion';
import Loading from './Loading';
import Icon, { type IconName } from './Icon';
import ThemeControl from './ThemeControl';
import DemoConsole from './demo/DemoConsole';
import LiveShowcase from './LiveShowcase';
import { changeMode, currentMode, type DataMode } from './demo/store';
import ReplicationView from './ReplicationView';
import { replicationReply, type ReplicationState } from './replication';

type ReadResult = { key: string; value: string | null };
type Page = 'Overview' | 'Explorer' | 'Walkthrough' | 'Storage' | 'Activity' | 'Internals' | 'Replication';
const pageCopy: Record<Page, { title: string; demoTitle?: string; live: string; demo: string }> = {
  Overview: {
    title: 'Engine overview',
    demoTitle: 'Model overview',
    live: 'Check readiness, the last observation, logical usage, and table inventory.',
    demo: 'Inspect modeled readiness, sequence, usage, and table inventory in browser memory.',
  },
  Explorer: {
    title: 'Key explorer',
    live: 'Read exact key bytes, then explicitly write a value or tombstone to the local engine.',
    demo: 'Read exact key bytes and explicitly change values in the isolated browser model.',
  },
  Walkthrough: {
    title: 'Storage walkthrough',
    live: 'Run seven explicit storage steps and inspect their engine replies. Writes are never retried automatically.',
    demo: 'Run seven storage steps in browser memory and compare the modeled outcomes.',
  },
  Storage: {
    title: 'Storage & maintenance',
    live: 'Inspect admission, memory accounting, and tables; explicitly request flush or compaction.',
    demo: 'Inspect modeled admission and table state; flush or compact only in browser memory.',
  },
  Activity: {
    title: 'Events & request outcomes',
    live: 'Review bounded engine events and session request counts with process-relative times.',
    demo: 'Review bounded model events and UI/API request counts; generated workload is excluded.',
  },
  Internals: {
    title: 'Storage internals',
    live: 'Explore storage concepts, reported API capabilities, and what this engine cannot observe.',
    demo: 'Explore modeled storage concepts and capability boundaries without calling the live API.',
  },
  Replication: {
    title: 'Peer observations',
    live: 'Inspect configured peer replies separately; they are not an atomic snapshot or proof of quorum.',
    demo: 'Inspect three simulated peers and exercise failure and election controls in browser memory.',
  },
};
const navigation: ReadonlyArray<readonly [Page, IconName]> = [
  ['Overview', 'overview'], ['Explorer', 'search'], ['Walkthrough', 'walkthrough'], ['Storage', 'storage'],
  ['Activity', 'activity'], ['Internals', 'internals'], ['Replication', 'replication'],
];
const format = (n: number | string | undefined) => n === undefined ? '—' : typeof n === 'string' ? n : n.toLocaleString();
const size = (n: number | undefined) => n === undefined ? '—' : n < 1024 ? `${n} B` : `${(n / 1024).toFixed(1)} KiB`;

export default function App() {
  const [mode, setMode] = useState<DataMode>(() => currentMode());
  const [generation, setGeneration] = useState(0);
  return <Workspace key={`${mode}-${generation}`} resetWorkspace={() => setGeneration(n => n + 1)} mode={mode} switchMode={next => { changeMode(next); setMode(next); }} />;
}
function Workspace({mode, switchMode, resetWorkspace}: { mode: DataMode; switchMode: (mode: DataMode) => void; resetWorkspace: () => void }) {
  const synthetic = mode === 'demo';
  const [page, setPage] = useState<Page>('Overview');
  const pageRef = useRef(page);
  pageRef.current = page;
  const [replication, setReplication] = useState<ReplicationState>({ loading: false, state: 'idle' });
  const [extra, setExtra] = useState<{ capabilities?: Reply; events?: Reply; keys?: Reply }>({});
  const [snapshot, setSnapshot] = useState<Snapshot>();
  const [connection, setConnection] = useState('Connecting');
  const [reason, setReason] = useState('');
  const [updated, setUpdated] = useState('');
  const [busy, setBusy] = useState(false);
  const [refreshing, setRefreshing] = useState(false);
  const [manualRefresh, setManualRefresh] = useState(false);
  const [operation, setOperation] = useState('');
  const previousPage = useRef(page);
  const [key, setKey] = useState('demo/000');
  const [keyMode, setKeyMode] = useState('text');
  const [value, setValue] = useState('Hello, Stratum.');
  const [valueMode, setValueMode] = useState('text');
  const [result, setResult] = useState<ReadResult>();
  const [notice, setNotice] = useState<{ text: string; error: boolean; uncertain?: boolean }>();
  const [confirmDelete, setConfirmDelete] = useState(false);
  const lock = useRef(false);
  const active = useRef<AbortController | null>(null);
  const online = useRef(true);
  const mounted = useRef(true);

  async function readReplication(signal: AbortSignal) {
    setReplication(old => ({ ...old, loading: true }));
    try {
      const reply = replicationReply(await request('/replication', signal));
      if (!signal.aborted && mounted.current) setReplication({ data: reply, state: 'ready', loading: false, observedAt: new Date().toLocaleTimeString() });
    } catch (error) {
      if (mounted.current) setReplication(old => ({ ...old, loading: false, state: error instanceof ApiError && error.httpStatus === 404 ? 'unsupported' : 'error', error: (error as Error).message.slice(0, 1024) }));
    }
  }
  async function probeReplication() {
    if (lock.current || document.hidden || pageRef.current !== 'Replication') return;
    lock.current = true;
    const controller = new AbortController(); active.current = controller;
    try { await readReplication(controller.signal); } finally { lock.current = false; }
  }
  async function refresh(signal: AbortSignal) {
    const health = await request('/health', signal);
    const stats = await request('/stats', signal);
    const capabilities = await request('/capabilities', signal);
    const events = await request('/events', signal);
    const keys = await request('/keys', signal);
    if (signal.aborted || !mounted.current) return;
    setExtra({ capabilities, events, keys });
    setSnapshot(stats.snapshot as Snapshot);
    setConnection(health.ready ? 'Connected' : 'Unready');
    setReason(String(health.readiness_reason ?? ''));
    setUpdated(new Date().toLocaleTimeString());
    online.current = true;
    if (pageRef.current === 'Replication' && !document.hidden) await readReplication(signal);
  }
  async function reconnect(manual = false) {
    if (lock.current) return;
    lock.current = true; setRefreshing(true); setManualRefresh(manual);
    const controller = new AbortController(); active.current = controller;
    try { await refresh(controller.signal); }
    catch (e) { if (mounted.current && !controller.signal.aborted) { setConnection('Offline'); setReason((e as Error).message); online.current = false; } }
    finally { lock.current = false; if (mounted.current) { setRefreshing(false); setManualRefresh(false); } }
  }
  useEffect(() => {
    mounted.current = true;
    const initial = window.setTimeout(() => void reconnect(), 0);
    const timer = window.setInterval(() => { if (!document.hidden && online.current) void reconnect(); }, 5000);
    return () => { mounted.current = false; active.current?.abort(); window.clearInterval(timer); window.clearTimeout(initial); };
  }, []);

  useEffect(() => {
    if (page === 'Replication') void probeReplication();
  }, [page]);

  useEffect(() => {
    if (previousPage.current !== page) {
      window.scrollTo({ top: 0, behavior: 'instant' });
      previousPage.current = page;
    }
  }, [page]);

  async function operate(method: 'GET' | 'PUT' | 'DELETE') {
    if (lock.current) { setNotice({ text: synthetic ? 'Refreshing the browser model. Please try your action again in a moment.' : 'Refreshing the engine. Please try your action again in a moment.', error: false }); return; }
    let keyHex: string; let body: Uint8Array | undefined;
    try { keyHex = hex(bytes(key, keyMode, 256)); if (method === 'PUT') body = bytes(value, valueMode, 65536); }
    catch (e) { setNotice({ text: (e as Error).message, error: true }); return; }
    lock.current = true; setBusy(true); setOperation(method === 'GET' ? 'Reading key' : method === 'PUT' ? 'Writing value' : 'Writing tombstone'); setNotice(undefined); setConfirmDelete(false);
    const controller = new AbortController(); active.current = controller;
    try {
      const reply = await request(`/kv/${keyHex}`, controller.signal, method, body);
      if (method === 'GET') {
        setResult({ key: keyHex, value: reply.status === 'NotFound' ? null : String(reply.value_hex) });
        setNotice({ text: reply.status === 'NotFound' ? 'Key is missing. No value is stored for these bytes.' : `Read complete · ${reply.value_bytes} bytes returned.`, error: false });
      } else {
        setResult(undefined);
        setNotice({ text: `${method === 'PUT' ? 'Write' : 'Tombstone'} acknowledged · sequence ${reply.sequence} · ${synthetic ? 'in-memory simulated WAL' : 'synced WAL'}, visible to reads.`, error: false });
      }
      try { await refresh(controller.signal); }
      catch { setConnection('Offline'); online.current = false; setReason('Operation reply received, but the following telemetry refresh failed. Reconnect to inspect.'); }
    } catch (e) { setNotice({ text: (e as Error).message, error: true, uncertain: e instanceof ApiError && e.uncertain }); }
    finally { lock.current = false; setBusy(false); }
  }
  async function command(path: string, method = 'POST', body?: Uint8Array): Promise<Reply | undefined> {
    if (lock.current) { setNotice({ text: synthetic ? 'Refreshing the browser model. Please try your action again in a moment.' : 'Refreshing the engine. Please try your action again in a moment.', error: false }); return; }
    lock.current = true; setBusy(true); setOperation(`${method === 'GET' ? 'Reading' : 'Waiting for'} ${path.split('/')[1]} reply`); setNotice(undefined);
    const controller = new AbortController(); active.current = controller;
    try {
      const reply = await request(path, controller.signal, method, body);
      setNotice({ text: path === '/shutdown' ? synthetic ? 'Synthetic shutdown acknowledged. Use Restart simulation above; no terminal required.' : 'Shutdown acknowledged. Restart externally with the retained directory.' : reply.completed_keys !== undefined ? `Completed ${reply.completed_keys} of 8 keys · non-atomic · sequence ${reply.last_sequence}.` : reply.scheduled !== undefined ? `Scheduled: ${reply.scheduled} · completed: ${reply.completed} · installed delta: ${reply.installed_delta}.` : reply.sequence !== undefined ? `${synthetic ? 'Modeled acknowledgment · in-memory sequence' : 'Durable acknowledgment · sequence'} ${reply.sequence}.` : 'Read completed. The returned observation is shown below.', error: false });
      if (path === '/shutdown') { setConnection('Offline'); online.current = false; setReason(synthetic ? 'Synthetic browser model stopped. Use Restart simulation in the demo controls.' : 'Engine shut down by explicit request. Restart the same retained directory, then reconnect.'); }
      else try { await refresh(controller.signal); } catch { setConnection('Offline'); online.current = false; setReason('Operation reply received, but telemetry refresh failed. Reconnect to inspect.'); }
      return reply;
    } catch (e) { setNotice({ text: (e as Error).message, error: true, uncertain: e instanceof ApiError && e.uncertain }); }
    finally { lock.current = false; setBusy(false); }
  }
  const initialLoading = !snapshot && (connection === 'Connecting' || refreshing);
  const sourceName = synthetic ? 'Synthetic model' : 'Live engine';
  const freshness = replication.loading && page === 'Replication' ? 'Probing configured peers · read-only observations'
    : busy ? operation + ' · waiting for ' + (synthetic ? 'the model' : 'the engine')
    : refreshing ? (manualRefresh ? 'Connecting to ' : 'Refreshing ') + (synthetic ? 'the synthetic model' : 'engine observations') + (snapshot ? ' · previous snapshot stays visible' : '')
    : connection === 'Offline' ? synthetic
      ? (snapshot ? 'Last synthetic model snapshot at ' + updated + ' · simulation stopped' : 'Synthetic model stopped · no snapshot available')
      : (snapshot ? 'Last engine snapshot at ' + updated + ' · stale' : 'No engine snapshot available')
    : updated ? sourceName + ' snapshot received at ' + updated
    : 'Waiting for first ' + (synthetic ? 'synthetic' : 'engine') + ' snapshot';
  const writable = connection === 'Connected' && !busy;
  const readText = result?.value === null || result?.value === undefined ? null : decoded(result.value);
  return <div className="app">
    <a className="skip" href="#main">Skip to content</a>
    <aside className="rail">
      <a className="brand" href="#" onClick={e => { e.preventDefault(); setPage('Overview'); }}><span className="brand-mark">▱<br/>▱<br/>▱</span>stratum<span className="brand-dot">.</span></a>
      <div className="workspace"><span className="workspace-icon">S</span><div>{synthetic ? 'Synthetic workspace' : 'Local workspace'}<small>{synthetic ? 'Browser model · no backend' : 'Portable engine · API v1'}</small></div><span className="local-dot" /></div>
      <div className="nav-label">Workspace</div>
      <nav aria-label="Main navigation">{navigation.map(([name, icon]) => <button key={name} aria-current={page === name ? 'page' : undefined} onClick={() => setPage(name)}><span className="nav-icon"><Icon name={icon}/></span>{name}</button>)}</nav>
      <div className="rail-note"><h3>Small engine.<br/>Real guarantees.</h3><p>Explore durable storage, one key at a time.</p><div className="strata"><i/><i/><i/></div></div>
      <footer className="rail-footer"><span className="local-dot"/> {synthetic ? 'Synthetic demo' : 'Live local engine'} <span>v0.1</span></footer>
    </aside>
    <div className="workspace-main">
      <header className="topbar"><span>Workspace <span className="slash">/</span> <strong>{page}</strong></span><div className="topbar-controls"><label className="mode-control">Data source<select aria-label="Data source" value={mode} disabled={busy || refreshing || replication.loading} onChange={e=>{ active.current?.abort(); switchMode(e.target.value as DataMode); }}><option value="live">Live engine</option><option value="demo">Synthetic demo</option></select></label><ThemeControl/><div className={`connection ${connection.toLowerCase()}`}><i/>{connection}<span className="local-label">{synthetic ? 'Simulated' : '127.0.0.1'}</span></div></div></header>
      <main id="main" tabIndex={-1}>
        {synthetic && <div className="synthetic-boundary"><strong>Synthetic demo</strong><span>Every value, event, latency and peer below is simulated in this browser. Live storage is disconnected.</span></div>}
        <div className="page-heading"><div><h1>{synthetic ? pageCopy[page].demoTitle ?? pageCopy[page].title : pageCopy[page].title}</h1><p>{pageCopy[page][synthetic ? 'demo' : 'live']}</p></div><button className="secondary refresh-button" disabled={busy || refreshing || replication.loading} onClick={() => void reconnect(true)}><span aria-hidden="true" className={refreshing ? "refresh-icon spinning" : "refresh-icon"}><Icon name="refresh"/></span>{manualRefresh ? "Connecting…" : connection === 'Offline' ? 'Reconnect' : 'Refresh'}</button></div>
        <div className="sync-status"><span className={`sync-light ${busy || refreshing || replication.loading && page === 'Replication' ? 'is-working' : ''} ${connection === 'Offline' || connection === 'Unready' ? 'is-unavailable' : ''}`} aria-hidden="true"/><span>{freshness}</span></div>
        <span className="sr-only" role="status">{busy ? `${operation}. Waiting for the ${synthetic ? 'browser model' : 'engine'}.` : manualRefresh ? synthetic ? 'Refreshing synthetic model.' : 'Refreshing engine connection.' : ''}</span>
        {(connection === 'Offline' || connection === 'Unready') && <div className="alert" role="alert"><strong>{synthetic ? connection === 'Offline' ? 'Synthetic model stopped' : 'Synthetic model unready' : connection === 'Offline' ? 'Local engine unavailable' : 'Engine is live, but not ready'}</strong><p>{reason}</p><small>{snapshot ? 'Shown metrics are the last successful snapshot.' : 'No successful snapshot is available; readings are unavailable.'} Mutations are disabled.</small></div>}
        {!synthetic && import.meta.env.VITE_SHOWCASE_ENABLED && <LiveShowcase page={page} refresh={() => void reconnect()} pickKey={keyHex => { const text=decoded(keyHex); setKey(text ?? keyHex); setKeyMode(text===null?'hex':'text'); setResult(undefined); setNotice(undefined); setPage('Explorer'); }} />}
        {synthetic && <DemoConsole resetWorkspace={resetWorkspace} page={page} locked={busy || refreshing || replication.loading} refresh={() => void reconnect()} pickKey={keyHex => { const text=decoded(keyHex); setKey(text ?? keyHex); setKeyMode(text===null?'hex':'text'); setResult(undefined); setNotice(undefined); }} />}
        {page === 'Overview' ? <>
          <section className="panel" aria-label="Observation source and freshness">
            <div className="panel-heading">
              <div><h2>{synthetic ? 'Browser-only simulation' : connection === 'Connected' ? 'Engine connected' : connection === 'Unready' ? 'Engine not ready' : connection === 'Offline' ? 'Engine unavailable' : 'Waiting for first snapshot'}</h2><span className="source-caption">{synthetic ? 'Synthetic model' : 'Live engine observation'}</span></div>
              <span className="badge">{synthetic ? 'Simulated' : connection}</span>
            </div>
            <p className="muted">{synthetic
              ? 'Values on this view come from the isolated synthetic source; they are not measurements of the Rust engine.'
              : snapshot
                ? 'Last successful engine snapshot · ' + (updated || 'time unavailable') + (connection === 'Offline' ? ' · stale; retained during the outage' : refreshing ? ' · refresh in progress; previous snapshot retained' : '')
                : connection === 'Offline'
                  ? 'No successful engine snapshot is available. Readings are unavailable, not zero.'
                  : 'No successful engine snapshot has been received yet.'}</p>
          </section>
          <section className="metrics" aria-label={sourceName + ' metrics'}><Metric loading={initialLoading} label="Last sequence" value={format(snapshot?.last_sequence)} detail={sourceName + ' sequence'}/><Metric loading={initialLoading} label="Active payload" value={size(snapshot?.usage.active_payload_bytes)} detail="Logical bytes · not RSS"/><Metric loading={initialLoading} label={synthetic ? 'Modeled tables' : 'Table files'} value={format(snapshot?.tables.length)} detail={sourceName + ' inventory'}/><Metric loading={initialLoading} label="Installed outputs" value={format(snapshot?.maintenance.installed)} detail={synthetic ? 'Since this model started' : 'Since this engine opened'}/></section>
          <div className="overview-grid"><section className="panel"><div className="panel-heading"><div><h2>Table inventory</h2><span className="source-caption">{synthetic ? 'Modeled tables · browser memory' : 'On disk'}</span></div><span className="badge">{snapshot ? snapshot.tables.length + (synthetic ? ' modeled tables' : ' files') : synthetic ? 'Modeled tables unavailable' : 'Files unavailable'}</span></div>{initialLoading ? <Loading label="Loading table inventory" rows={4}/> : snapshot?.tables.length ? <div className="table-scroll"><table><thead><tr><th>Table</th><th>Level</th><th>Records</th><th>{synthetic ? 'Modeled bytes' : 'File size'}</th></tr></thead><tbody>{snapshot.tables.slice(0, 64).map(t => <tr key={t.id}><td className="mono">#{t.id}</td><td><span className="badge">L{t.level}</span></td><td>{format(t.records)}</td><td>{size(t.bytes)}</td></tr>)}</tbody></table>{snapshot.tables.length > 64 && <p className="muted">Showing the first 64 tables.</p>}</div> : <div className="empty"><span><Icon name="storage"/></span><h3>{snapshot ? synthetic ? 'No modeled tables yet' : 'No table files yet' : connection === 'Offline' ? 'Inventory unavailable' : 'Waiting for the engine'}</h3><p>{snapshot ? synthetic ? 'The browser model retains a bounded logical table inventory; no files are written.' : 'Writes first enter the WAL and active memory. Flushed generations become immutable tables.' : connection === 'Offline' ? 'No successful table observation is available. Reconnect to inspect real storage.' : 'Start the local API to inspect real storage.'}</p></div>}</section>
          <section className="panel facts"><h2>Durability you can explain</h2><span className="source-caption">{synthetic ? 'Real contract · simulated here' : 'The storage contract'}</span><div><span>01</span><p><strong>One sequence authority</strong>{synthetic ? 'Each modeled mutation receives a browser-memory sequence.' : 'Each accepted mutation receives an engine sequence.'}</p></div><div><span>02</span><p><strong>Synced before success</strong>{synthetic ? 'The real engine syncs its WAL before success. This browser model only simulates that boundary in memory.' : 'The durable acknowledgment follows WAL sync and memory visibility.'}</p></div><div><span>03</span><p><strong>Honest observations</strong>{synthetic ? 'WAL bytes, RSS and stage timings are not measured by this browser model.' : 'WAL bytes, RSS and stage timings are unavailable through this API.'}</p></div></section></div>
          {snapshot?.maintenance.counters_incomplete && <p className="alert">Maintenance counters are incomplete according to the engine.</p>}
        </> : page === 'Explorer' ? <>
          <div className="scope-note"><span><Icon name="info"/></span><p><strong>Look up any key.</strong> This is a point lookup, not a database scan. The reserved walkthrough namespace is <code>demo/000</code>–<code>demo/007</code>.</p></div>
          <div className="explorer-grid"><section className="panel editor"><div className="panel-heading"><div><h2>{synthetic ? 'Query the browser model' : 'Query your engine'}</h2><span className="source-caption">Key-value workbench</span></div><span className="badge">{synthetic ? 'Synthetic transport' : 'Live API'}</span></div>
            <div className="field-heading"><label htmlFor="key">Key</label><select aria-label="Key encoding" value={keyMode} disabled={busy} onChange={e => { setKeyMode(e.target.value); setConfirmDelete(false); }}><option value="text">UTF-8 text</option><option value="hex">Hex bytes</option></select></div>
            <input id="key" className="mono" value={key} maxLength={512} disabled={busy} onChange={e => { setKey(e.target.value); setConfirmDelete(false); }} spellCheck={false}/><small>Maximum 256 bytes. An empty key is valid.</small>
            <button className="secondary read-button" disabled={busy} onClick={() => void operate('GET')}><Icon name="search"/>Read key</button>
            <div className="field-heading"><label htmlFor="value">Value to write</label><select aria-label="Value encoding" value={valueMode} disabled={busy} onChange={e => setValueMode(e.target.value)}><option value="text">UTF-8 text</option><option value="hex">Hex bytes</option></select></div>
            <textarea id="value" className="mono" rows={6} maxLength={131072} value={value} disabled={busy} onChange={e => setValue(e.target.value)} spellCheck={false}/><small>Maximum 65,536 bytes. An empty value is present data, not a deletion.</small>
            <div className="actions"><button className="primary" disabled={!writable} onClick={() => void operate('PUT')}>{busy ? 'Working…' : 'Write value'} <Icon name="arrow"/></button><button className="danger-button" disabled={!writable} onClick={() => setConfirmDelete(true)}>Delete key</button>{busy && <button className="secondary" onClick={() => active.current?.abort()}>Stop waiting</button>}</div>
            {confirmDelete && <div className="delete-confirm"><p>{synthetic ? 'This creates a modeled tombstone in browser memory for the key above, even if it is already missing.' : 'This creates a durable tombstone for the key above, even if it is already missing.'}</p><button className="danger-button" onClick={() => void operate('DELETE')}>Confirm tombstone</button><button className="secondary" onClick={() => setConfirmDelete(false)}>Cancel</button></div>}
          </section><section className="panel result" aria-busy={busy && operation === 'Reading key'}><div className="panel-heading"><div><h2>Returned value</h2><span className="source-caption">Read response</span></div>{result && <span className="badge">{result.value === null ? 'Missing' : result.value === '' ? 'Present · empty' : 'Present'}</span>}</div>
            {!result && busy && operation === 'Reading key' ? <Loading label={synthetic ? 'Reading value from browser model' : 'Reading value from engine'} rows={4}/> : !result ? <div className="empty"><span><Icon name="search"/></span><h3>Start with a key</h3><p>Read a key to inspect its exact bytes. Writing does not imply a subsequent read.</p></div> : <><p className="muted">Key hex <code className="wrap">{result.key || '(empty key)'}</code></p>{result.value === null ? <div className="empty"><h3>Key not found</h3><p>{synthetic ? 'The browser model returned NotFound.' : 'The engine returned NotFound.'} This is distinct from a stored zero-byte value.</p></div> : <><div className="result-label">UTF-8 value</div><pre>{result.value === '' ? '(empty value · 0 bytes)' : readText ?? '(not valid UTF-8; inspect the hex bytes below)'}</pre><div className="result-label">Exact hex · {result.value.length / 2} bytes</div><pre>{result.value || '(zero bytes)'}</pre></>}</>}
          </section></div>

          <p className="footnote">Explorer mutations happen only on your explicit action. An active synthetic or native showcase workload can also write its own keys. A timeout or cancellation does not cancel storage work; no automatic Explorer mutation retries are sent.</p>
        </> : page === 'Replication' ? <ReplicationView synthetic={synthetic} observation={replication} /> : <Companion synthetic={synthetic} loading={initialLoading} page={page} snapshot={snapshot} extra={extra} writable={writable} busy={busy} command={command} explore={() => { setKey('demo/000'); setKeyMode('text'); setPage('Explorer'); }} />}
        {notice && <div className={`notice ${notice.error ? 'error' : ''}`} role={notice.error ? 'alert' : 'status'}><strong>{notice.uncertain ? 'Outcome unknown' : notice.error ? 'Request needs attention' : 'Operation result'}</strong><p>{notice.text}</p></div>}
        {busy && page !== 'Explorer' && <button className="secondary" onClick={() => active.current?.abort()}>Stop waiting</button>}
        <footer className="page-footer"><span><i className="local-dot"/> {synthetic ? 'Synthetic model observations' : 'Actual engine observations'} · {updated ? `updated ${updated}${connection === 'Offline' ? ' · last known' : ''}` : connection === 'Offline' ? 'no snapshot available' : 'awaiting first snapshot'}</span><span>5s refresh · paused offline or when hidden</span></footer>
      </main>
    </div>
  </div>;
}
function Metric({ label, value, detail, loading }: { label: string; value: string; detail: string; loading: boolean }) { return <article className="metric"><span>{label}</span><strong aria-busy={loading}>{loading ? <><span className="skeleton metric-skeleton" aria-hidden="true"/><span className="sr-only">Loading {label}</span></> : value}</strong><small>{detail}</small></article>; }
