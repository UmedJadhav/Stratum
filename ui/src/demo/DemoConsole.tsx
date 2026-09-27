import { useEffect, useState, useSyncExternalStore } from 'react';
import { demoAction, demoModel, getRevision, resetDemo, subscribeDemo } from './store';
import { type Sample } from './model';
import { decoded } from '../api';
import CapacityLab from './CapacityLab';
import './charts.css';
const scenarios = [
  ['balanced', 'Shop day', 'Skewed browsing alternates with checkout bursts and idle tails.'],
  ['flash-sale', 'Flash sale', 'Write bursts grow memory, create L0 tables and trigger queued compaction.'],
  ['quiet', 'Quiet hours', 'Read-only tail warms the synthetic 16-key cache while maintenance drains.'],
  ['pressure', 'Slow storage', 'Longer maintenance and a tighter active budget cause pre-apply rejection.'],
  ['slow-peer', 'Slow follower', 'Peer 2 applies one entry every third tick and falls behind the independent replicated stream.'],
  ['partition', 'Lose quorum', 'Peers 1 and 2 stop. Synthetic replicated commit stops; single-node writes stay independent.'],
  ['lost-ack', 'Lose next write ACK', 'The next explicit key mutation applies once, then returns Indeterminate. Read before retry.'],
  ['recovery', 'Crash & replay', 'Discard volatile state and rebuild from modeled tables plus the in-memory WAL.'],
];
export default function DemoConsole({ page, locked, refresh, pickKey, resetWorkspace }: { resetWorkspace: () => void; page: string; locked: boolean; refresh: () => void; pickKey: (key: string) => void }) {
  useSyncExternalStore(subscribeDemo, getRevision);
  const model = demoModel();
  const [seed, setSeed] = useState(String(model.seed)); const [resetting, setResetting] = useState(false); const [filter, setFilter] = useState('');
  const act = (fn: Parameters<typeof demoAction>[0]) => { if (locked) return; demoAction(fn); refresh(); };
  useEffect(() => {
    const timer = window.setInterval(() => { if (!document.hidden && !locked && demoModel().running && demoModel().online) { demoAction(m => m.step()); refresh(); } }, 1200);
    return () => window.clearInterval(timer);
  }, [locked, refresh]);
  const scenario = scenarios.find(s => s[0] === model.scenario)!;
  const entries = [...model.logical.values()].filter(r => (decoded(r.key) ?? r.key).toLowerCase().includes(filter.toLowerCase()));
  return <section className="demo-lab" aria-label="Synthetic demo controls">
    <div className="demo-lab-heading"><div><h2>A shop day you can take apart</h2><span className="source-caption">Synthetic demo · browser memory only</span><p>No real API calls, disk writes or peer processes. Seeded history runs 36 deterministic model steps, then pauses. All graphs and results come from this one bounded model.</p></div><span className="demo-clock">t + {model.tick}s <small>{model.running ? 'Running' : 'Paused'} · seed {model.seed}</small></span></div>
    <div className="demo-toolbar"><button className="primary" disabled={locked || !model.online} onClick={() => act(m => { m.running = !m.running; })}>{model.running ? 'Pause workload' : 'Run workload'}</button><button className="secondary" disabled={locked || !model.online} onClick={() => act(m => { m.running = false; m.step(); })}>Step +1 second</button><label>Scenario<select value={model.scenario} disabled={locked} onChange={e => act(m => m.setScenario(e.target.value))}>{scenarios.map(([value, label]) => <option key={value} value={value}>{label}</option>)}</select></label><button className="secondary" disabled={locked} onClick={() => setResetting(!resetting)}>Reset simulation…</button>{model.jobs.length > 0 && <button className="secondary" disabled={locked || !model.online} onClick={() => act(m => { m.drain(); })}>Drain model queue</button>}</div>
    <p className="demo-scenario"><strong>{model.phase}</strong> · {scenario[2]} Selection changes model rules; it is not a replay. Pause and use Step to inspect cause and effect.</p>
    {resetting && <div className="demo-reset"><label htmlFor="demo-seed">Reproducible seed</label><input id="demo-seed" type="number" min="1" max="4294967295" value={seed} onChange={e => setSeed(e.target.value)} /><p>Reset all synthetic keys, tables, peers and charts. Live data is never touched. This differs from “Reset demo keys”, which only tombstones demo/000–007.</p><button className="danger-button" disabled={locked || !/^\d+$/.test(seed) || Number(seed)<1 || Number(seed)>4294967295} onClick={() => { resetDemo(Number(seed)); setResetting(false); resetWorkspace(); }}>Confirm simulation reset</button><button className="secondary" onClick={() => setResetting(false)}>Cancel simulation reset</button></div>}
    <CapacityLab model={model} page={page} locked={locked} act={act}/>
    <div className="demo-vitals"><span><strong>{[...model.logical.values()].filter(r=>r.value!==null).length}</strong> present keys</span><span><strong>{model.sequence}</strong> model sequence</span><span><strong>{model.jobs.length}/2</strong> maintenance jobs</span><span><strong>{model.tables.length}</strong> modeled tables</span><span><strong>{model.online ? model.degraded ? 'Unready' : 'Ready' : 'Stopped'}</strong> simulator state</span></div>
    {(page === 'Overview' || page === 'Storage' || page === 'Activity' || page === 'Replication') && <div className="demo-charts"><HistoryChart key={`${page==='Replication'?'replica':'workload'}-${model.capacity.enabled}`} history={model.history} initial={model.capacity.enabled ? page==='Replication'?'projectedLag':'projectedWrites' : page==='Replication'?'lag':'writes'} title={page==='Replication'?'Independent synthetic peer progress':'Synthetic workload / storage'} /><HistoryChart key={`cost-${model.capacity.enabled}`} history={model.history} initial={model.capacity.enabled?'projectedCost':'latency'} title="Synthetic response cost model"/></div>}
    {page === 'Explorer' && <div className="demo-catalog"><div className="field-heading"><label htmlFor="catalog-filter">Synthetic business catalog</label><span className="badge">{entries.length} / {model.logical.size} keys</span></div><input id="catalog-filter" value={filter} maxLength={256} onChange={e=>setFilter(e.target.value)} placeholder="Filter orders, carts, inventory, binary…"/><p>This bounded representative catalog is not the projected key universe and is not a live scan capability. Choose a key to load its bytes into the editor, then Read key.</p><div className="catalog-grid">{entries.slice(0,12).map(r=><button className="catalog-key" key={r.key} disabled={locked} onClick={()=>pickKey(r.key)}><code>{decoded(r.key) || (r.key ? `hex:${r.key}` : '(empty key)')}</code><small>{r.value===null?'Tombstone / missing':`${r.value.length/2} bytes`} · sequence {r.sequence}</small></button>)}</div>{entries.length>12&&<p>Showing 12 matches. Narrow the filter to select other keys.</p>}</div>}
    {(page === 'Walkthrough' || page === 'Internals' || !model.online || model.degraded) && <div className="demo-lifecycle"><h3>Recovery laboratory <span className="badge">Synthetic only</span></h3><p>Write a key, pause, then crash & replay. The modeled WAL is in browser memory; this is not evidence of disk or power-loss durability. Reloading the browser starts a fresh seeded simulation.</p><div className="actions"><button className="secondary" disabled={locked} onClick={()=>act(m=>{m.running=false;m.online=false;m.event('shutdown','Synthetic process stopped; replay state retained.');})}>Stop simulation</button><button className="primary" disabled={locked} onClick={()=>act(m=>m.restart())}>Restart simulation</button><button className="secondary" disabled={locked} onClick={()=>act(m=>m.restart(true))}>Crash & replay WAL</button><button className="danger-button" disabled={locked || !model.online} onClick={()=>act(m=>{m.degraded=true;m.running=false;m.event('storage_error','Synthetic readiness failure latched. Restart clears this scenario.');})}>Latch synthetic failure</button></div><p>Last replay: {model.recovered} modeled WAL records. Current sequence: {model.sequence}. Read your key again to compare exact bytes.</p></div>}
    {page === 'Replication' && <div className="demo-peer-controls"><h3>Peer scenarios <span className="badge">No real processes</span></h3><p>This replicated stream is independent of Explorer writes. With fewer than two peers or no elected leader, its commit index stops. Recover peers and manually elect to resume; Step advances bounded catch-up.</p><div className="peer-control-grid">{model.peers.map(p=><div key={p.node}><strong>Node {p.node}</strong><span>{p.available ? p.slow?'Slow link':'Available':'Stopped'}</span><button className="secondary" disabled={locked} onClick={()=>act(m=>m.setPeer(p.node,p.available?'down':'recover'))}>{p.available?'Stop':'Recover'} peer {p.node}</button><button className="secondary" disabled={locked || !p.available} onClick={()=>act(m=>m.setPeer(p.node,'slow'))}>{p.slow?'Normalize':'Slow'} peer {p.node}</button><button className="secondary" disabled={locked || !p.available} onClick={()=>act(m=>m.setPeer(p.node,'elect'))}>Elect node {p.node}</button></div>)}</div></div>}
    {page === 'Internals' && <div className="demo-explain"><h3>Inspect the model, not imaginary hardware</h3><p>Writes append version records to active memory and the modeled WAL. Automatic flush freezes 12 records during workload ticks; manual writes freeze at 32. At most two jobs run in the model. Flush preserves physical versions; compaction keeps the highest sequence and tombstones. Reads use a 16-key LRU model. Cache hits/misses and latency below are synthetic rules, not Rust telemetry.</p><dl><div><dt>Modeled WAL records</dt><dd>{model.wal.length}</dd></div><div><dt>Retained physical records</dt><dd>{model.tables.reduce((n,t)=>n+t.rows.length,0)}</dd></div><div><dt>Cache hits / misses</dt><dd>{model.hits} / {model.misses}</dd></div><div><dt>Last modeled operation cost</dt><dd>{model.lastLatency.toFixed(2)} ms</dd></div></dl></div>}
  </section>;
}
const series: {key:keyof Sample; label:string; unit:string}[] = [{key:'projectedOffered',label:'Projected offered traffic',unit:'requests/s'},{key:'projectedWrites',label:'Projected admitted writes',unit:'writes/s'},{key:'projectedRejected',label:'Projected write rejections',unit:'rejected/s'},{key:'projectedBacklog',label:'Projected compaction debt',unit:'B'},{key:'projectedStorage',label:'Projected storage footprint',unit:'B'},{key:'projectedMisses',label:'Projected cache misses',unit:'misses/s'},{key:'projectedCost',label:'Projected response cost',unit:'model ms'},{key:'projectedLag',label:'Projected replica backlog',unit:'indexes'},{key:'writes',label:'Writes / step',unit:'writes'},{key:'reads',label:'Reads / step',unit:'reads'},{key:'deletes',label:'Tombstones / step',unit:'deletes'},{key:'active',label:'Active memory',unit:'B'},{key:'l0',label:'L0 files',unit:'files'},{key:'queued',label:'Maintenance queue',unit:'jobs'},{key:'latency',label:'Modeled rolling latency',unit:'ms'},{key:'rejected',label:'Pre-apply rejections',unit:'requests'},{key:'lag',label:'Max replica apply lag',unit:'indexes'},{key:'hits',label:'Cache hits / step',unit:'hits'},{key:'misses',label:'Cache misses / step',unit:'misses'}];
const chartSampleIds = new WeakMap<Sample, number>();
let nextChartSampleId = 1;
function chartSampleId(sample: Sample) {
  let id = chartSampleIds.get(sample);
  if (id === undefined) {
    id = nextChartSampleId++;
    chartSampleIds.set(sample, id);
  }
  return id;
}


function HistoryChart({history,initial,title}:{history:Sample[];initial:keyof Sample;title:string}) {
  const [chosen,setChosen]=useState(initial);
  const [inspected,setInspected]=useState<Sample|null>(null);
  const metric=series.find(s=>s.key===chosen)!;
  const isProjected=metric.key.startsWith('projected');
  const values=history.map(sample=>Number(sample[chosen]));
  const index=inspected===null?history.length-1:history.indexOf(inspected);
  const expired=inspected!==null&&index<0;
  const selected=index>=0?history[index]:undefined;
  const domainMax=Math.max(1,...values);
  const width=480,height=176,left=66,right=12,top=22,bottom=136;
  const xAt=(point:number)=>history.length===1?(left+width-right)/2:left+point/(history.length-1)*(width-left-right);
  const yAt=(value:number)=>bottom-value/domainMax*(bottom-top);
  const format=(value:number)=>Intl.NumberFormat(undefined,{maximumFractionDigits:2}).format(value);
  const selectedValue=selected?Number(selected[chosen]):0;
  const controlId='history-sample-'+title.replace(/[^a-z0-9]+/gi,'-').toLowerCase();
  return <div className="history-chart evidence-chart">
    <div className="chart-heading"><h3>{title}</h3><label className="chart-series-label">Series<select aria-label={title+' series'} value={chosen} onChange={e=>setChosen(e.target.value as keyof Sample)}>{series.map(s=><option key={s.key} value={s.key}>{s.label}</option>)}</select></label></div>
    <p className="chart-provenance">{isProjected?'Projected teaching model':'Synthetic small history'} · {metric.label} · {metric.unit} · discrete model samples (events can share a second) · up to 120 retained samples</p>
    {history.length===0?<p className="chart-empty" role="status">No synthetic samples are available yet. Step the model to create the first sample.</p>:<svg className="history-plot" viewBox={'0 0 '+width+' '+height} role="img" aria-label={metric.label+' from the synthetic model, in '+metric.unit+'. Zero-based scale from 0 to '+format(domainMax)+' '+metric.unit+'; '+history.length+' retained samples. Points are discrete model samples, not interpolated.'}>
      {[0,0.5,1].map(fraction=>{const value=domainMax*fraction;const y=yAt(value);return <g key={fraction}><line x1={left} x2={width-right} y1={y} y2={y} className="evidence-grid"/><text x={left-8} y={y+4} textAnchor="end" className="evidence-axis-label">{format(value)}</text></g>;})}
      <line x1={left} x2={left} y1={top} y2={bottom} className="evidence-axis"/><line x1={left} x2={width-right} y1={bottom} y2={bottom} className="evidence-axis"/>
      {history.map((sample,point)=><circle key={chartSampleId(sample)} cx={xAt(point)} cy={yAt(Number(sample[chosen]))} r={sample===selected?5:3.5} className={sample===selected?'evidence-sample is-selected':'evidence-sample'} aria-hidden="true"/>)}
      <text x={left} y={height-12} className="evidence-axis-label">t + {history[0].tick}s</text><text x={width-right} y={height-12} textAnchor="end" className="evidence-axis-label">t + {history[history.length-1].tick}s</text>
      <text x={left} y={13} className="evidence-axis-title">{metric.unit} · zero baseline</text>
    </svg>}
    <div className="chart-scrubber"><label htmlFor={controlId}>Inspect retained sample</label><input id={controlId} aria-label={title+' sample'} type="range" min="0" max={Math.max(0,history.length-1)} value={selected?index:0} disabled={history.length===0} onChange={e=>setInspected(history[Number(e.target.value)]??null)}/><button type="button" className="chart-latest" disabled={history.length===0||inspected===null} onClick={()=>setInspected(null)}>Latest</button></div>
    {expired?<p className="chart-expired" role="status">The inspected sample expired when bounded history advanced. Choose a retained point or select Latest.</p>:selected?<p className="chart-reading"><strong>{typeof selected[chosen]==='string'?BigInt(selected[chosen]).toLocaleString():format(selectedValue)} {metric.unit}</strong><span>Model second {selected.tick} · {selected.phase}{history.length===1?' · only retained sample':''}</span></p>:null}
    <small>Approximate plot scale; selected reading is exact. No values are inferred between samples.</small>
  </div>;
}
