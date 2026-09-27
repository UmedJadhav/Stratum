import assert from 'node:assert/strict';
import fs from 'node:fs';
import { test } from 'node:test';
const source = name => fs.readFileSync(new URL('../src/' + name, import.meta.url), 'utf8');
test('POLISH: meaningful heading text is not truncated', () => {
  for (const heading of ['Eight reserved keys', 'demo/000', 'Memory & metadata charges', 'Maintenance counters', 'Current table inventory', 'Recent observations', 'Request outcomes', 'Local API capabilities', 'Supported', 'Admission and failure']) assert.ok(source('Companion.tsx').includes('>' + heading + '</'));
  for (const heading of ['Peer observation', 'Peer unavailable']) assert.ok(source('ReplicationView.tsx').includes('>' + heading + '</'));
  for (const heading of ['Application catalog', 'Measured local HTTP latency']) assert.ok(source('LiveShowcase.tsx').includes('>' + heading + '</'));
});

test('POLISH: navigation uses decorative shared geometry', () => {
  const app = source('App.tsx');
  for (const name of ['Overview', 'Explorer', 'Walkthrough', 'Storage', 'Activity', 'Internals', 'Replication']) assert.ok(app.includes("['" + name + "',"));
  const icon = source('Icon.tsx');
  for (const attribute of ['width="18"', 'height="18"', 'strokeWidth="1.5"', 'aria-hidden="true"', 'focusable="false"']) assert.ok(icon.includes(attribute));
  assert.ok(app.includes('aria-current={page === name'));
  assert.ok(app.includes('onClick={() => setPage(name)}'));
});

test('POLISH: source boundaries remain visible', () => {
  for (const file of ['App.tsx', 'Companion.tsx', 'ReplicationView.tsx', 'demo/DemoConsole.tsx', 'demo/CapacityLab.tsx', 'LiveShowcase.tsx']) {
    const text = source(file);
    assert.ok(!text.includes('className="eyebrow"'), file);
    assert.ok(text.includes('className="source-caption"'), file);
  }
  assert.ok(source('App.tsx').includes('Live storage is disconnected.'));
  assert.ok(source('ReplicationView.tsx').includes('Opening this view never switches the editor’s database.'));
  assert.ok(source('demo/CapacityLab.tsx').includes('Capacity teaching model · not a benchmark'));
});

test('POLISH: no additional perpetual motion or remote assets', () => {
  const css = source('polish.css');
  for (const forbidden of ['@import', 'url(', 'animation:', 'transition: all', 'linear-gradient', 'radial-gradient']) assert.ok(!css.includes(forbidden), forbidden);
  assert.ok(css.includes('font-variant-numeric: tabular-nums'));
  assert.ok(css.includes('min-height: 44px'));
  assert.ok(css.includes('.editor > small, .topbar .slash { color: var(--ink-muted); }'));
  assert.ok(css.includes('.replication-view .peer-observation dl > div { display: grid;'));
  const main = source('main.tsx');
  assert.ok(main.indexOf("import './polish.css'") > main.indexOf("import './pastel.css'"));
});
