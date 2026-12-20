#!/usr/bin/env node
// Screenshots of every Studio screen against a running server, e.g. for the README.
//
//   DATAKILN_URL=http://127.0.0.1:7070 DATAKILN_USER=admin DATAKILN_PASSWORD=... \
//     node scripts/screenshots.mjs ./screenshots
//
// Env: DATAKILN_URL (default http://127.0.0.1:17071), DATAKILN_USER (default admin),
// DATAKILN_PASSWORD (required), DATAKILN_PIPELINE (pipeline to open, default the first),
// CHROME (default /usr/bin/google-chrome), SHOT_WIDTH / SHOT_HEIGHT (default 1440x900),
// SHOT_MUTATE=1 to also save and run the pipeline from the editor (creates a version and a run).
// The output directory is the first argument (default ./screenshots).
// Browser console errors are printed; the exit code is 1 if there were any.

import { mkdir } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import puppeteer from 'puppeteer-core';

const base = (process.env.DATAKILN_URL ?? 'http://127.0.0.1:17071').replace(/\/$/, '');
const user = process.env.DATAKILN_USER ?? 'admin';
const password = process.env.DATAKILN_PASSWORD;
const out = resolve(process.argv[2] ?? 'screenshots');
const width = Number(process.env.SHOT_WIDTH ?? 1440);
const height = Number(process.env.SHOT_HEIGHT ?? 900);
const mutate = process.env.SHOT_MUTATE === '1';

if (!password) {
  console.error('Set DATAKILN_PASSWORD (and DATAKILN_URL, DATAKILN_USER if not the defaults).');
  process.exit(2);
}
await mkdir(out, { recursive: true });

const browser = await puppeteer.launch({
  executablePath: process.env.CHROME ?? '/usr/bin/google-chrome',
  headless: true,
  args: ['--no-sandbox', '--disable-gpu', '--hide-scrollbars', `--window-size=${width},${height}`],
  defaultViewport: { width, height, deviceScaleFactor: Number(process.env.SHOT_SCALE ?? 1) },
});

const problems = [];
const page = await browser.newPage();
page.on('console', (m) => {
  if (m.type() === 'error' || m.type() === 'warn') {
    const line = `[console.${m.type()}] ${m.text()}`;
    console.log(line);
    if (m.type() === 'error') problems.push(line);
  }
});
page.on('pageerror', (e) => {
  const line = `[pageerror] ${e.message}`;
  console.log(line);
  problems.push(line);
});
page.on('dialog', (d) => d.accept());

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
let n = 0;
async function shot(name) {
  n += 1;
  const file = join(out, `${String(n).padStart(2, '0')}-${name}.png`);
  await sleep(350);
  await page.screenshot({ path: file });
  console.log(`saved ${file}`);
}
async function go(path, waitFor) {
  await page.goto(base + path, { waitUntil: 'networkidle0' });
  if (waitFor) await page.waitForSelector(waitFor, { timeout: 15000 });
}
async function clickText(selector, text) {
  const el = await page.waitForSelector(`${selector}::-p-text(${text})`, { timeout: 10000 });
  await el.click();
}

async function api(path, init = {}) {
  return page.evaluate(
    async (p, i) => {
      const r = await fetch(p, { ...i, headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${localStorage.getItem('datakiln.token')}` } });
      return r.json();
    },
    '/api' + path,
    init,
  );
}

try {
  // Login
  await page.goto(base + '/login', { waitUntil: 'networkidle0' });
  await page.evaluate(() => localStorage.clear());
  await page.goto(base + '/login', { waitUntil: 'networkidle0' });
  await page.waitForSelector('.login-card');
  await shot('login');
  await page.type('input[autocomplete=username]', user);
  await page.type('input[type=password]', password);
  await Promise.all([page.click('button[type=submit]'), page.waitForSelector('.sidebar', { timeout: 15000 })]);

  // Pipelines
  await go('/pipelines', '.page-header');
  await page.waitForSelector('.table, .empty');
  await shot('pipelines');

  const pipelines = await api('/pipelines');
  const pipeline = process.env.DATAKILN_PIPELINE ?? pipelines[0]?.name;
  if (pipeline) {
    // Editor
    await go(`/pipelines/${encodeURIComponent(pipeline)}`, '.react-flow__node');
    await sleep(600);
    await shot('editor');

    const doc = await api(`/pipelines/${encodeURIComponent(pipeline)}`);
    const steps = doc.spec?.steps ?? [];
    const withReject = steps.find((s) => ['transform.cast', 'transform.validate', 'transform.lookup'].includes(s.type));
    const pick = withReject ?? steps.find((s) => s.type.startsWith('transform.')) ?? steps[0];

    await clickText('button', 'Validate');
    await page.waitForSelector('.banner', { timeout: 30000 });
    await page.click(`.react-flow__node[data-id="${pick.id}"]`);
    await page.waitForSelector('.step-head');
    await shot('editor-validated');

    // Preview the reject port when there is one, else the output.
    const port = withReject ? `${pick.id}.reject` : pick.id;
    await page.evaluate((p) => {
      const heads = [...document.querySelectorAll('.schema-port')];
      const h = heads.find((x) => x.querySelector('.port-name')?.textContent?.startsWith(p.includes('.') ? 'Port reject' : 'Port out'));
      h?.querySelector('button')?.click();
    }, port);
    await page.waitForSelector('.drawer .data-table, .drawer .alert, .drawer .pad', { timeout: 30000 });
    await shot('editor-preview');

    await page.click('.side-panel .tab:nth-child(3)');
    await shot('editor-yaml');

    if (mutate) {
      // Move a node so there is something to save, then save and run.
      const node = await page.$(`.react-flow__node[data-id="${pick.id}"]`);
      const box = await node.boundingBox();
      await page.mouse.move(box.x + 40, box.y + 12);
      await page.mouse.down();
      await page.mouse.move(box.x + 40, box.y + 30, { steps: 5 });
      await page.mouse.up();
      await page.waitForSelector('.dirty');
      await shot('editor-dirty');
      await clickText('button', 'Save');
      await page.waitForSelector('.saved-note', { timeout: 15000 });
      await clickText('button', 'Run');
      await page.waitForSelector('.toast-success', { timeout: 15000 });
      await shot('editor-run');
    }
  }

  // Runs
  await go('/runs', '.page-header');
  await page.waitForSelector('.table, .empty');
  await shot('runs');
  const runs = await api('/runs?limit=20');
  // The succeeded run with the most sinks makes the best detail page.
  const sinks = (r) => r.report?.sinks?.length ?? 0;
  const run = runs.filter((r) => r.status === 'succeeded').sort((a, b) => sinks(b) - sinks(a))[0] ?? runs[0];
  if (run) {
    await go(`/runs/${run.id}`, '.kpis');
    await shot('run-detail');
    const failed = runs.find((r) => r.status === 'failed');
    if (failed) {
      await go(`/runs/${failed.id}`, '.kpis');
      await shot('run-failed');
    }
  }

  // Schedules
  await go('/schedules', '.page-header');
  await page.waitForSelector('.table, .empty');
  await shot('schedules');
  const me = await api('/me');
  if (me.role !== 'viewer' && pipelines.length) {
    await clickText('button', 'New schedule');
    await page.waitForSelector('.modal');
    await shot('schedule-new');
    await page.keyboard.press('Escape');
  }

  // Catalog
  await go('/catalog', '.page-header');
  await page.waitForSelector('.catalog, .empty');
  await sleep(500);
  await shot('catalog');

  // Lineage
  await go('/lineage', '.page-header');
  await page.waitForSelector('.lineage .flow, .empty');
  await shot('lineage');

  // SQL
  if (me.role !== 'viewer') {
    const cat = await api('/catalog');
    const t = cat.tables?.[0]?.name;
    const q = t ? `SELECT *\nFROM ${t}\nORDER BY 1` : 'SELECT 1 AS answer';
    await go(`/sql?q=${encodeURIComponent(q)}`, '.sql-input');
    await page.focus('.sql-input');
    await page.keyboard.down('Control');
    await page.keyboard.press('Enter');
    await page.keyboard.up('Control');
    await page.waitForSelector('.sql-result-head, .sql-result .alert', { timeout: 30000 });
    await shot('sql');
  }

  // Admin
  if (me.role === 'admin') {
    for (const tab of ['connections', 'secrets', 'users', 'audit']) {
      await go(`/admin/${tab}`, '.tabs');
      await page.waitForSelector('.tab-body .table, .tab-body .empty');
      await shot(`admin-${tab}`);
    }
    await go('/admin/connections', '.tabs');
    await clickText('button', 'New connection');
    await page.waitForSelector('.modal');
    await shot('admin-connection-new');
    await page.keyboard.press('Escape');
  }
} catch (e) {
  console.error(e);
  problems.push(String(e));
  await page.screenshot({ path: join(out, 'error.png') }).catch(() => {});
} finally {
  await browser.close();
}

if (problems.length) {
  console.error(`\n${problems.length} problem(s) seen in the browser.`);
  process.exit(1);
}
console.log(`\nDone: ${n} screenshots in ${out}`);
