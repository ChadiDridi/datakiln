// Pure helpers over the pipeline spec: ports per step type, input references,
// canonical write-back, rename/delete propagation and auto-layout. No React here.

import type { PipelineSpec, StepSpec } from './api';

export const API_VERSION = 'datakiln.io/v1';

export type StepKind = 'source' | 'transform' | 'sink';

export function kindOf(type: string): StepKind {
  if (type.startsWith('source.')) return 'source';
  if (type.startsWith('sink.')) return 'sink';
  return 'transform';
}

/** How a step type declares its inputs. */
export type InputMode = 'none' | 'fixed' | 'list' | 'named';

export interface PortInfo {
  mode: InputMode;
  /** Declared input ports for `fixed` mode. */
  inputs: string[];
  outputs: string[];
}

const REJECT_TYPES = new Set(['transform.cast', 'transform.validate', 'transform.lookup']);

export function portsOf(type: string): PortInfo {
  const kind = kindOf(type);
  if (kind === 'source') return { mode: 'none', inputs: [], outputs: ['out'] };
  if (kind === 'sink') return { mode: 'fixed', inputs: ['in'], outputs: [] };
  const outputs = REJECT_TYPES.has(type) ? ['out', 'reject'] : ['out'];
  switch (type) {
    case 'transform.join':
      return { mode: 'fixed', inputs: ['left', 'right'], outputs };
    case 'transform.lookup':
      return { mode: 'fixed', inputs: ['in', 'lookup'], outputs };
    case 'transform.union':
      return { mode: 'list', inputs: [], outputs };
    case 'transform.sql':
      return { mode: 'named', inputs: [], outputs };
    default:
      return { mode: 'fixed', inputs: ['in'], outputs };
  }
}

export const ID_RE = /^[a-z][a-z0-9_]{0,62}$/;
export const NAME_RE = /^[a-z][a-z0-9_-]{0,62}$/;

export function isValidId(s: string) {
  return ID_RE.test(s);
}

export function isValidPipelineName(s: string) {
  return NAME_RE.test(s) && !s.endsWith('-');
}

export interface PortRef {
  step: string;
  port: string;
}

export function parseRef(r: string): PortRef {
  const s = r.trim();
  const i = s.indexOf('.');
  return i < 0 ? { step: s, port: 'out' } : { step: s.slice(0, i), port: s.slice(i + 1) };
}

export function formatRef(step: string, port: string): string {
  return port === 'out' ? step : `${step}.${port}`;
}

export interface InputBinding {
  /** Input port name: `in`, `left`, `lookup`, `in0`... (list), or a table name (sql). */
  port: string;
  ref: string;
}

/** A step's inputs as (port, ref) pairs, in declaration order (mirrors StepSpec::input_refs). */
export function inputsOf(step: StepSpec): InputBinding[] {
  const out: InputBinding[] = [];
  if (step.input) out.push({ port: 'in', ref: step.input });
  const ins = step.inputs;
  if (Array.isArray(ins)) {
    ins.forEach((ref, i) => out.push({ port: `in${i}`, ref }));
  } else if (ins && typeof ins === 'object') {
    for (const [port, ref] of Object.entries(ins)) out.push({ port, ref });
  }
  return out;
}

/** Writes bindings back in canonical form: `input` when the only port is `in`,
 *  a list for union, a map otherwise. Returns a new step. */
export function withInputs(step: StepSpec, bindings: InputBinding[]): StepSpec {
  const next: StepSpec = { ...step };
  delete next.input;
  delete next.inputs;
  const bs = bindings.filter((b) => b.ref.trim() !== '');
  if (bs.length === 0) return next;
  const mode = portsOf(step.type).mode;
  if (mode === 'list') {
    next.inputs = bs.map((b) => b.ref);
  } else if (bs.length === 1 && bs[0].port === 'in') {
    next.input = bs[0].ref;
  } else {
    const m: Record<string, string> = {};
    for (const b of bs) m[b.port] = b.ref;
    next.inputs = m;
  }
  return next;
}

/** Input ports to draw on a node: declared ports plus any extra ones in use. */
export function inputHandles(step: StepSpec): string[] {
  const p = portsOf(step.type);
  const used = inputsOf(step).map((b) => b.port);
  if (p.mode === 'list') return used.map((_, i) => `in${i}`);
  if (p.mode === 'named') return used;
  const all = [...p.inputs];
  for (const u of used) if (!all.includes(u)) all.push(u);
  return all;
}

/** Output ports to draw on a node: declared ones plus any referenced by other steps. */
export function outputHandles(spec: PipelineSpec, step: StepSpec): string[] {
  const all = [...portsOf(step.type).outputs];
  for (const s of spec.steps) {
    for (const b of inputsOf(s)) {
      const r = parseRef(b.ref);
      if (r.step === step.id && !all.includes(r.port)) all.push(r.port);
    }
  }
  return all;
}

export function acceptsMoreInputs(step: StepSpec): boolean {
  const mode = portsOf(step.type).mode;
  return mode === 'list' || mode === 'named';
}

// ---------------------------------------------------------------- edits

export function cloneSpec(spec: PipelineSpec): PipelineSpec {
  return JSON.parse(JSON.stringify(spec)) as PipelineSpec;
}

export function updateStep(spec: PipelineSpec, id: string, f: (s: StepSpec) => StepSpec): PipelineSpec {
  return { ...spec, steps: spec.steps.map((s) => (s.id === id ? f(s) : s)) };
}

/** Connects `source.port` to `target`'s input `port`. `port === '__new'` appends to a list or
 *  named-input step. Returns null if nothing changes (e.g. a self loop). */
export function connect(
  spec: PipelineSpec,
  source: string,
  sourcePort: string,
  target: string,
  targetPort: string,
): PipelineSpec | null {
  if (source === target) return null;
  if (wouldCycle(spec, source, target)) return null;
  const ref = formatRef(source, sourcePort);
  return updateStep(spec, target, (s) => {
    const bs = inputsOf(s);
    const mode = portsOf(s.type).mode;
    if (targetPort === '__new') {
      if (mode === 'named') {
        let name = source;
        let i = 2;
        while (bs.some((b) => b.port === name)) name = `${source}_${i++}`;
        bs.push({ port: name, ref });
      } else {
        bs.push({ port: `in${bs.length}`, ref });
      }
      return withInputs(s, bs);
    }
    const existing = bs.find((b) => b.port === targetPort);
    if (existing) existing.ref = ref;
    else bs.push({ port: targetPort, ref });
    // Keep declared ports in their declared order.
    const order = portsOf(s.type).inputs;
    if (mode === 'fixed') bs.sort((a, b) => rank(order, a.port) - rank(order, b.port));
    return withInputs(s, bs);
  });
}

function rank(order: string[], p: string) {
  const i = order.indexOf(p);
  return i < 0 ? order.length : i;
}

/** True if adding an edge source -> target closes a cycle. */
export function wouldCycle(spec: PipelineSpec, source: string, target: string): boolean {
  // Is `source` reachable downstream from `target`?
  const down = new Map<string, string[]>();
  for (const s of spec.steps) {
    for (const b of inputsOf(s)) {
      const from = parseRef(b.ref).step;
      if (!down.has(from)) down.set(from, []);
      down.get(from)!.push(s.id);
    }
  }
  const seen = new Set<string>();
  const stack = [target];
  while (stack.length) {
    const n = stack.pop()!;
    if (n === source) return true;
    if (seen.has(n)) continue;
    seen.add(n);
    stack.push(...(down.get(n) ?? []));
  }
  return false;
}

export function disconnect(spec: PipelineSpec, target: string, targetPort: string): PipelineSpec {
  return updateStep(spec, target, (s) => withInputs(s, inputsOf(s).filter((b) => b.port !== targetPort)));
}

export function removeSteps(spec: PipelineSpec, ids: string[]): PipelineSpec {
  const gone = new Set(ids);
  const steps = spec.steps
    .filter((s) => !gone.has(s.id))
    .map((s) => {
      const bs = inputsOf(s);
      const kept = bs.filter((b) => !gone.has(parseRef(b.ref).step));
      return kept.length === bs.length ? s : withInputs(s, kept);
    });
  const next: PipelineSpec = { ...spec, steps };
  if (spec.layout) {
    const layout = { ...spec.layout };
    for (const id of ids) delete layout[id];
    next.layout = layout;
  }
  return next;
}

export function renameStep(spec: PipelineSpec, from: string, to: string): PipelineSpec {
  const steps = spec.steps.map((s) => {
    const base = s.id === from ? { ...s, id: to } : s;
    const bs = inputsOf(base);
    let changed = false;
    for (const b of bs) {
      const r = parseRef(b.ref);
      if (r.step === from) {
        b.ref = formatRef(to, r.port);
        changed = true;
      }
    }
    if (!changed) return base;
    // Named sql inputs keep their table names; only references change.
    return withInputs(base, bs);
  });
  const next: PipelineSpec = { ...spec, steps };
  if (spec.layout && from in spec.layout) {
    const layout: Record<string, [number, number]> = {};
    for (const [k, v] of Object.entries(spec.layout)) layout[k === from ? to : k] = v;
    next.layout = layout;
  }
  return next;
}

export function nextId(spec: PipelineSpec, type: string): string {
  const [kind, name] = type.split('.');
  const base = (kind === 'transform' ? name : `${kind}_${name}`).replace(/[^a-z0-9_]/g, '_');
  const taken = new Set(spec.steps.map((s) => s.id));
  let i = 1;
  while (taken.has(`${base}_${i}`)) i++;
  return `${base}_${i}`;
}

/** A starting config for new steps, so the JSON editor shows the expected shape. */
export function defaultConfig(type: string): unknown {
  switch (type) {
    case 'source.csv':
      return { path: 'input.csv' };
    case 'source.parquet':
    case 'source.json':
      return { path: '' };
    case 'source.lakehouse':
      return { table: 'schema.table' };
    case 'source.postgres':
      return { table: 'public.table_name' };
    case 'transform.select':
      return { keep: [] };
    case 'transform.derive':
      return { columns: { new_column: 'expression' } };
    case 'transform.cast':
      return { columns: { column: 'int64' } };
    case 'transform.validate':
      return { rules: [{ name: 'rule_name', check: 'column IS NOT NULL' }] };
    case 'transform.filter':
      return { condition: 'true' };
    case 'transform.join':
      return { type: 'inner', on: ['id'] };
    case 'transform.lookup':
      return { keys: { column: 'code' }, columns: [] };
    case 'transform.aggregate':
      return { group_by: [], aggregates: { rows: 'count(*)' } };
    case 'transform.sort':
      return { by: [] };
    case 'transform.dedupe':
      return { keys: [], keep: 'first' };
    case 'transform.sql':
      return { query: 'SELECT * FROM input_name' };
    case 'sink.csv':
      return { path: 'out/output.csv', single_file: true };
    case 'sink.parquet':
    case 'sink.json':
      return { path: 'out/output' };
    case 'sink.lakehouse':
      return { table: 'schema.table', mode: 'append' };
    case 'sink.postgres':
      return { table: 'public.table_name', mode: 'append' };
    default:
      return undefined;
  }
}

export function newPipeline(name: string): PipelineSpec {
  return { apiVersion: API_VERSION, kind: 'Pipeline', metadata: { name }, steps: [] };
}

// ---------------------------------------------------------------- layout

export const NODE_W = 172;
export const NODE_H = 64;
const COL_GAP = 212;
const ROW_GAP = 104;

/** Longest-path depth of each step from the sources (unknown refs ignored, cycles cut). */
export function depths(spec: PipelineSpec): Map<string, number> {
  const ids = new Set(spec.steps.map((s) => s.id));
  const parents = new Map<string, string[]>();
  for (const s of spec.steps) {
    parents.set(
      s.id,
      inputsOf(s)
        .map((b) => parseRef(b.ref).step)
        .filter((p) => ids.has(p)),
    );
  }
  const memo = new Map<string, number>();
  const visiting = new Set<string>();
  const depth = (id: string): number => {
    if (memo.has(id)) return memo.get(id)!;
    if (visiting.has(id)) return 0;
    visiting.add(id);
    const ps = parents.get(id) ?? [];
    const d = ps.length ? Math.max(...ps.map(depth)) + 1 : 0;
    visiting.delete(id);
    memo.set(id, d);
    return d;
  };
  for (const s of spec.steps) depth(s.id);
  // Pull steps without inputs (sources) right, next to their first consumer, so their
  // edges stay short instead of crossing the whole graph.
  const children = new Map<string, string[]>();
  for (const [id, ps] of parents) for (const p of ps) children.set(p, [...(children.get(p) ?? []), id]);
  for (const s of spec.steps) {
    if ((parents.get(s.id) ?? []).length) continue;
    const cs = children.get(s.id) ?? [];
    if (cs.length) memo.set(s.id, Math.max(0, Math.min(...cs.map((c) => memo.get(c) ?? 1)) - 1));
  }
  return memo;
}

/** Positions for every step: from `spec.layout` when present, otherwise left-to-right by
 *  depth, aligned with placed steps in the same column and never on top of them. */
export function positions(spec: PipelineSpec): Record<string, { x: number; y: number }> {
  const layout = spec.layout ?? {};
  const d = depths(spec);
  const out: Record<string, { x: number; y: number }> = {};
  const placed: { x: number; y: number }[] = [];
  const colX = new Map<number, number[]>();
  for (const s of spec.steps) {
    const p = layout[s.id];
    if (p) {
      out[s.id] = { x: p[0], y: p[1] };
      placed.push(out[s.id]);
      const dd = d.get(s.id) ?? 0;
      if (!colX.has(dd)) colX.set(dd, []);
      colX.get(dd)!.push(p[0]);
    }
  }
  const missing = spec.steps.filter((s) => !layout[s.id]);
  if (missing.length === 0) return out;

  // Column x: the x of placed steps at that depth, else one gap right of the previous column.
  const maxDepth = Math.max(0, ...Array.from(d.values()));
  const xs: number[] = [];
  for (let i = 0; i <= maxDepth; i++) {
    const known = colX.get(i);
    if (known && known.length) xs[i] = Math.min(...known);
    else xs[i] = i === 0 ? 40 : xs[i - 1] + COL_GAP;
    if (i > 0 && xs[i] < xs[i - 1] + NODE_W + 16) xs[i] = xs[i - 1] + COL_GAP;
  }

  // Order the missing steps of each column by their parents' y (barycenter), then spec order.
  const byCol = new Map<number, typeof missing>();
  for (const s of missing) {
    const c = d.get(s.id) ?? 0;
    if (!byCol.has(c)) byCol.set(c, []);
    byCol.get(c)!.push(s);
  }
  const order = spec.steps.map((s) => s.id);
  const top = placed.length ? Math.min(...placed.map((p) => p.y)) : 40;
  for (let c = 0; c <= maxDepth; c++) {
    const col = byCol.get(c);
    if (!col) continue;
    const bary = (s: StepSpec) => {
      const ys = inputsOf(s)
        .map((b) => out[parseRef(b.ref).step]?.y)
        .filter((y): y is number => y !== undefined);
      return ys.length ? ys.reduce((a, b) => a + b, 0) / ys.length : Number.POSITIVE_INFINITY;
    };
    col.sort((a, b) => bary(a) - bary(b) || order.indexOf(a.id) - order.indexOf(b.id));
    let nextFree = top;
    for (const s of col) {
      const want = bary(s);
      let y = Number.isFinite(want) ? Math.max(want, nextFree) : nextFree;
      const x = xs[c];
      while (placed.some((p) => Math.abs(p.x - x) < NODE_W + 8 && Math.abs(p.y - y) < NODE_H + 24)) y += ROW_GAP;
      out[s.id] = { x, y };
      placed.push(out[s.id]);
      nextFree = y + ROW_GAP;
    }
  }
  return out;
}
