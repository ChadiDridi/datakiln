// Typed client for the Datakiln REST API (docs/api.md). Same-origin `/api/...`.

export type Role = 'viewer' | 'editor' | 'admin';

export interface User {
  id: number;
  name: string;
  role: Role;
}

export type RunStatus = 'queued' | 'running' | 'succeeded' | 'failed' | 'cancelled';

export interface PipelineSummary {
  name: string;
  version: number;
  updated_at: string;
  updated_by: string;
  last_run_status: RunStatus | null;
  last_run_at: string | null;
}

export type ParamType = 'string' | 'int' | 'float' | 'bool' | 'date';

export interface ParamSpec {
  type: ParamType;
  default?: unknown;
  description?: string;
}

export type InputsSpec = Record<string, string> | string[];

export interface StepSpec {
  id: string;
  type: string;
  description?: string;
  connection?: string;
  input?: string;
  inputs?: InputsSpec;
  config?: unknown;
}

export interface PipelineSpec {
  apiVersion: string;
  kind: string;
  metadata: { name: string; description?: string; labels?: Record<string, string> };
  params?: Record<string, ParamSpec>;
  steps: StepSpec[];
  layout?: Record<string, [number, number]>;
}

export interface PipelineDoc {
  name: string;
  version: number;
  yaml: string;
  spec: PipelineSpec | null;
}

export interface PipelineVersion {
  version: number;
  created_at: string;
  created_by: string;
}

export interface StepType {
  type: string;
  description: string;
}

export interface Column {
  name: string;
  data_type: string;
  nullable?: boolean;
}

export interface Diagnostic {
  step: string | null;
  message: string;
}

export interface ValidateResult {
  valid: boolean;
  diagnostics: Diagnostic[];
  warnings: Diagnostic[];
  ports: { port: string; columns: Column[] }[];
  sinks?: { step: string; columns: Column[] }[];
}

export type Row = Record<string, unknown>;

export interface PreviewResult {
  columns?: Column[];
  rows?: Row[];
  error?: string;
  diagnostics?: Diagnostic[];
}

export interface Dataset {
  kind: 'file' | 'lakehouse' | 'postgres' | 'kafka' | string;
  connection?: string;
  name: string;
}

export interface SinkReport {
  step: string;
  target: string;
  dataset?: Dataset;
  rows: number;
  /** Fed by a `reject` port: these rows are rejected rows. */
  rejects?: boolean;
  millis: number;
}

export interface RunReport {
  millis?: number;
  run_id?: string;
  sources?: { step: string; dataset: Dataset }[];
  sinks?: SinkReport[];
  dropped?: { step: string; rows: number }[];
}

export interface LineageEdge {
  pipeline: string;
  direction: 'in' | 'out';
  step: string;
  dataset: string;
  rows: number | null;
  run_id: number;
  finished_at: string | null;
}

export interface Lineage {
  pipelines: string[];
  datasets: (Dataset & { id: string })[];
  edges: LineageEdge[];
}

export interface Run {
  id: number;
  pipeline: string;
  version: number;
  status: RunStatus;
  trigger: string;
  params: Record<string, unknown> | null;
  created_at: string;
  created_by: string;
  started_at: string | null;
  finished_at: string | null;
  rows: number | null;
  error: string | null;
  report: RunReport | null;
  claimed_by?: string | null;
  cancel_requested?: boolean;
}

export interface LogLine {
  ts: string;
  level: string;
  message: string;
}

export interface Schedule {
  id: number;
  pipeline: string;
  cron: string;
  params: Record<string, unknown> | null;
  enabled: boolean;
  next_at: string;
  last_run_id: number | null;
  created_by: string;
}

export interface Connection {
  name: string;
  type: string;
  url: string;
  updated_at: string;
  updated_by: string;
}

export interface Secret {
  name: string;
  updated_at: string;
  updated_by: string;
}

export interface UserRow {
  id: number;
  name: string;
  role: Role;
  created_at: string;
}

export interface CatalogTable {
  name: string;
  version: number;
  columns: Column[];
}

export interface Catalog {
  warehouse: string;
  tables: CatalogTable[];
}

export type Commit = Record<string, unknown> & {
  operation?: string;
  timestamp?: number;
  operationParameters?: Record<string, unknown>;
  operationMetrics?: Record<string, unknown>;
  version?: number;
};

export interface SqlResult {
  columns: Column[];
  rows: Row[];
  millis: number;
}

export interface AuditEntry {
  ts: string;
  actor: string;
  action: string;
  target: string;
  detail: string;
}

// ---------------------------------------------------------------- session

const TOKEN_KEY = 'datakiln.token';
const USER_KEY = 'datakiln.user';

export function getToken(): string | null {
  return localStorage.getItem(TOKEN_KEY);
}

export function storedUser(): User | null {
  try {
    const raw = localStorage.getItem(USER_KEY);
    return raw ? (JSON.parse(raw) as User) : null;
  } catch {
    return null;
  }
}

export function setSession(token: string, user: User) {
  localStorage.setItem(TOKEN_KEY, token);
  localStorage.setItem(USER_KEY, JSON.stringify(user));
}

export function clearSession() {
  localStorage.removeItem(TOKEN_KEY);
  localStorage.removeItem(USER_KEY);
}

let onUnauthorized: () => void = () => {};

/** Called when an authenticated call returns 401 (expired or revoked token). */
export function setUnauthorizedHandler(f: () => void) {
  onUnauthorized = f;
}

export class ApiError extends Error {
  constructor(
    public status: number,
    message: string,
  ) {
    super(message);
  }
}

async function request<T>(method: string, path: string, body?: unknown): Promise<T> {
  const headers: Record<string, string> = { Accept: 'application/json' };
  const token = getToken();
  if (token) headers.Authorization = `Bearer ${token}`;
  if (body !== undefined) headers['Content-Type'] = 'application/json';
  let res: Response;
  try {
    res = await fetch(`/api${path}`, {
      method,
      headers,
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  } catch {
    throw new ApiError(0, 'Cannot reach the Datakiln server.');
  }
  const text = await res.text();
  let data: unknown = null;
  if (text) {
    try {
      data = JSON.parse(text);
    } catch {
      data = { error: text };
    }
  }
  if (!res.ok) {
    const msg =
      data && typeof data === 'object' && 'error' in data
        ? String((data as { error: unknown }).error)
        : `${res.status} ${res.statusText}`;
    if (res.status === 401 && path !== '/login') {
      clearSession();
      onUnauthorized();
    }
    throw new ApiError(res.status, msg);
  }
  return data as T;
}

const enc = encodeURIComponent;

export const api = {
  login: (name: string, password: string) =>
    request<{ token: string; user: User }>('POST', '/login', { name, password }),
  logout: () => request<unknown>('POST', '/logout'),
  me: () => request<User>('GET', '/me'),

  steps: () => request<StepType[]>('GET', '/steps'),
  pipelines: () => request<PipelineSummary[]>('GET', '/pipelines'),
  pipeline: (name: string) => request<PipelineDoc>('GET', `/pipelines/${enc(name)}`),
  savePipeline: (name: string, spec: PipelineSpec) =>
    request<{ name: string; version: number }>('PUT', `/pipelines/${enc(name)}`, { spec }),
  deletePipeline: (name: string) => request<unknown>('DELETE', `/pipelines/${enc(name)}`),
  versions: (name: string) => request<PipelineVersion[]>('GET', `/pipelines/${enc(name)}/versions`),
  validate: (spec: PipelineSpec, params?: Record<string, unknown>) =>
    request<ValidateResult>('POST', '/validate', { spec, params: params ?? {} }),
  preview: (spec: PipelineSpec, port: string, limit = 100) =>
    request<PreviewResult>('POST', '/preview', { spec, port, limit }),

  startRun: (name: string, params?: Record<string, unknown>) =>
    request<Run>('POST', `/pipelines/${enc(name)}/runs`, { params: params ?? {} }),
  runs: (filter: { pipeline?: string; status?: string; limit?: number } = {}) => {
    const q = new URLSearchParams();
    // An empty `pipeline=` would match nothing: only send set filters.
    if (filter.pipeline) q.set('pipeline', filter.pipeline);
    if (filter.status) q.set('status', filter.status);
    if (filter.limit) q.set('limit', String(filter.limit));
    const s = q.toString();
    return request<Run[]>('GET', `/runs${s ? `?${s}` : ''}`);
  },
  run: (id: number) => request<Run>('GET', `/runs/${id}`),
  runLogs: (id: number) => request<LogLine[]>('GET', `/runs/${id}/logs`),
  cancelRun: (id: number) => request<Run>('POST', `/runs/${id}/cancel`),

  schedules: () => request<Schedule[]>('GET', '/schedules'),
  createSchedule: (pipeline: string, cron: string, params: Record<string, unknown>) =>
    request<Schedule>('POST', '/schedules', { pipeline, cron, params }),
  setScheduleEnabled: (id: number, enabled: boolean) =>
    request<Schedule>('PATCH', `/schedules/${id}`, { enabled }),
  deleteSchedule: (id: number) => request<unknown>('DELETE', `/schedules/${id}`),

  connections: () => request<Connection[]>('GET', '/connections'),
  putConnection: (name: string, type: string, url: string) =>
    request<unknown>('PUT', `/connections/${enc(name)}`, { type, url }),
  deleteConnection: (name: string) => request<unknown>('DELETE', `/connections/${enc(name)}`),
  secrets: () => request<Secret[]>('GET', '/secrets'),
  putSecret: (name: string, value: string) => request<unknown>('PUT', `/secrets/${enc(name)}`, { value }),
  deleteSecret: (name: string) => request<unknown>('DELETE', `/secrets/${enc(name)}`),
  users: () => request<UserRow[]>('GET', '/users'),
  createUser: (name: string, password: string, role: Role) =>
    request<unknown>('POST', '/users', { name, password, role }),
  deleteUser: (name: string) => request<unknown>('DELETE', `/users/${enc(name)}`),
  audit: (limit = 200) => request<AuditEntry[]>('GET', `/audit?limit=${limit}`),

  catalog: () => request<Catalog>('GET', '/catalog'),
  tableHistory: (table: string) => request<Commit[]>('GET', `/catalog/${enc(table)}/history`),
  sql: (query: string, limit?: number) => request<SqlResult>('POST', '/sql', { query, limit }),
  lineage: (dataset?: string) =>
    request<Lineage>('GET', `/lineage${dataset ? `?dataset=${enc(dataset)}` : ''}`),
};

const RANK: Record<Role, number> = { viewer: 0, editor: 1, admin: 2 };

export function can(user: User | null, role: Role): boolean {
  return !!user && RANK[user.role] >= RANK[role];
}
