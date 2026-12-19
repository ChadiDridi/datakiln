# 09. Studio, API and CLI

## Studio (web app)

| Concern | Choice |
|---|---|
| Framework | React 19, TypeScript, Vite |
| Canvas | React Flow (`@xyflow/react`): nodes per step, typed ports, edges with live row counts |
| Code editors | Monaco for SQL and expressions, with completion from the schema on the step's input ports |
| Data grids | TanStack Table with virtualization; data arrives as Arrow IPC and is read with Apache Arrow JS without converting to JSON |
| Server state | TanStack Query; WebSocket for run events and logs |
| Styling | Tailwind CSS |
| Languages | English, French, Arabic (right to left) from the start |
| Delivery | Built assets embedded in the binary (`rust-embed`) and served by the API server |

### Pages

| Page | Purpose |
|---|---|
| Home | Recent pipelines, failed runs, quick start |
| Connections | Create, test, browse datasets with schemas and sample data |
| Pipeline designer | Canvas, step palette, configuration panel, per-port schema, preview grid, problems list, run button, version history and diff |
| Jobs | Task DAG editor, schedules, parameters, policies |
| Runs | List with filters; run detail with the task DAG, step metrics on the canvas, logs streaming, rejects sample, rerun from failed task |
| Catalog | Search tables, columns and tags; table page with schema, sample, history (time travel), lineage graph, quality results, grants |
| SQL editor | Queries with results grid, saved queries, explain plan |
| Admin | Users, groups, roles, workers, settings, audit log, licence notices |

### Designer behaviour

- Every edit is sent (debounced 300 ms) to the compile endpoint; the canvas shows schemas on
  ports and problems on steps within about 200 ms.
- Drafts autosave; "Publish" creates an immutable pipeline version with a message.
- Undo and redo are local; concurrent editing is prevented with an edit lock per pipeline
  (shown with the holder's name), released on inactivity.
- The YAML view is always available and editable; it round-trips with the canvas.

## REST and WebSocket API

Base path `/api/v1`. JSON, except data payloads (`application/vnd.apache.arrow.stream`).
OpenAPI 3.1 is generated from the Rust handlers (`utoipa`) and published with each release.
Pagination by cursor; errors follow RFC 9457 problem details with a stable `code`.

| Area | Endpoints |
|---|---|
| Auth | `POST /auth/login`, `POST /auth/refresh`, `POST /auth/logout`, `GET /auth/oidc/{provider}/start`, `GET /auth/oidc/{provider}/callback`, `GET /me` |
| Workspaces and projects | `GET/POST /workspaces`, `GET/POST /workspaces/{ws}/projects`, `GET/PATCH/DELETE /projects/{p}` |
| Environments | `GET/POST /projects/{p}/environments`, `PATCH /environments/{e}` |
| Connections | `GET/POST /projects/{p}/connections`, `GET/PATCH/DELETE /connections/{c}`, `POST /connections/{c}/test`, `GET /connections/{c}/datasets`, `GET /connections/{c}/datasets/{d}/schema`, `GET /connections/{c}/datasets/{d}/sample` |
| Connector types | `GET /connector-types`, `GET /connector-types/{t}` (configuration JSON Schema) |
| Pipelines | `GET/POST /projects/{p}/pipelines`, `GET/PATCH/DELETE /pipelines/{id}`, `PUT /pipelines/{id}/draft`, `POST /pipelines/{id}/compile`, `POST /pipelines/{id}/preview`, `POST /pipelines/{id}/publish`, `GET /pipelines/{id}/versions`, `GET /pipelines/{id}/versions/{v}`, `GET /pipelines/{id}/lineage`, `POST /pipelines/{id}/lock`, `DELETE /pipelines/{id}/lock` |
| Step types | `GET /step-types` (palette with configuration schemas) |
| Jobs | `GET/POST /projects/{p}/jobs`, `GET/PATCH/DELETE /jobs/{id}`, `POST /jobs/{id}/runs`, `POST /jobs/{id}/backfills` |
| Schedules | `GET/POST /jobs/{id}/schedules`, `PATCH/DELETE /schedules/{s}`, `POST /schedules/{s}/pause`, `POST /schedules/{s}/resume` |
| Runs | `GET /runs`, `GET /runs/{r}`, `POST /runs/{r}/cancel`, `POST /runs/{r}/retry`, `GET /runs/{r}/tasks`, `GET /runs/{r}/logs`, `GET /runs/{r}/metrics`, `GET /runs/{r}/rejects/{step}` |
| Pipeline state | `GET /pipelines/{id}/state`, `PUT /pipelines/{id}/state/{step}` (reset or set watermark) |
| Catalog | `GET /catalogs`, `GET /catalogs/{c}/schemas`, `GET /tables/{fqn}`, `GET /tables/{fqn}/history`, `POST /tables/{fqn}/restore`, `GET /tables/{fqn}/sample`, `GET /tables/{fqn}/lineage`, `GET /tables/{fqn}/quality`, `GET /search?q=` |
| Grants | `GET/POST/DELETE /grants` |
| SQL | `POST /sql` (streams Arrow or JSON), `POST /sql/explain`, `GET/POST /saved-queries` |
| Admin | `GET/POST /users`, `GET/POST /groups`, `GET/POST /role-bindings`, `GET /workers`, `POST /workers/join-tokens`, `GET /audit`, `GET/PATCH /settings` |
| Import | `POST /projects/{p}/imports/talend` (upload archive, returns report and created pipelines) |
| System | `GET /health/live`, `GET /health/ready`, `GET /version`, `GET /metrics` (Prometheus, separate port by default) |

WebSocket `GET /api/v1/ws`: the client subscribes to topics (`run:{id}`, `run:{id}:logs`,
`pipeline:{id}:lock`, `workers`); the server pushes events
`{topic, type, data, seq}`; reconnects resume from the last `seq`.

## CLI

`datakiln` is both the server and the CLI. Client commands talk to a server through the API
with a token (`DATAKILN_URL`, `DATAKILN_TOKEN`), except `validate` and `run --local`.

| Command | Purpose |
|---|---|
| `datakiln serve --all`, `datakiln server`, `datakiln worker` | Run the platform |
| `datakiln init <dir>` | Create a project folder with example specs |
| `datakiln validate <path>` | Compile specs offline (CI) |
| `datakiln run <pipeline> [--local] [--param k=v]` | Run on the server, or locally without a server (developer machines, tests) |
| `datakiln deploy <dir> --env prod` | Publish specs from a folder or Git checkout to an environment |
| `datakiln runs list`, `runs logs <id> --follow`, `runs cancel <id>` | Operate |
| `datakiln backfill <job> --from --to` | Backfill |
| `datakiln sql "<query>"` | Query the lakehouse |
| `datakiln import talend <archive>` | Convert Talend jobs |
| `datakiln admin create-user`, `admin rotate-master-key`, `admin backup` | Administration |
| `datakiln migrate` | Apply metadata migrations (also automatic at server start unless disabled) |

## Git integration and environments (v0.2)

- A project can be linked to a Git repository (HTTPS or SSH, credentials stored as
  secrets). Specs are stored as files: `pipelines/<name>.yaml`, `jobs/<name>.yaml`,
  `connections/<name>.yaml` (without secrets).
- The Studio works on a branch, commits on publish, and can open a merge request through
  the Git host's API (GitLab, GitHub, Gitea, Azure DevOps).
- Promotion: environments pin a Git ref or a set of published versions; deploying to
  `prod` needs the `operator` or `admin` role, optionally an approval.
- Git operations use `gix` (pure Rust).

## Talend importer (v0.2)

Goal: convert most Talend Open Studio data integration jobs automatically and report
clearly what was not converted.

1. **Input:** an exported Talend project or job archive (`.item` XML files plus
   `.properties`, contexts, metadata connections).
2. **Parse:** the job XML gives nodes (components with their parameters), connections
   (`FLOW`, `REJECT`, `LOOKUP`, triggers such as `OnSubjobOk`), contexts (variables) and
   metadata. There is no published schema: the parser is built and tested against a corpus
   of real exported jobs, with unknown elements kept for the report.
3. **Map:** each component maps to steps:

   | Talend component | Datakiln |
   |---|---|
   | `tFileInputDelimited`, `tFileOutputDelimited` | `source.file` / `sink.file` (CSV) |
   | `tFileInputExcel`, `tFileOutputExcel` | Excel source and sink |
   | `tDBInput` / `tPostgresqlInput`, `tMysqlInput`, `tMSSqlInput`, `tOracleInput` | database sources (query kept) |
   | `tDBOutput` and vendor variants | database sinks (action → write mode) |
   | `tMap` | `lookup` / `join` + `derive` + `filter` + `split` (one output per tMap output, reject outputs to reject ports) |
   | `tFilterRow` | `filter` (with reject) |
   | `tAggregateRow` | `aggregate` |
   | `tSortRow` | `sort` |
   | `tUniqRow` | `dedupe` |
   | `tUnite` | `union` |
   | `tJoin` | `join` |
   | `tConvertType` | `cast` |
   | `tLogRow` | dropped (preview replaces it) |
   | `tRunJob`, `OnSubjobOk` triggers | job tasks with dependencies |
   | Context variables | parameters and environments |

4. **Expressions:** Talend expressions are Java. A translator covers common patterns
   (`StringHandling.*`, `TalendDate.*`, string methods, ternaries, null checks,
   `Relational.ISNULL`) into SQL expressions; anything else becomes a `TODO` placeholder
   flagged in the report.
5. **Output:** pipelines and jobs in a project, plus an HTML and JSON report per job:
   converted, converted with warnings, not converted (with the component list).
6. **Scope:** standard data integration components only. Big Data (Spark) jobs, ESB routes
   and custom Java components are out of scope.
