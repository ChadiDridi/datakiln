# 02. System overview

## System context

```mermaid
flowchart LR
  dev[Developers and operators<br/>browser, CLI, Git]
  analyst[Analysts<br/>SQL tools, BI]
  admin[Administrators]
  dk[(Datakiln)]
  src[Source systems<br/>Postgres, MySQL, SQL Server, Oracle,<br/>files, SFTP, S3, Kafka, REST]
  tgt[Target systems<br/>databases, files, Kafka]
  obj[(Object storage or local disk<br/>lakehouse tables)]
  idp[Identity provider<br/>OIDC, LDAP, AD]
  vault[Secret store<br/>Vault, KMS, optional]
  obs[Monitoring<br/>Prometheus, OpenTelemetry, SIEM]
  bi[BI and notebooks<br/>Superset, Metabase, Power BI, Jupyter]

  dev --> dk
  admin --> dk
  analyst --> dk
  bi --> dk
  dk --> src
  dk --> tgt
  dk <--> obj
  dk --> idp
  dk --> vault
  dk --> obs
```

Datakiln runs inside the customer's network. It needs no internet access.

## Containers

One binary, `datakiln`, contains every container below. Subcommands choose which run in a
process: `datakiln serve --all` runs everything; `datakiln server` and `datakiln worker`
split the control plane from execution.

```mermaid
flowchart TB
  subgraph Clients
    studio[Studio<br/>React web app]
    cli[CLI]
    sqlc[SQL clients and BI]
  end

  subgraph CP[Control plane: datakiln server]
    api[API<br/>REST, WebSocket]
    sched[Scheduler<br/>schedules, queue, leases]
    comp[Compiler<br/>spec → IR]
    prev[Preview service]
    cat[Catalog and governance<br/>lineage, quality, grants]
    authz[Auth<br/>users, RBAC, OIDC, tokens]
    sec[Secrets]
    sqlgw[SQL gateway<br/>Postgres wire, Flight SQL]
  end

  subgraph EX[Execution: datakiln worker]
    runner[Task runner]
    engine[Engine<br/>DataFusion + Arrow]
    conns[Connectors]
    plug[Plugin host<br/>out-of-process connectors]
  end

  meta[(Metadata store<br/>SQLite or Postgres)]
  lake[(Lakehouse storage<br/>local disk, S3, MinIO)]
  scratch[(Scratch disk<br/>spill, preview cache)]

  studio --> api
  cli --> api
  sqlc --> sqlgw
  api --> comp
  api --> prev
  api --> cat
  api --> authz
  api --> sched
  api --> sec
  sched --> meta
  cat --> meta
  authz --> meta
  sec --> meta
  runner -- gRPC: lease, progress, result --> sched
  runner --> engine
  engine --> conns
  conns --> plug
  engine --> lake
  engine --> scratch
  prev --> engine
  sqlgw --> engine
  sqlgw --> cat
```

| Container | Responsibility | Key technology |
|---|---|---|
| Studio | Canvas designer, preview grids, SQL editor, runs and monitoring, catalog, admin | React 19, TypeScript, React Flow, Monaco, Apache Arrow JS |
| API | Resources (projects, connections, pipelines, jobs, runs, tables), validation, streaming events | axum, utoipa (OpenAPI), WebSocket |
| Compiler | Spec → validated, typed, optimized intermediate representation (IR) | `kiln-compiler`, sqlparser |
| Preview service | Runs a subgraph on samples with a short timeout and a cache | engine in preview mode |
| Scheduler | Turns schedules and triggers into runs, queues tasks, assigns them to workers, handles retries | metadata store, leases |
| Catalog and governance | Tables, schemas, lineage, quality results, grants, search | metadata store |
| Auth | Local users, OIDC, LDAP, API tokens, role bindings, audit | argon2, openidconnect |
| Secrets | Envelope encryption of connection credentials, optional Vault | AES-256-GCM |
| SQL gateway | SQL sessions for BI tools, permission-aware catalog | pgwire, arrow-flight (Flight SQL), DataFusion |
| Task runner | Leases tasks, runs them, reports progress and metrics | tonic (gRPC) |
| Engine | Executes the IR on Arrow record batches with memory limits and spilling | DataFusion |
| Connectors | Read and write external systems; push filters and projections down | Rust drivers |
| Plugin host | Runs out-of-process connectors over Arrow Flight (JDBC bridge, Python) | tonic, arrow-flight |
| Metadata store | All platform state | SQLite (single node) or Postgres (HA) |
| Lakehouse storage | Table data and logs | object_store, Delta Lake |

## Deployment topologies

### Single node (default)

```mermaid
flowchart LR
  b[Browser] --> p[datakiln serve --all<br/>Studio + server + worker]
  p --> s[(SQLite file)]
  p --> d[(Local disk<br/>lakehouse, scratch)]
```

- One binary, one data directory. Install in minutes, suitable for small teams and proofs
  of concept.
- Backups: SQLite online backup plus a copy of the data directory.

### High availability

```mermaid
flowchart LR
  lb[Load balancer, TLS] --> s1[server 1]
  lb --> s2[server 2]
  s1 --> pg[(Postgres<br/>primary + replica)]
  s2 --> pg
  w1[worker 1] -- mTLS gRPC --> lb
  w2[worker 2] -- mTLS gRPC --> lb
  w3[worker N] -- mTLS gRPC --> lb
  w1 --> m[(MinIO or S3)]
  w2 --> m
  w3 --> m
  s1 --> m
  s2 --> m
  s1 --> idp[OIDC / LDAP]
```

- Servers are stateless; one holds the scheduler leadership through a Postgres advisory lock.
- Workers connect out to the servers, so they can sit in network zones close to the sources.
  Workers carry labels (for example `zone=dmz`, `gpu=false`) and tasks can require labels.
- The SQL gateway runs on the servers or on dedicated workers (`datakiln worker --sql`).

### Kubernetes (v0.3)

Helm chart with server and worker Deployments, worker autoscaling on queue depth
(KEDA or HPA with a custom metric), Postgres and MinIO as external dependencies.

### Air-gapped

Offline bundle: binary, container images, checksums, SBOM and signatures. No telemetry, no
external calls at runtime, Studio assets embedded in the binary.

## Main flows

### Design and preview

```mermaid
sequenceDiagram
  participant U as Studio
  participant A as API
  participant C as Compiler
  participant P as Preview service
  participant E as Engine
  U->>A: PUT pipeline draft (spec)
  A->>C: compile(spec)
  C-->>A: typed graph or located errors
  A-->>U: schemas per port, errors per step
  U->>A: POST preview (step, port, limit 1000)
  A->>P: preview(subgraph up to step)
  P->>P: sample cache lookup per source
  P->>E: run subgraph with limit, 30 s timeout
  E-->>P: Arrow batches
  P-->>U: Arrow IPC stream + row counts per step
```

### Scheduled run

```mermaid
sequenceDiagram
  participant S as Scheduler (leader)
  participant M as Metadata store
  participant W as Worker
  participant E as Engine
  participant X as Sources and sinks
  S->>M: insert run + task attempts (status queued)
  W->>S: LeaseTask(labels, free slots)
  S->>M: claim attempt (lease 60 s)
  S-->>W: compiled IR + resolved connection secrets
  W->>E: execute
  E->>X: read, transform, write (prepare)
  W-->>S: progress, metrics (every 2 s), heartbeat (every 10 s)
  E->>X: commit sinks
  W->>S: CompleteTask(result, metrics, new state)
  S->>M: attempt succeeded, run succeeded, state advanced
```

### SQL query from a BI tool

1. The client connects to the Postgres-compatible port and authenticates (password or token).
2. The gateway builds a DataFusion session whose catalog only shows tables the user may read.
3. The query is planned and executed against lakehouse tables; results stream back.
4. The query, user and duration are written to the audit log.
