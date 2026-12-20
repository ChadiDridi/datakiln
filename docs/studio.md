# Studio guide

The Studio is Datakiln's web interface. It is served by `datakiln serve` (built with
`--features studio`, as the container image is) at the server's address, by default
http://127.0.0.1:7070. Everything it does goes through the [REST API](api.md), so anything
shown here can also be scripted.

The screenshots below were taken from the container image with the
[Studio demo](../examples/studio-demo) data; follow that page to get the same state on
your machine.

## Sign in

![Sign-in page](images/01-login.png)

The first start creates the user `admin` with the password in `DATAKILN_ADMIN_PASSWORD`.
Admins add other users with one of three roles: **viewer** (read pipelines, runs, schedules
and the catalog), **editor** (also edit, preview and run pipelines, manage schedules and
query SQL) and **admin** (also users, connections, secrets and the audit log).

## Pipelines

![Pipeline list](images/02-pipelines.png)

Each pipeline is a versioned YAML spec. Saving a change creates a new version; runs record
the version they ran. The list shows the latest run of each pipeline, and you can start a
run from here.

## Design a pipeline

![Pipeline editor](images/03-editor.png)

The editor shows the pipeline as a graph. Drag steps from the palette on the left (sources,
transforms, sinks) onto the canvas and connect their ports. Orange dashed edges carry
**rejected rows**: a `cast` or `lookup` step sends rows it cannot convert or match to its
`reject` port, with an error code and message, instead of failing the run.

![Validated pipeline with step details](images/04-editor-validated.png)

**Validate** checks the whole pipeline without running it: every step's config, every
connection between steps, and the schema of every port. Select a step to edit its config
and see the columns it produces.

![Preview of a reject port](images/05-editor-preview.png)

**Preview** runs the pipeline up to the selected port on the real data and shows the first
rows. Here, the `typed.reject` port holds the two rows whose amount or date could not be
parsed, with the reason in `__error_message`.

![YAML view](images/06-editor-yaml.png)

The YAML tab shows the same pipeline as text. It is the format stored in the server, used
by the command line (`datakiln run`) and suited to code review in git.

## Runs

![Run list](images/07-runs.png)

Runs are queued and executed by the server or by `datakiln worker` processes. Each run is
all-or-nothing: sinks are staged and committed together at the end, so a failed run leaves
the previous outputs untouched.

![Run detail](images/08-run-detail.png)

A run's page shows what it read and wrote, rows per sink, and the quality counts:
**accepted** rows reached a normal sink, **rejected** rows went to a reject sink and
**dropped** rows were discarded by a step with `on_error: drop`. A running run has a
**Stop** button; it stops before anything is committed.

![Run stopped by a quality check](images/09-run-failed.png)

A sink can declare expectations, for example `expect: { max_rows: 0 }` on the reject sink.
If a run breaks one, nothing is committed, and the run fails with the reason.

## Schedules

![Schedules](images/10-schedules.png)

![New schedule](images/11-schedule-new.png)

Schedules start a pipeline's current version on a cron expression (UTC), with optional
parameters. When several servers or workers share the data directory, each occurrence
still runs once.

## Catalog

![Catalog](images/12-catalog.png)

The catalog lists the lakehouse (Delta Lake) tables written by pipelines, with their
columns and commit history: each write, merge or overwrite is a version you can read back
(time travel) with a `source.lakehouse` step.

## Lineage

![Lineage](images/13-lineage.png)

Lineage shows which datasets each pipeline read and wrote in its latest succeeded run, and
which other pipelines read its outputs. Click a dataset to see only the pipelines that
touch it.

## SQL

![SQL](images/14-sql.png)

Read-only SQL over the lakehouse tables. Statements that change data (DDL, DML, `COPY`,
`SET`) are refused. BI tools can run the same queries over the PostgreSQL protocol when the
server is started with `--pg-bind`.

## Admin

![Connections](images/15-admin-connections.png)

![New connection](images/19-admin-connection-new.png)

Connections hold the address of a PostgreSQL database or Kafka cluster, used by steps with
`connection: name`. Passwords go in secrets and are referenced as `${secret.name}`, so the
connection URL can be shown to editors without revealing them. A connection with a missing
secret only affects the pipelines that use it.

![Secrets](images/16-admin-secrets.png)

Secrets are encrypted at rest with the server's master key and can be replaced or deleted,
but never read back, through the Studio or the API.

![Users](images/17-admin-users.png)

![Audit log](images/18-admin-audit.png)

The audit log records sign-ins, pipeline saves, runs, SQL queries and every admin change,
with who did it and when.
