# 06. Orchestration

## Responsibilities

- Turn schedules and triggers into runs.
- Expand a job into task attempts respecting dependencies.
- Queue attempts and hand them to workers that have capacity and matching labels.
- Detect lost workers, time out stuck tasks, retry failures with backoff.
- Enforce concurrency limits: per job, per connection, per worker, global.
- Record everything for monitoring, audit and lineage.

## Triggers

| Trigger | Phase | Notes |
|---|---|---|
| Manual (Studio, CLI, API) | v0.1 | With parameter overrides |
| Cron with time zone | v0.1 | Standard 5-field cron plus seconds optional; daylight saving handled by the `chrono-tz` zone |
| Upstream job success | v0.2 | Cross-job dependency |
| File arrival | v0.2 | Polling of a path or prefix (local, SFTP, S3) with a stable-size check |
| Webhook | v0.2 | Signed with an HMAC token |
| Table change | v0.3 | A Delta table received a new commit |

Every run has a **logical date** (the schedule tick it belongs to, or now for manual runs).
Pipelines can use it as `${run.logical_date}` so reruns and backfills are deterministic.

## Run and attempt state machine

```mermaid
stateDiagram-v2
  [*] --> Queued
  Queued --> Leased: worker claims
  Queued --> Cancelled: user cancels
  Leased --> Running: worker starts
  Leased --> Queued: lease expires before start
  Running --> Succeeded
  Running --> Failed
  Running --> Cancelling: user cancels
  Running --> Lost: heartbeat missing past lease expiry
  Running --> TimedOut: task timeout
  Cancelling --> Cancelled
  Failed --> RetryWait: attempts left
  Lost --> RetryWait: attempts left
  TimedOut --> RetryWait: attempts left and retry_on_timeout
  RetryWait --> Queued: backoff elapsed (new attempt)
  Succeeded --> [*]
  Failed --> [*]
  Cancelled --> [*]
  TimedOut --> [*]
  Lost --> [*]
```

- An **attempt** follows this machine. A retry creates a new attempt row; attempts are
  never reused.
- A **run** is derived from its attempts: `Running` while any task runs or waits,
  `Succeeded` when all required tasks succeed, `Failed` when a task fails without retries
  left and `run_if` rules prevent the rest, `Cancelled` on user cancel.
- State changes are written with a compare-and-set on the previous state
  (`UPDATE ... WHERE id = ? AND status = ?`), so concurrent actors cannot produce illegal
  transitions.

## Queue and leases

Postgres mode:

```sql
-- A worker claims up to :slots attempts it can run
UPDATE task_attempts SET status = 'leased', worker_id = :worker,
       lease_expires_at = now() + interval '60 seconds'
WHERE id IN (
  SELECT id FROM task_attempts
  WHERE status = 'queued' AND required_labels <@ :worker_labels
  ORDER BY priority DESC, queued_at
  LIMIT :slots
  FOR UPDATE SKIP LOCKED)
RETURNING id;
```

- Workers call `LeaseTask` through the server (workers never talk to the database
  directly). The server runs the claim and returns the compiled IR and the secrets the task
  needs.
- Heartbeat every 10 s extends the lease to 60 s from now. A reaper on the leader marks
  attempts `Lost` when the lease expires, then the retry policy applies.
- A worker that loses its lease (network partition) stops the task and aborts its sinks;
  the commit step checks the lease is still held before committing (fencing token = attempt
  id + lease generation, checked by the server on `CompleteTask` and before each sink
  commit).

SQLite mode (single node): the same table and transitions, claims serialized by one
in-process dispatcher, no network leases (heartbeats are local).

## Scheduler leadership

- Every server runs the scheduler loop, but only the leader acts. Leadership is a Postgres
  advisory lock held on a dedicated connection; losing the connection loses leadership.
- The leader materializes due schedule ticks every second. Ticks are inserted with a unique
  constraint on `(schedule_id, logical_date)`, so a new leader after failover cannot create
  duplicates.
- Only runs created by a tick carry its `schedule_id`. A manual rerun of a tick or a
  backfill run has no `schedule_id` (backfill runs carry a `backfill_id`), so the
  constraint never blocks them. A retry is a new attempt inside the same run.
- Missed ticks during downtime follow the schedule's `catchup` policy: `none` (default,
  only the latest), `all`, or `last_n`.

## Retries, timeouts and idempotency

- Policy per job and per task: `max` attempts, backoff (`fixed`, `exponential` with
  jitter), `retry_on` (all errors, or only transient: network, deadlock, lost worker).
- Task timeout and run timeout; a timed-out task is cancelled cooperatively, then forcibly
  after a grace period.
- Retries are safe because sinks are idempotent (see the commit protocol in
  [05-connectors.md](05-connectors.md#commit-protocol-and-delivery-guarantees)). SQL and
  HTTP tasks are retried only when marked `idempotent: true`.

## Backfill (v0.2)

`datakiln backfill <job> --from 2026-01-01 --to 2026-03-31 [--parallel 4]` creates one
run per schedule tick in the range, with those logical dates, limited by `--parallel` and
the job's `max_active_runs`. Backfill runs are tagged and can be cancelled as a group.

## Concurrency limits

| Limit | Scope | Enforced by |
|---|---|---|
| `max_active_runs` | Job | Scheduler before queueing |
| `max_connections` | Connection | Scheduler quota and worker semaphore |
| `slots` | Worker | Worker in `LeaseTask` |
| `memory_slot_size` | Task | Worker memory pool share |
| `global.max_running_tasks` | Installation | Scheduler |

## Notifications

On run events (failure, success, long-running, recovered): email (SMTP), Microsoft Teams
and Slack webhooks, generic webhook. Notifications are rate-limited per job to avoid
floods during incidents.
