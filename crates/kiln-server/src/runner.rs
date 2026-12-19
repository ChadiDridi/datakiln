//! Run queue, executor and scheduler.
//!
//! Runs are rows in `runs`. Any number of processes may share one data directory (one
//! `datakiln serve` and several `datakiln worker`s on the same host): each claims queued
//! runs in an immediate transaction, at most one running run per pipeline across all of
//! them (so incremental windows are never read twice), up to its `max_concurrent_runs`.
//!
//! A claimed run holds a lease that its process renews every third of the lease. A run
//! whose lease expired (its process died or hung) is marked failed by whichever process
//! looks next; a process that lost its lease stops the run before commit and never
//! overwrites the row. Cancelling a running run sets a flag that the renewal reads; the run
//! stops if it has not started committing.
//!
//! The scheduler turns due cron schedules into queued runs with a compare-and-set on the
//! schedule's next time, so several schedulers fire each occurrence once.

use crate::AppState;
use crate::db::{now, ts};
use crate::error::{ApiError, ApiResult};
use kiln_spec::PipelineSpec;
use rusqlite::{OptionalExtension, TransactionBehavior};
use std::sync::Arc;

/// Marks runs whose lease has expired as failed. Returns how many.
fn reap(c: &rusqlite::Connection) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE runs SET status = 'failed', finished_at = ?1, \
         error = 'the process running it stopped (its lease expired); outputs were committed only if every sink had committed' \
         WHERE status = 'running' AND (lease_until IS NULL OR lease_until < ?1)",
        [now()],
    )
}

/// At startup: fail runs whose process is gone. Runs of live processes keep their leases.
pub fn recover(state: &AppState) -> ApiResult<()> {
    let n = state.db.with(|c| reap(c))?;
    if n > 0 {
        eprintln!("marked {n} interrupted run(s) as failed");
    }
    Ok(())
}

/// Starts the executor (unless `max_concurrent_runs` is 0) and the scheduler.
pub fn start(state: AppState) {
    if state.config.max_concurrent_runs > 0 {
        tokio::spawn(executor(state.clone()));
    }
    tokio::spawn(scheduler(state));
}

/// Starts the executor only: `datakiln worker`.
pub fn start_worker(state: AppState) {
    tokio::spawn(executor(state));
}

fn insert_run(
    c: &rusqlite::Connection,
    pipeline: &str,
    params: &str,
    trigger: &str,
    by: &str,
) -> rusqlite::Result<Option<i64>> {
    let version: Option<i64> =
        c.query_row("SELECT version FROM pipelines WHERE name = ?1", [pipeline], |r| r.get(0)).optional()?;
    let Some(version) = version else { return Ok(None) };
    c.execute(
        "INSERT INTO runs (pipeline, version, status, trigger, params, created_at, created_by) \
         VALUES (?1, ?2, 'queued', ?3, ?4, ?5, ?6)",
        (pipeline, version, trigger, params, now(), by),
    )?;
    Ok(Some(c.last_insert_rowid()))
}

/// Inserts a queued run of the pipeline's current version.
pub fn enqueue(
    state: &AppState,
    pipeline: &str,
    params: &serde_json::Map<String, serde_json::Value>,
    trigger: &str,
    by: &str,
) -> ApiResult<i64> {
    let params = serde_json::Value::Object(params.clone()).to_string();
    let id = state.db.with(|c| insert_run(c, pipeline, &params, trigger, by))?;
    let id = id.ok_or_else(|| ApiError::not_found(format!("pipeline `{pipeline}`")))?;
    state.wake.notify_one();
    Ok(id)
}

async fn executor(state: AppState) {
    let slots = Arc::new(tokio::sync::Semaphore::new(state.config.max_concurrent_runs.max(1)));
    loop {
        let permit = slots.clone().acquire_owned().await.expect("semaphore is never closed");
        match claim(&state) {
            Ok(Some(run)) => {
                let state = state.clone();
                tokio::spawn(async move {
                    let id = run.id;
                    // A panic in a run must not leave it `running` until its lease expires.
                    let result = tokio::spawn(execute(state.clone(), run)).await;
                    if let Err(e) = result {
                        finish(&state, id, Err(format!("the run crashed: {e}")));
                    }
                    drop(permit);
                    state.wake.notify_one();
                });
            }
            Ok(None) => {
                drop(permit);
                // Other processes cannot wake this one: poll every tick.
                let _ = tokio::time::timeout(state.config.tick, state.wake.notified()).await;
            }
            Err(e) => {
                drop(permit);
                eprintln!("run queue: {}", e.message);
                tokio::time::sleep(state.config.tick).await;
            }
        }
    }
}

struct Claimed {
    id: i64,
    spec: String,
    params: String,
}

fn lease_end(state: &AppState) -> String {
    ts(chrono::Utc::now() + chrono::Duration::from_std(state.config.lease).unwrap_or(chrono::Duration::seconds(30)))
}

fn claim(state: &AppState) -> ApiResult<Option<Claimed>> {
    let lease = lease_end(state);
    state.db.with(|c| {
        // Immediate: take the write lock before reading, so two processes never pick the
        // same run (a deferred transaction would also fail with SQLITE_BUSY on upgrade).
        let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let reaped = reap(&tx)?;
        if reaped > 0 {
            eprintln!("marked {reaped} run(s) with an expired lease as failed");
        }
        let next: Option<(i64, String, i64, String)> = tx
            .query_row(
                "SELECT r.id, r.pipeline, r.version, r.params FROM runs r WHERE r.status = 'queued' \
                 AND NOT EXISTS (SELECT 1 FROM runs x WHERE x.pipeline = r.pipeline AND x.status = 'running') \
                 ORDER BY r.id LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        let Some((id, pipeline, version, params)) = next else {
            tx.commit()?;
            return Ok(None);
        };
        tx.execute(
            "UPDATE runs SET status = 'running', started_at = ?1, claimed_by = ?2, lease_until = ?3 WHERE id = ?4",
            (now(), &state.instance, &lease, id),
        )?;
        let spec: String = tx.query_row(
            "SELECT spec FROM pipeline_versions WHERE name = ?1 AND version = ?2",
            (&pipeline, version),
            |r| r.get(0),
        )?;
        tx.commit()?;
        Ok(Some(Claimed { id, spec, params }))
    })
}

enum Renewal {
    Held,
    CancelRequested,
    Lost,
}

fn renew(state: &AppState, id: i64) -> ApiResult<Renewal> {
    let lease = lease_end(state);
    let row: Option<i64> = state.db.with(|c| {
        c.query_row(
            "UPDATE runs SET lease_until = ?1 WHERE id = ?2 AND claimed_by = ?3 AND status = 'running' \
             RETURNING cancel_requested",
            (&lease, id, &state.instance),
            |r| r.get(0),
        )
        .optional()
    })?;
    Ok(match row {
        None => Renewal::Lost,
        Some(0) => Renewal::Held,
        Some(_) => Renewal::CancelRequested,
    })
}

/// Renews the lease of run `id` until aborted; publishes a reason to stop when the run is
/// cancelled or the lease is lost.
async fn heartbeat(state: AppState, id: i64, stop: tokio::sync::watch::Sender<Option<String>>) {
    let every = state.config.lease / 3;
    loop {
        tokio::time::sleep(every).await;
        let (reason, lost) = match renew(&state, id) {
            Ok(Renewal::Held) => continue,
            Ok(Renewal::CancelRequested) => ("cancelled by a user", false),
            Ok(Renewal::Lost) => ("this process lost the run's lease", true),
            // A busy database is transient; the lease outlasts a few failed renewals.
            Err(_) => continue,
        };
        if stop.borrow().is_none() {
            state.db.log(id, "warn", &format!("stopping: {reason}"));
            let _ = stop.send(Some(reason.to_string()));
        }
        if lost {
            return;
        }
        // Cancelled: keep the lease while the run stops.
    }
}

/// Completes with the reason once `rx` carries one.
async fn stopped(mut rx: tokio::sync::watch::Receiver<Option<String>>) -> String {
    loop {
        let current = rx.borrow().clone();
        if let Some(reason) = current {
            return reason;
        }
        if rx.changed().await.is_err() {
            return std::future::pending().await;
        }
    }
}

async fn execute(state: AppState, run: Claimed) {
    let id = run.id;
    let (tx, rx) = tokio::sync::watch::channel(None);
    let beat = tokio::spawn(heartbeat(state.clone(), id, tx));
    let result = async {
        let spec = PipelineSpec::from_yaml(&run.spec).map_err(|e| e.to_string())?;
        let params: serde_json::Map<String, serde_json::Value> =
            serde_json::from_str(&run.params).map_err(|e| e.to_string())?;
        let params = params_to_strings(&params);
        let opts = state.compile_options(params, true).map_err(|e| e.message)?;
        let ctx = kiln_engine::new_session(&state.engine_options()).map_err(|e| e.to_string())?;
        state.db.log(id, "info", &format!("compiling `{}`", spec.metadata.name));
        let compiled = kiln_engine::compile(spec, ctx, &opts).await.map_err(|e| e.to_string())?;
        for w in &compiled.warnings {
            state.db.log(id, "warn", &w.to_string());
        }
        state.db.log(id, "info", &format!("running sinks: {}", compiled.sink_steps().join(", ")));
        compiled.run_until(stopped(rx)).await.map_err(|e| e.to_string())
    }
    .await;
    beat.abort();
    if let Ok(report) = &result {
        for s in &report.sinks {
            state.db.log(id, "info", &format!("sink `{}`: {} rows in {} ms", s.step, s.rows, s.millis));
        }
    }
    finish(&state, id, result);
}

pub fn params_to_strings(params: &serde_json::Map<String, serde_json::Value>) -> Vec<(String, String)> {
    params.iter().map(|(k, v)| (k.clone(), v.as_str().map(str::to_string).unwrap_or_else(|| v.to_string()))).collect()
}

fn finish(state: &AppState, id: i64, result: Result<kiln_engine::RunReport, String>) {
    let outcome = state.db.with(|c| {
        let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
        // Only the holder of a running run may finish it: after a lost lease, the row
        // already says failed and stays that way.
        let cancel: Option<i64> = tx
            .query_row(
                "SELECT cancel_requested FROM runs WHERE id = ?1 AND claimed_by = ?2 AND status = 'running'",
                (id, &state.instance),
                |r| r.get(0),
            )
            .optional()?;
        let Some(cancel) = cancel else { return Ok(false) };
        let (status, rows, report, error) = match &result {
            Ok(r) => ("succeeded", Some(r.total_rows() as i64), serde_json::to_string(r).ok(), None),
            Err(e) if cancel != 0 => ("cancelled", None, None, Some(e.clone())),
            Err(e) => ("failed", None, None, Some(e.clone())),
        };
        tx.execute(
            "UPDATE runs SET status = ?1, finished_at = ?2, rows = ?3, report = ?4, error = ?5, lease_until = NULL \
             WHERE id = ?6",
            (status, now(), rows, report, error, id),
        )?;
        if let Ok(r) = &result {
            record_lineage(&tx, id, r)?;
        }
        tx.commit()?;
        Ok(true)
    });
    match (outcome, &result) {
        (Ok(true), Err(e)) => state.db.log(id, "error", e),
        (Ok(true), Ok(_)) => {}
        (Ok(false), _) => state.db.log(
            id,
            "error",
            &format!(
                "the run finished ({}) after its lease was lost; its status was left unchanged",
                if result.is_ok() { "outputs committed" } else { "failed" }
            ),
        ),
        (Err(e), _) => eprintln!("run {id}: could not record the result: {}", e.message),
    }
}

/// Datasets read and written by a succeeded run.
fn record_lineage(tx: &rusqlite::Transaction, id: i64, r: &kiln_engine::RunReport) -> rusqlite::Result<()> {
    let mut stmt = tx.prepare(
        "INSERT INTO lineage (run_id, pipeline, direction, step, dataset, kind, connection, name, rows) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
    )?;
    let mut put = |dir: &str, step: &str, d: &kiln_engine::Dataset, rows: Option<i64>| {
        stmt.execute((id, &r.pipeline, dir, step, d.to_string(), &d.kind, &d.connection, &d.name, rows)).map(|_| ())
    };
    for s in &r.sources {
        put("in", &s.step, &s.dataset, None)?;
    }
    for s in &r.sinks {
        if let Some(d) = &s.dataset {
            put("out", &s.step, d, Some(s.rows as i64))?;
        }
    }
    Ok(())
}

pub fn next_occurrence(
    expr: &str,
    after: chrono::DateTime<chrono::Utc>,
) -> Result<chrono::DateTime<chrono::Utc>, String> {
    let cron = croner::Cron::new(expr).with_seconds_optional().parse().map_err(|e| format!("cron `{expr}`: {e}"))?;
    cron.find_next_occurrence(&after, false).map_err(|e| format!("cron `{expr}`: {e}"))
}

async fn scheduler(state: AppState) {
    loop {
        if let Err(e) = fire_due(&state) {
            eprintln!("scheduler: {}", e.message);
        }
        tokio::time::sleep(state.config.tick).await;
    }
}

fn fire_due(state: &AppState) -> ApiResult<usize> {
    let now_t = chrono::Utc::now();
    let due: Vec<(i64, String, String, String, String)> = state.db.with(|c| {
        let mut stmt = c.prepare(
            "SELECT id, pipeline, cron, params, next_at FROM schedules WHERE enabled = 1 AND next_at <= ?1 ORDER BY id",
        )?;
        let rows = stmt.query_map([ts(now_t)], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)))?;
        rows.collect()
    })?;
    let mut fired = 0;
    for (id, pipeline, cron, params, due_at) in due {
        // A missed window fires once, then the schedule moves to its next time after now.
        let next = next_occurrence(&cron, now_t).map(ts).unwrap_or_else(|_| "9999".into());
        let run = state.db.with(|c| {
            let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
            // Compare-and-set: another scheduler may have fired this occurrence already.
            let won =
                tx.execute("UPDATE schedules SET next_at = ?1 WHERE id = ?2 AND next_at = ?3", (&next, id, &due_at))?;
            if won == 0 {
                return Ok(None);
            }
            let run = insert_run(&tx, &pipeline, &params, "schedule", "scheduler")?;
            if let Some(r) = run {
                tx.execute("UPDATE schedules SET last_run_id = ?1 WHERE id = ?2", (r, id))?;
            }
            tx.commit()?;
            Ok(run)
        })?;
        if run.is_some() {
            fired += 1;
            state.wake.notify_one();
        }
    }
    Ok(fired)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ServerConfig;

    fn open(dir: &std::path::Path) -> AppState {
        unsafe { std::env::set_var("DATAKILN_ADMIN_PASSWORD", "runner-tests-password") };
        let mut cfg = ServerConfig::new(dir.to_path_buf());
        cfg.lease = std::time::Duration::from_secs(30);
        AppState::open(cfg).unwrap()
    }

    fn add_pipelines(st: &AppState, n: usize) {
        st.db
            .with(|c| {
                for i in 0..n {
                    let name = format!("p{i}");
                    c.execute(
                        "INSERT INTO pipelines (name, version, spec, updated_at, updated_by) VALUES (?1, 1, '', '', '')",
                        [&name],
                    )?;
                    c.execute(
                        "INSERT INTO pipeline_versions (name, version, spec, created_at, created_by) VALUES (?1, 1, 'x', '', '')",
                        [&name],
                    )?;
                }
                Ok(())
            })
            .unwrap();
    }

    fn status(st: &AppState, id: i64) -> String {
        st.db.with(|c| c.query_row("SELECT status FROM runs WHERE id = ?1", [id], |r| r.get(0))).unwrap()
    }

    #[test]
    fn two_processes_never_claim_the_same_run() {
        let tmp = tempfile::tempdir().unwrap();
        let a = open(tmp.path());
        let b = open(tmp.path());
        add_pipelines(&a, 200);
        for i in 0..200 {
            enqueue(&a, &format!("p{i}"), &Default::default(), "manual", "t").unwrap();
        }
        let start = Arc::new(std::sync::Barrier::new(2));
        let grab = |st: AppState| {
            let start = start.clone();
            std::thread::spawn(move || {
                start.wait();
                let mut got = Vec::new();
                loop {
                    // A busy database is retried, as the executor does.
                    let r = match claim(&st) {
                        Ok(Some(r)) => r,
                        Ok(None) => break,
                        Err(_) => continue,
                    };
                    got.push(r.id);
                    // Executors do work between claims; without it one process can take
                    // every lock while the other waits in SQLite's busy handler.
                    std::thread::sleep(std::time::Duration::from_millis(2));
                }
                got
            })
        };
        let (ta, tb) = (grab(a.clone()), grab(b.clone()));
        let (ga, gb) = (ta.join().unwrap(), tb.join().unwrap());
        let mut all: Vec<i64> = ga.iter().chain(&gb).copied().collect();
        all.sort();
        all.dedup();
        assert_eq!(all.len(), 200, "every run claimed exactly once");
        assert_eq!(ga.len() + gb.len(), 200, "no run claimed twice");
        assert!(!ga.is_empty() && !gb.is_empty(), "both processes claimed runs: {} and {}", ga.len(), gb.len());
    }

    #[test]
    fn expired_leases_are_reaped_and_live_ones_kept() {
        let tmp = tempfile::tempdir().unwrap();
        let st = open(tmp.path());
        add_pipelines(&st, 2);
        let dead = enqueue(&st, "p0", &Default::default(), "manual", "t").unwrap();
        let live = enqueue(&st, "p1", &Default::default(), "manual", "t").unwrap();
        let past = ts(chrono::Utc::now() - chrono::Duration::seconds(5));
        let future = ts(chrono::Utc::now() + chrono::Duration::seconds(60));
        st.db
            .with(|c| {
                c.execute(
                    "UPDATE runs SET status = 'running', claimed_by = 'gone', lease_until = ?1 WHERE id = ?2",
                    (&past, dead),
                )?;
                c.execute(
                    "UPDATE runs SET status = 'running', claimed_by = 'other', lease_until = ?1 WHERE id = ?2",
                    (&future, live),
                )
            })
            .unwrap();
        // A second process starting must not fail the first one's live run.
        let _other = open(tmp.path());
        assert_eq!(status(&st, dead), "failed");
        assert_eq!(status(&st, live), "running");
    }

    #[test]
    fn a_late_finish_after_a_lost_lease_changes_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let st = open(tmp.path());
        add_pipelines(&st, 1);
        let id = enqueue(&st, "p0", &Default::default(), "manual", "t").unwrap();
        let run = claim(&st).unwrap().unwrap();
        assert_eq!(run.id, id);
        assert!(matches!(renew(&st, id).unwrap(), Renewal::Held));
        // Another process reaped it meanwhile.
        st.db.with(|c| c.execute("UPDATE runs SET status = 'failed', error = 'reaped' WHERE id = ?1", [id])).unwrap();
        assert!(matches!(renew(&st, id).unwrap(), Renewal::Lost));
        let report = kiln_engine::RunReport {
            pipeline: "p0".into(),
            run_id: "r".into(),
            millis: 1,
            sources: vec![],
            sinks: vec![],
            dropped: vec![],
        };
        finish(&st, id, Ok(report));
        assert_eq!(status(&st, id), "failed");
        let err: String =
            st.db.with(|c| c.query_row("SELECT error FROM runs WHERE id = ?1", [id], |r| r.get(0))).unwrap();
        assert_eq!(err, "reaped");
    }

    #[test]
    fn two_schedulers_fire_an_occurrence_once() {
        let tmp = tempfile::tempdir().unwrap();
        let a = open(tmp.path());
        let b = open(tmp.path());
        add_pipelines(&a, 1);
        let past = ts(chrono::Utc::now() - chrono::Duration::seconds(1));
        a.db.with(|c| {
            c.execute(
                "INSERT INTO schedules (pipeline, cron, params, enabled, next_at, created_at, created_by) \
                 VALUES ('p0', '0 0 * * *', '{}', 1, ?1, '', '')",
                [&past],
            )
        })
        .unwrap();
        let (ta, tb) =
            (std::thread::spawn(move || fire_due(&a).unwrap()), std::thread::spawn(move || fire_due(&b).unwrap()));
        assert_eq!(ta.join().unwrap() + tb.join().unwrap(), 1);
        let st = open(tmp.path());
        let runs: i64 = st.db.with(|c| c.query_row("SELECT count(*) FROM runs", [], |r| r.get(0))).unwrap();
        assert_eq!(runs, 1);
    }
}
