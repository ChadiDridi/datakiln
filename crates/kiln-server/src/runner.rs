//! Run queue, executor and scheduler.
//!
//! Runs are rows in `runs`. The executor claims queued runs (at most one running run per
//! pipeline, so incremental windows are never read twice) up to `max_concurrent_runs`, and
//! records status, rows, report and logs. The scheduler turns due cron schedules into
//! queued runs.

use crate::AppState;
use crate::db::{now, ts};
use crate::error::{ApiError, ApiResult};
use kiln_spec::PipelineSpec;
use rusqlite::OptionalExtension;
use std::sync::Arc;

/// Runs left `running` by a previous process cannot finish: mark them failed.
pub fn recover(state: &AppState) -> ApiResult<()> {
    let n = state.db.with(|c| {
        c.execute(
            "UPDATE runs SET status = 'failed', finished_at = ?1, error = 'the server stopped during the run' \
             WHERE status = 'running'",
            [now()],
        )
    })?;
    if n > 0 {
        eprintln!("marked {n} interrupted run(s) as failed");
    }
    Ok(())
}

pub fn start(state: AppState) {
    tokio::spawn(executor(state.clone()));
    tokio::spawn(scheduler(state));
}

/// Inserts a queued run of the pipeline's current version.
pub fn enqueue(
    state: &AppState,
    pipeline: &str,
    params: &serde_json::Map<String, serde_json::Value>,
    trigger: &str,
    by: &str,
) -> ApiResult<i64> {
    let id = state.db.with(|c| {
        let version: Option<i64> =
            c.query_row("SELECT version FROM pipelines WHERE name = ?1", [pipeline], |r| r.get(0)).optional()?;
        let Some(version) = version else { return Ok(None) };
        c.execute(
            "INSERT INTO runs (pipeline, version, status, trigger, params, created_at, created_by) \
             VALUES (?1, ?2, 'queued', ?3, ?4, ?5, ?6)",
            (pipeline, version, trigger, serde_json::Value::Object(params.clone()).to_string(), now(), by),
        )?;
        Ok(Some(c.last_insert_rowid()))
    })?;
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
                    // A panic in a run must not leave it `running` forever.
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

fn claim(state: &AppState) -> ApiResult<Option<Claimed>> {
    let lease = ts(chrono::Utc::now() + chrono::Duration::hours(24));
    state.db.with(|c| {
        let tx = c.transaction()?;
        let next: Option<(i64, String, i64, String)> = tx
            .query_row(
                "SELECT r.id, r.pipeline, r.version, r.params FROM runs r WHERE r.status = 'queued' \
                 AND NOT EXISTS (SELECT 1 FROM runs x WHERE x.pipeline = r.pipeline AND x.status = 'running') \
                 ORDER BY r.id LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        let Some((id, pipeline, version, params)) = next else { return Ok(None) };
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

async fn execute(state: AppState, run: Claimed) {
    let id = run.id;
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
        compiled.run().await.map_err(|e| e.to_string())
    }
    .await;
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
    let (status, rows, report, error) = match &result {
        Ok(r) => ("succeeded", Some(r.total_rows() as i64), serde_json::to_string(r).ok(), None),
        Err(e) => ("failed", None, None, Some(e.clone())),
    };
    if let Some(e) = &error {
        state.db.log(id, "error", e);
    }
    let _ = state.db.with(|c| {
        let tx = c.transaction()?;
        tx.execute(
            "UPDATE runs SET status = ?1, finished_at = ?2, rows = ?3, report = ?4, error = ?5, lease_until = NULL \
             WHERE id = ?6",
            (status, now(), rows, report, error, id),
        )?;
        if let Ok(r) = &result {
            record_lineage(&tx, id, r)?;
        }
        tx.commit()
    });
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

fn fire_due(state: &AppState) -> ApiResult<()> {
    let now_t = chrono::Utc::now();
    let due: Vec<(i64, String, String, String)> = state.db.with(|c| {
        let mut stmt = c.prepare(
            "SELECT id, pipeline, cron, params FROM schedules WHERE enabled = 1 AND next_at <= ?1 ORDER BY id",
        )?;
        let rows = stmt.query_map([ts(now_t)], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
        rows.collect()
    })?;
    for (id, pipeline, cron, params) in due {
        let params: serde_json::Map<String, serde_json::Value> = serde_json::from_str(&params).unwrap_or_default();
        // A missed window fires once, then the schedule moves to its next time after now.
        let run = enqueue(state, &pipeline, &params, "schedule", "scheduler").ok();
        let next = next_occurrence(&cron, now_t).map(ts).unwrap_or_else(|_| "9999".into());
        state.db.with(|c| {
            c.execute(
                "UPDATE schedules SET next_at = ?1, last_run_id = coalesce(?2, last_run_id) WHERE id = ?3",
                (next, run, id),
            )
        })?;
    }
    Ok(())
}
