//! REST API under `/api`. Every route but `/api/health` and `/api/login` needs a bearer
//! token; each handler checks the role it needs.

use crate::AppState;
use crate::auth::{self, Role, User};
use crate::db::now;
use crate::error::{ApiError, ApiResult};
use crate::runner;
use axum::Router;
use axum::extract::{Path, Query, State};
use axum::routing::{get, post, put};
use axum::{Json, http::StatusCode};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::context::SQLOptions;
use kiln_engine::EngineError;
use kiln_spec::{Diagnostic, PipelineSpec, PortRef, SpecError};
use rusqlite::OptionalExtension;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::time::Duration;

type J = ApiResult<Json<Value>>;

const QUERY_TIMEOUT: Duration = Duration::from_secs(120);

pub fn routes(_state: AppState) -> Router<AppState> {
    Router::new()
        .route("/api/health", get(health))
        .route("/api/login", post(login))
        .route("/api/logout", post(logout))
        .route("/api/me", get(me))
        .route("/api/users", get(list_users).post(create_user))
        .route("/api/users/{name}", axum::routing::delete(delete_user))
        .route("/api/tokens", get(list_tokens).post(create_token))
        .route("/api/tokens/{id}", axum::routing::delete(delete_token))
        .route("/api/steps", get(steps))
        .route("/api/pipelines", get(list_pipelines))
        .route("/api/pipelines/{name}", get(get_pipeline).put(put_pipeline).delete(delete_pipeline))
        .route("/api/pipelines/{name}/versions", get(pipeline_versions))
        .route("/api/pipelines/{name}/runs", post(start_run))
        .route("/api/pipelines/{name}/quality", get(pipeline_quality))
        .route("/api/lineage", get(lineage))
        .route("/api/validate", post(validate))
        .route("/api/preview", post(preview))
        .route("/api/runs", get(list_runs))
        .route("/api/runs/{id}", get(get_run))
        .route("/api/runs/{id}/logs", get(run_logs))
        .route("/api/runs/{id}/cancel", post(cancel_run))
        .route("/api/schedules", get(list_schedules).post(create_schedule))
        .route("/api/schedules/{id}", axum::routing::delete(delete_schedule).patch(update_schedule))
        .route("/api/connections", get(list_connections))
        .route("/api/connections/{name}", put(put_connection).delete(delete_connection))
        .route("/api/secrets", get(list_secrets))
        .route("/api/secrets/{name}", put(put_secret).delete(delete_secret))
        .route("/api/catalog", get(catalog))
        .route("/api/catalog/{table}/history", get(table_history))
        .route("/api/sql", post(sql))
        .route("/api/audit", get(audit))
}

/// Every route with a sample path, for tests that check authentication on all of them.
pub const PROTECTED: &[(&str, &str)] = &[
    ("POST", "/api/logout"),
    ("GET", "/api/me"),
    ("GET", "/api/users"),
    ("POST", "/api/users"),
    ("DELETE", "/api/users/x"),
    ("GET", "/api/tokens"),
    ("POST", "/api/tokens"),
    ("DELETE", "/api/tokens/1"),
    ("GET", "/api/steps"),
    ("GET", "/api/pipelines"),
    ("GET", "/api/pipelines/x"),
    ("PUT", "/api/pipelines/x"),
    ("DELETE", "/api/pipelines/x"),
    ("GET", "/api/pipelines/x/versions"),
    ("POST", "/api/pipelines/x/runs"),
    ("GET", "/api/pipelines/x/quality"),
    ("GET", "/api/lineage"),
    ("POST", "/api/validate"),
    ("POST", "/api/preview"),
    ("GET", "/api/runs"),
    ("GET", "/api/runs/1"),
    ("GET", "/api/runs/1/logs"),
    ("POST", "/api/runs/1/cancel"),
    ("GET", "/api/schedules"),
    ("POST", "/api/schedules"),
    ("DELETE", "/api/schedules/1"),
    ("PATCH", "/api/schedules/1"),
    ("GET", "/api/connections"),
    ("PUT", "/api/connections/x"),
    ("DELETE", "/api/connections/x"),
    ("GET", "/api/secrets"),
    ("PUT", "/api/secrets/x"),
    ("DELETE", "/api/secrets/x"),
    ("GET", "/api/catalog"),
    ("GET", "/api/catalog/a.b/history"),
    ("POST", "/api/sql"),
    ("GET", "/api/audit"),
];

fn valid_name(kind: &str, name: &str) -> ApiResult<()> {
    if kiln_spec::is_valid_name(name) {
        Ok(())
    } else {
        Err(ApiError::bad_request(format!(
            "invalid {kind} name `{name}`: use lowercase letters, digits, `_` and `-`, starting with a letter"
        )))
    }
}

// ---------------------------------------------------------------- session

async fn health() -> Json<Value> {
    Json(json!({ "status": "ok", "version": env!("CARGO_PKG_VERSION") }))
}

#[derive(Deserialize)]
struct Login {
    name: String,
    password: String,
}

async fn login(State(st): State<AppState>, Json(b): Json<Login>) -> J {
    let found: Option<(i64, String, String)> = st.db.with(|c| {
        c.query_row("SELECT id, password_hash, role FROM users WHERE name = ?1", [&b.name], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .optional()
    })?;
    // Verify against a dummy hash when the user does not exist, so timing does not reveal it.
    const DUMMY: &str =
        "$argon2id$v=19$m=19456,t=2,p=1$c29tZXNhbHRzb21lc2FsdA$J6P2ndLmS9kQHtaFS4MkG9uwrUUKQ0ElQd1C8WvLQYk";
    let ok = auth::verify_password(&b.password, found.as_ref().map_or(DUMMY, |f| f.1.as_str()));
    let (id, _, role) = match (ok, found) {
        (true, Some(f)) => f,
        _ => {
            st.db.audit(&b.name, "login.failed", &b.name, "")?;
            return Err(ApiError::new(StatusCode::UNAUTHORIZED, "wrong user name or password"));
        }
    };
    let token = auth::issue_token(&st, id, "studio session", Some(chrono::Duration::hours(12)))?;
    st.db.audit(&b.name, "login", &b.name, "")?;
    Ok(Json(json!({ "token": token, "user": { "id": id, "name": b.name, "role": role } })))
}

async fn logout(State(st): State<AppState>, user: User) -> J {
    st.db.with(|c| c.execute("DELETE FROM tokens WHERE id = ?1", [user.token_id]))?;
    Ok(Json(json!({})))
}

async fn me(user: User) -> Json<Value> {
    Json(json!(user))
}

// ---------------------------------------------------------------- users and tokens

async fn list_users(State(st): State<AppState>, user: User) -> J {
    user.require(Role::Admin)?;
    let users = st.db.with(|c| {
        let mut s = c.prepare("SELECT id, name, role, created_at FROM users ORDER BY name")?;
        let rows = s.query_map([], |r| {
            Ok(json!({ "id": r.get::<_, i64>(0)?, "name": r.get::<_, String>(1)?, "role": r.get::<_, String>(2)?,
                       "created_at": r.get::<_, String>(3)? }))
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    })?;
    Ok(Json(json!(users)))
}

#[derive(Deserialize)]
struct NewUser {
    name: String,
    password: String,
    role: String,
}

async fn create_user(State(st): State<AppState>, user: User, Json(b): Json<NewUser>) -> J {
    user.require(Role::Admin)?;
    valid_name("user", &b.name)?;
    let role = Role::parse(&b.role)?;
    let hash = auth::hash_password(&b.password)?;
    st.db.with(|c| {
        c.execute(
            "INSERT INTO users (name, password_hash, role, created_at) VALUES (?1, ?2, ?3, ?4)",
            (&b.name, hash, role.as_str(), now()),
        )
    })?;
    st.db.audit(&user.name, "user.create", &b.name, role.as_str())?;
    Ok(Json(json!({ "name": b.name, "role": role })))
}

async fn delete_user(State(st): State<AppState>, user: User, Path(name): Path<String>) -> J {
    user.require(Role::Admin)?;
    if name == user.name {
        return Err(ApiError::bad_request("you cannot delete yourself"));
    }
    let n = st.db.with(|c| c.execute("DELETE FROM users WHERE name = ?1", [&name]))?;
    if n == 0 {
        return Err(ApiError::not_found(format!("user `{name}`")));
    }
    st.db.audit(&user.name, "user.delete", &name, "")?;
    Ok(Json(json!({})))
}

async fn list_tokens(State(st): State<AppState>, user: User) -> J {
    let tokens = st.db.with(|c| {
        let mut s = c.prepare(
            "SELECT id, name, created_at, last_used_at, expires_at FROM tokens WHERE user_id = ?1 ORDER BY id",
        )?;
        let rows = s.query_map([user.id], |r| {
            Ok(json!({ "id": r.get::<_, i64>(0)?, "name": r.get::<_, String>(1)?, "created_at": r.get::<_, String>(2)?,
                       "last_used_at": r.get::<_, Option<String>>(3)?, "expires_at": r.get::<_, Option<String>>(4)? }))
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    })?;
    Ok(Json(json!(tokens)))
}

#[derive(Deserialize)]
struct NewToken {
    name: String,
    #[serde(default)]
    expires_in_days: Option<i64>,
}

async fn create_token(State(st): State<AppState>, user: User, Json(b): Json<NewToken>) -> J {
    let ttl = b.expires_in_days.map(chrono::Duration::days);
    let token = auth::issue_token(&st, user.id, &b.name, ttl)?;
    st.db.audit(&user.name, "token.create", &b.name, "")?;
    Ok(Json(json!({ "token": token, "note": "shown once; store it now" })))
}

async fn delete_token(State(st): State<AppState>, user: User, Path(id): Path<i64>) -> J {
    let owner: Option<i64> =
        st.db.with(|c| c.query_row("SELECT user_id FROM tokens WHERE id = ?1", [id], |r| r.get(0)).optional())?;
    match owner {
        Some(o) if o == user.id || user.role == Role::Admin => {}
        _ => return Err(ApiError::not_found("token")),
    }
    st.db.with(|c| c.execute("DELETE FROM tokens WHERE id = ?1", [id]))?;
    st.db.audit(&user.name, "token.delete", &id.to_string(), "")?;
    Ok(Json(json!({})))
}

// ---------------------------------------------------------------- pipelines

async fn steps(_user: User) -> Json<Value> {
    let v: Vec<Value> = kiln_engine::step_types().iter().map(|(t, d)| json!({ "type": t, "description": d })).collect();
    Json(json!(v))
}

async fn list_pipelines(State(st): State<AppState>, _user: User) -> J {
    let list = st.db.with(|c| {
        let mut s = c.prepare(
            "SELECT p.name, p.version, p.updated_at, p.updated_by, \
               (SELECT status FROM runs r WHERE r.pipeline = p.name ORDER BY id DESC LIMIT 1), \
               (SELECT created_at FROM runs r WHERE r.pipeline = p.name ORDER BY id DESC LIMIT 1) \
             FROM pipelines p ORDER BY p.name",
        )?;
        let rows = s.query_map([], |r| {
            Ok(json!({ "name": r.get::<_, String>(0)?, "version": r.get::<_, i64>(1)?,
                       "updated_at": r.get::<_, String>(2)?, "updated_by": r.get::<_, String>(3)?,
                       "last_run_status": r.get::<_, Option<String>>(4)?, "last_run_at": r.get::<_, Option<String>>(5)? }))
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    })?;
    Ok(Json(json!(list)))
}

fn load_pipeline(st: &AppState, name: &str) -> ApiResult<(i64, String)> {
    st.db
        .with(|c| {
            c.query_row("SELECT version, spec FROM pipelines WHERE name = ?1", [name], |r| Ok((r.get(0)?, r.get(1)?)))
                .optional()
        })?
        .ok_or_else(|| ApiError::not_found(format!("pipeline `{name}`")))
}

async fn get_pipeline(State(st): State<AppState>, _user: User, Path(name): Path<String>) -> J {
    let (version, yaml) = load_pipeline(&st, &name)?;
    let spec = PipelineSpec::from_yaml(&yaml).ok();
    Ok(Json(json!({ "name": name, "version": version, "yaml": yaml, "spec": spec })))
}

#[derive(Deserialize, Default)]
struct SpecBody {
    /// The spec as YAML text (kept as written), or
    #[serde(default)]
    yaml: Option<String>,
    /// the spec as a JSON object (stored as YAML).
    #[serde(default)]
    spec: Option<Value>,
    #[serde(default)]
    params: Map<String, Value>,
    /// For preview: `step` or `step.port`.
    #[serde(default)]
    port: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

fn spec_text(b: &SpecBody) -> ApiResult<String> {
    match (&b.yaml, &b.spec) {
        (Some(y), None) => Ok(y.clone()),
        (None, Some(v)) => {
            let spec: PipelineSpec =
                serde_json::from_value(v.clone()).map_err(|e| ApiError::bad_request(format!("spec: {e}")))?;
            serde_saphyr::to_string(&spec).map_err(ApiError::internal)
        }
        _ => Err(ApiError::bad_request("send exactly one of `yaml` or `spec`")),
    }
}

async fn put_pipeline(State(st): State<AppState>, user: User, Path(name): Path<String>, Json(b): Json<SpecBody>) -> J {
    user.require(Role::Editor)?;
    let text = spec_text(&b)?;
    // Drafts may not compile yet, but they must parse and carry the right name.
    let spec = PipelineSpec::from_yaml(&text).map_err(|e| ApiError::bad_request(e.to_string()))?;
    if spec.metadata.name != name {
        return Err(ApiError::bad_request(format!(
            "metadata.name is `{}` but the URL names `{name}`",
            spec.metadata.name
        )));
    }
    valid_name("pipeline", &name)?;
    let version = st.db.with(|c| {
        let tx = c.transaction()?;
        let v: i64 = tx
            .query_row("SELECT version FROM pipelines WHERE name = ?1", [&name], |r| r.get(0))
            .optional()?
            .unwrap_or(0)
            + 1;
        let t = now();
        tx.execute(
            "INSERT INTO pipelines (name, version, spec, updated_at, updated_by) VALUES (?1, ?2, ?3, ?4, ?5) \
             ON CONFLICT (name) DO UPDATE SET version = excluded.version, spec = excluded.spec, \
             updated_at = excluded.updated_at, updated_by = excluded.updated_by",
            (&name, v, &text, &t, &user.name),
        )?;
        tx.execute(
            "INSERT INTO pipeline_versions (name, version, spec, created_at, created_by) VALUES (?1, ?2, ?3, ?4, ?5)",
            (&name, v, &text, &t, &user.name),
        )?;
        tx.commit()?;
        Ok(v)
    })?;
    st.db.audit(&user.name, "pipeline.save", &name, &format!("version {version}"))?;
    Ok(Json(json!({ "name": name, "version": version })))
}

async fn delete_pipeline(State(st): State<AppState>, user: User, Path(name): Path<String>) -> J {
    user.require(Role::Editor)?;
    let n = st.db.with(|c| {
        c.execute("DELETE FROM schedules WHERE pipeline = ?1", [&name])?;
        c.execute("DELETE FROM pipelines WHERE name = ?1", [&name])
    })?;
    if n == 0 {
        return Err(ApiError::not_found(format!("pipeline `{name}`")));
    }
    st.db.audit(&user.name, "pipeline.delete", &name, "")?;
    Ok(Json(json!({})))
}

async fn pipeline_versions(State(st): State<AppState>, _user: User, Path(name): Path<String>) -> J {
    let v = st.db.with(|c| {
        let mut s = c.prepare(
            "SELECT version, created_at, created_by FROM pipeline_versions WHERE name = ?1 ORDER BY version DESC",
        )?;
        let rows = s.query_map([&name], |r| {
            Ok(json!({ "version": r.get::<_, i64>(0)?, "created_at": r.get::<_, String>(1)?,
                       "created_by": r.get::<_, String>(2)? }))
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    })?;
    Ok(Json(json!(v)))
}

// ---------------------------------------------------------------- validate and preview

fn diag_json(d: &Diagnostic) -> Value {
    json!({ "step": d.step, "message": d.message })
}

fn error_diags(e: &EngineError) -> Vec<Value> {
    match e {
        EngineError::Compile(d) | EngineError::Spec(SpecError::Invalid(d)) => d.iter().map(diag_json).collect(),
        e => vec![json!({ "step": null, "message": e.to_string() })],
    }
}

async fn compile_body(
    st: &AppState,
    b: &SpecBody,
    share: bool,
) -> ApiResult<Result<kiln_engine::Compiled, Vec<Value>>> {
    let text = spec_text(b)?;
    let spec = match PipelineSpec::from_yaml(&text) {
        Ok(s) => s,
        Err(e) => return Ok(Err(error_diags(&EngineError::Spec(e)))),
    };
    let opts = st.compile_options(runner::params_to_strings(&b.params), share)?;
    let ctx = kiln_engine::new_session(&st.engine_options()).map_err(ApiError::internal)?;
    match tokio::time::timeout(QUERY_TIMEOUT, kiln_engine::compile(spec, ctx, &opts)).await {
        Err(_) => Err(ApiError::bad_request("validation timed out")),
        Ok(Ok(c)) => Ok(Ok(c)),
        Ok(Err(e)) => Ok(Err(error_diags(&e))),
    }
}

async fn validate(State(st): State<AppState>, user: User, Json(b): Json<SpecBody>) -> J {
    user.require(Role::Editor)?;
    match compile_body(&st, &b, false).await? {
        Err(diagnostics) => {
            Ok(Json(json!({ "valid": false, "diagnostics": diagnostics, "ports": [], "warnings": [] })))
        }
        Ok(c) => {
            let ports: Vec<Value> =
                c.schemas().into_iter().map(|(p, cols)| json!({ "port": p.to_string(), "columns": cols })).collect();
            let sinks: Vec<Value> = c
                .sink_steps()
                .into_iter()
                .filter_map(|s| {
                    let df = c.sink_input(s)?;
                    let cols: Vec<Value> = df
                        .schema()
                        .fields()
                        .iter()
                        .map(|f| json!({ "name": f.name(), "data_type": f.data_type().to_string(), "nullable": f.is_nullable() }))
                        .collect();
                    Some(json!({ "step": s, "columns": cols }))
                })
                .collect();
            let warnings: Vec<Value> = c.warnings.iter().map(diag_json).collect();
            Ok(Json(json!({ "valid": true, "diagnostics": [], "ports": ports, "sinks": sinks, "warnings": warnings })))
        }
    }
}

pub(crate) fn batches_json(batches: &[RecordBatch]) -> ApiResult<(Vec<Value>, Vec<Value>)> {
    let schema = match batches.first() {
        Some(b) => b.schema(),
        None => return Ok((vec![], vec![])),
    };
    let columns: Vec<Value> =
        schema.fields().iter().map(|f| json!({ "name": f.name(), "data_type": f.data_type().to_string() })).collect();
    let mut w = datafusion::arrow::json::ArrayWriter::new(Vec::new());
    for b in batches {
        let b = exact_text(b).map_err(|e| ApiError::bad_request(format!("cannot show results: {e}")))?;
        w.write(&b).map_err(|e| ApiError::bad_request(format!("cannot show results: {e}")))?;
    }
    w.finish().map_err(|e| ApiError::bad_request(format!("cannot show results: {e}")))?;
    let buf = w.into_inner();
    let rows: Vec<Value> =
        if buf.is_empty() { vec![] } else { serde_json::from_slice(&buf).map_err(ApiError::internal)? };
    Ok((columns, rows))
}

/// Decimals become strings: JSON numbers are doubles in browsers and would lose digits.
/// Binary is shown as text (it must be valid UTF-8).
fn exact_text(b: &RecordBatch) -> Result<RecordBatch, datafusion::arrow::error::ArrowError> {
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    let textual = |t: &DataType| {
        matches!(t, DataType::Decimal128(..) | DataType::Decimal256(..) | DataType::Binary | DataType::LargeBinary)
    };
    if !b.schema().fields().iter().any(|f| textual(f.data_type())) {
        return Ok(b.clone());
    }
    let mut fields = Vec::new();
    let mut cols = Vec::new();
    for (f, c) in b.schema().fields().iter().zip(b.columns()) {
        if textual(f.data_type()) {
            fields.push(Field::new(f.name(), DataType::Utf8, true));
            cols.push(cast(c, &DataType::Utf8)?);
        } else {
            fields.push(f.as_ref().clone());
            cols.push(c.clone());
        }
    }
    RecordBatch::try_new(std::sync::Arc::new(Schema::new(fields)), cols)
}

async fn preview(State(st): State<AppState>, user: User, Json(b): Json<SpecBody>) -> J {
    user.require(Role::Editor)?;
    let port = b.port.clone().ok_or_else(|| ApiError::bad_request("`port` is required"))?;
    let limit = b.limit.unwrap_or(100).min(1000);
    let c = match compile_body(&st, &b, false).await? {
        Ok(c) => c,
        Err(diagnostics) => {
            return Ok(Json(json!({ "error": "pipeline does not compile", "diagnostics": diagnostics })));
        }
    };
    let df = match c.sink_input(&port) {
        Some(df) => df.clone(),
        None => {
            let p = PortRef::parse(&port).map_err(|e| ApiError::bad_request(e.to_string()))?;
            c.port(&p).cloned().ok_or_else(|| ApiError::not_found(format!("port `{port}`")))?
        }
    };
    let df = df.limit(0, Some(limit)).map_err(|e| ApiError::bad_request(e.to_string()))?;
    let batches = tokio::time::timeout(QUERY_TIMEOUT, df.collect())
        .await
        .map_err(|_| ApiError::bad_request("preview timed out"))?
        .map_err(|e| ApiError::bad_request(e.to_string()))?;
    let (columns, rows) = batches_json(&batches)?;
    Ok(Json(json!({ "columns": columns, "rows": rows })))
}

// ---------------------------------------------------------------- runs

#[derive(Deserialize, Default)]
struct RunBody {
    #[serde(default)]
    params: Map<String, Value>,
}

async fn start_run(State(st): State<AppState>, user: User, Path(name): Path<String>, body: Option<Json<RunBody>>) -> J {
    user.require(Role::Editor)?;
    let params = body.map(|b| b.0.params).unwrap_or_default();
    let id = runner::enqueue(&st, &name, &params, "manual", &user.name)?;
    st.db.audit(&user.name, "run.start", &name, &format!("run {id}"))?;
    run_json(&st, id).map(Json)
}

const RUN_COLS: &str = "id, pipeline, version, status, trigger, params, created_at, created_by, started_at, \
                        finished_at, rows, error, report, claimed_by, cancel_requested";

fn run_row(r: &rusqlite::Row) -> rusqlite::Result<Value> {
    let params: String = r.get(5)?;
    let report: Option<String> = r.get(12)?;
    Ok(json!({
        "id": r.get::<_, i64>(0)?, "pipeline": r.get::<_, String>(1)?, "version": r.get::<_, i64>(2)?,
        "status": r.get::<_, String>(3)?, "trigger": r.get::<_, String>(4)?,
        "params": serde_json::from_str::<Value>(&params).unwrap_or(Value::Null),
        "created_at": r.get::<_, String>(6)?, "created_by": r.get::<_, String>(7)?,
        "started_at": r.get::<_, Option<String>>(8)?, "finished_at": r.get::<_, Option<String>>(9)?,
        "rows": r.get::<_, Option<i64>>(10)?, "error": r.get::<_, Option<String>>(11)?,
        "report": report.and_then(|r| serde_json::from_str::<Value>(&r).ok()),
        "claimed_by": r.get::<_, Option<String>>(13)?, "cancel_requested": r.get::<_, i64>(14)? != 0,
    }))
}

fn run_json(st: &AppState, id: i64) -> ApiResult<Value> {
    st.db
        .with(|c| c.query_row(&format!("SELECT {RUN_COLS} FROM runs WHERE id = ?1"), [id], run_row).optional())?
        .ok_or_else(|| ApiError::not_found(format!("run {id}")))
}

#[derive(Deserialize)]
struct RunFilter {
    pipeline: Option<String>,
    status: Option<String>,
    limit: Option<i64>,
}

async fn list_runs(State(st): State<AppState>, _user: User, Query(f): Query<RunFilter>) -> J {
    let runs = st.db.with(|c| {
        let mut s = c.prepare(&format!(
            "SELECT {RUN_COLS} FROM runs WHERE (?1 IS NULL OR pipeline = ?1) AND (?2 IS NULL OR status = ?2) \
             ORDER BY id DESC LIMIT ?3"
        ))?;
        let rows = s.query_map((&f.pipeline, &f.status, f.limit.unwrap_or(100).clamp(1, 1000)), run_row)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    })?;
    Ok(Json(json!(runs)))
}

async fn get_run(State(st): State<AppState>, _user: User, Path(id): Path<i64>) -> J {
    run_json(&st, id).map(Json)
}

async fn run_logs(State(st): State<AppState>, _user: User, Path(id): Path<i64>) -> J {
    let logs = st.db.with(|c| {
        let mut s = c.prepare("SELECT ts, level, message FROM run_logs WHERE run_id = ?1 ORDER BY id")?;
        let rows = s.query_map([id], |r| {
            Ok(json!({ "ts": r.get::<_, String>(0)?, "level": r.get::<_, String>(1)?, "message": r.get::<_, String>(2)? }))
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    })?;
    Ok(Json(json!(logs)))
}

/// Queued runs are cancelled at once. Running runs are asked to stop: the run's process
/// sees the request at its next lease renewal and stops it if it has not started
/// committing (then it ends `cancelled`, with nothing committed); otherwise it finishes.
async fn cancel_run(State(st): State<AppState>, user: User, Path(id): Path<i64>) -> J {
    user.require(Role::Editor)?;
    let n = st.db.with(|c| {
        let queued = c.execute(
            "UPDATE runs SET status = 'cancelled', finished_at = ?1 WHERE id = ?2 AND status = 'queued'",
            (now(), id),
        )?;
        let running = c.execute("UPDATE runs SET cancel_requested = 1 WHERE id = ?1 AND status = 'running'", [id])?;
        Ok(queued + running)
    })?;
    if n == 0 {
        return Err(ApiError::conflict("only queued or running runs can be cancelled"));
    }
    st.db.audit(&user.name, "run.cancel", &id.to_string(), "")?;
    run_json(&st, id).map(Json)
}

// ---------------------------------------------------------------- quality and lineage

/// Row counts of recent finished runs: written, rejected (sinks fed by a `reject` port) and
/// dropped (`on_error: drop`), with the error of failed runs (including failed `expect`s).
async fn pipeline_quality(
    State(st): State<AppState>,
    _user: User,
    Path(name): Path<String>,
    Query(l): Query<Limit>,
) -> J {
    load_pipeline(&st, &name)?;
    type Row = (i64, String, Option<String>, Option<String>, Option<String>);
    let rows: Vec<Row> = st.db.with(|c| {
        let mut s = c.prepare(
            "SELECT id, status, finished_at, error, report FROM runs \
             WHERE pipeline = ?1 AND status IN ('succeeded', 'failed') ORDER BY id DESC LIMIT ?2",
        )?;
        let rows = s.query_map((&name, l.limit.unwrap_or(50).clamp(1, 1000)), |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })?;
        rows.collect()
    })?;
    let runs: Vec<Value> = rows
        .into_iter()
        .map(|(id, status, finished_at, error, report)| {
            let report = report.and_then(|r| serde_json::from_str::<kiln_engine::RunReport>(&r).ok());
            let counts = report.as_ref().map(|r| {
                json!({
                    "accepted": r.accepted_rows(), "rejected": r.rejected_rows(), "dropped": r.dropped_rows(),
                    "sinks": r.sinks.iter().map(|s| json!({"step": s.step, "rows": s.rows, "rejects": s.rejects})).collect::<Vec<_>>(),
                    "dropped_by": r.dropped.iter().map(|d| json!({"step": d.step, "rows": d.rows})).collect::<Vec<_>>(),
                })
            });
            json!({
                "run_id": id, "status": status, "finished_at": finished_at,
                "check_failed": error.as_deref().is_some_and(|e| e.starts_with("quality check failed")),
                "error": error, "counts": counts,
            })
        })
        .collect();
    Ok(Json(json!(runs)))
}

#[derive(Deserialize)]
struct LineageFilter {
    dataset: Option<String>,
}

/// Datasets and the pipelines that read or write them, from each pipeline's latest
/// succeeded run. With `dataset`, only pipelines touching that dataset.
async fn lineage(State(st): State<AppState>, _user: User, Query(f): Query<LineageFilter>) -> J {
    type Row = (String, String, String, String, String, Option<String>, String, Option<i64>, i64, Option<String>);
    let rows: Vec<Row> = st.db.with(|c| {
        let mut s = c.prepare(
            "WITH latest AS (SELECT l.pipeline, max(l.run_id) AS run_id FROM lineage l \
                             JOIN pipelines p ON p.name = l.pipeline GROUP BY l.pipeline) \
             SELECT l.pipeline, l.direction, l.step, l.dataset, l.kind, l.connection, l.name, l.rows, l.run_id, \
                    r.finished_at \
             FROM lineage l JOIN latest ON latest.run_id = l.run_id JOIN runs r ON r.id = l.run_id \
             WHERE ?1 IS NULL OR l.pipeline IN \
                   (SELECT x.pipeline FROM lineage x JOIN latest y ON y.run_id = x.run_id WHERE x.dataset = ?1) \
             ORDER BY l.pipeline, l.direction, l.step",
        )?;
        let rows = s.query_map([&f.dataset], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
                r.get(7)?,
                r.get(8)?,
                r.get(9)?,
            ))
        })?;
        rows.collect()
    })?;
    let mut datasets: indexmap::IndexMap<String, Value> = indexmap::IndexMap::new();
    let mut pipelines: indexmap::IndexSet<String> = indexmap::IndexSet::new();
    let edges: Vec<Value> = rows
        .into_iter()
        .map(|(pipeline, direction, step, dataset, kind, connection, name, rows, run_id, at)| {
            datasets
                .entry(dataset.clone())
                .or_insert_with(|| json!({ "id": dataset, "kind": kind, "connection": connection, "name": name }));
            pipelines.insert(pipeline.clone());
            json!({ "pipeline": pipeline, "direction": direction, "step": step, "dataset": dataset,
                    "rows": rows, "run_id": run_id, "finished_at": at })
        })
        .collect();
    Ok(Json(json!({ "pipelines": pipelines, "datasets": datasets.into_values().collect::<Vec<_>>(), "edges": edges })))
}

// ---------------------------------------------------------------- schedules

fn schedule_row(r: &rusqlite::Row) -> rusqlite::Result<Value> {
    let params: String = r.get(3)?;
    Ok(json!({
        "id": r.get::<_, i64>(0)?, "pipeline": r.get::<_, String>(1)?, "cron": r.get::<_, String>(2)?,
        "params": serde_json::from_str::<Value>(&params).unwrap_or(Value::Null),
        "enabled": r.get::<_, bool>(4)?, "next_at": r.get::<_, String>(5)?,
        "last_run_id": r.get::<_, Option<i64>>(6)?, "created_by": r.get::<_, String>(7)?,
    }))
}

const SCHEDULE_COLS: &str = "id, pipeline, cron, params, enabled, next_at, last_run_id, created_by";

async fn list_schedules(State(st): State<AppState>, _user: User) -> J {
    let v = st.db.with(|c| {
        let mut s = c.prepare(&format!("SELECT {SCHEDULE_COLS} FROM schedules ORDER BY pipeline, id"))?;
        let rows = s.query_map([], schedule_row)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    })?;
    Ok(Json(json!(v)))
}

#[derive(Deserialize)]
struct NewSchedule {
    pipeline: String,
    /// Five fields (minute precision) or six (with seconds), in UTC.
    cron: String,
    #[serde(default)]
    params: Map<String, Value>,
}

async fn create_schedule(State(st): State<AppState>, user: User, Json(b): Json<NewSchedule>) -> J {
    user.require(Role::Editor)?;
    load_pipeline(&st, &b.pipeline)?;
    let next = runner::next_occurrence(&b.cron, chrono::Utc::now()).map_err(ApiError::bad_request)?;
    let id = st.db.with(|c| {
        c.execute(
            "INSERT INTO schedules (pipeline, cron, params, enabled, next_at, created_at, created_by) \
             VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6)",
            (&b.pipeline, &b.cron, Value::Object(b.params.clone()).to_string(), crate::db::ts(next), now(), &user.name),
        )?;
        Ok(c.last_insert_rowid())
    })?;
    st.db.audit(&user.name, "schedule.create", &b.pipeline, &b.cron)?;
    let v = st
        .db
        .with(|c| c.query_row(&format!("SELECT {SCHEDULE_COLS} FROM schedules WHERE id = ?1"), [id], schedule_row))?;
    Ok(Json(v))
}

#[derive(Deserialize)]
struct ScheduleUpdate {
    enabled: bool,
}

async fn update_schedule(
    State(st): State<AppState>,
    user: User,
    Path(id): Path<i64>,
    Json(b): Json<ScheduleUpdate>,
) -> J {
    user.require(Role::Editor)?;
    let n = st.db.with(|c| c.execute("UPDATE schedules SET enabled = ?1 WHERE id = ?2", (b.enabled, id)))?;
    if n == 0 {
        return Err(ApiError::not_found(format!("schedule {id}")));
    }
    st.db.audit(&user.name, if b.enabled { "schedule.enable" } else { "schedule.disable" }, &id.to_string(), "")?;
    let v = st
        .db
        .with(|c| c.query_row(&format!("SELECT {SCHEDULE_COLS} FROM schedules WHERE id = ?1"), [id], schedule_row))?;
    Ok(Json(v))
}

async fn delete_schedule(State(st): State<AppState>, user: User, Path(id): Path<i64>) -> J {
    user.require(Role::Editor)?;
    let n = st.db.with(|c| c.execute("DELETE FROM schedules WHERE id = ?1", [id]))?;
    if n == 0 {
        return Err(ApiError::not_found(format!("schedule {id}")));
    }
    st.db.audit(&user.name, "schedule.delete", &id.to_string(), "")?;
    Ok(Json(json!({})))
}

// ---------------------------------------------------------------- connections and secrets

async fn list_connections(State(st): State<AppState>, user: User) -> J {
    user.require(Role::Editor)?;
    let v = st.db.with(|c| {
        let mut s = c.prepare("SELECT name, kind, url, updated_at, updated_by FROM connections ORDER BY name")?;
        let rows = s.query_map([], |r| {
            Ok(json!({ "name": r.get::<_, String>(0)?, "type": r.get::<_, String>(1)?, "url": r.get::<_, String>(2)?,
                       "updated_at": r.get::<_, String>(3)?, "updated_by": r.get::<_, String>(4)? }))
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    })?;
    Ok(Json(json!(v)))
}

#[derive(Deserialize)]
struct NewConnection {
    #[serde(rename = "type")]
    kind: String,
    url: String,
}

/// Connection URLs are shown to editors, so they must not hold credentials in clear:
/// passwords are written as `${secret.NAME}`.
fn check_connection_url(url: &str) -> ApiResult<()> {
    if url.contains("${env.") {
        return Err(ApiError::bad_request("`${env.}` is not allowed in server connections; use `${secret.NAME}`"));
    }
    // Every `${secret.NAME}` must name a secret that can exist.
    let mut rest = url;
    while let Some(i) = rest.find("${secret.") {
        let after = &rest[i + "${secret.".len()..];
        let name = after.split('}').next().unwrap_or_default();
        valid_name("secret", name)?;
        rest = after;
    }
    let placeholder = |s: &str| s.is_empty() || (s.starts_with("${secret.") && s.ends_with('}'));
    let parsed = url::Url::parse(url).map_err(|e| ApiError::bad_request(format!("invalid URL: {e}")))?;
    let password = parsed.password().map(|p| p.replace("%7B", "{").replace("%7D", "}").replace("%24", "$"));
    let in_query = parsed
        .query_pairs()
        .filter(|(k, _)| k.eq_ignore_ascii_case("password") || k.eq_ignore_ascii_case("secret_access_key"))
        .map(|(_, v)| v.to_string())
        .collect::<Vec<_>>();
    if password.iter().chain(&in_query).any(|p| !placeholder(p)) {
        return Err(ApiError::bad_request(
            "write passwords as `${secret.NAME}` and store the value with PUT /api/secrets/NAME",
        ));
    }
    Ok(())
}

async fn put_connection(
    State(st): State<AppState>,
    user: User,
    Path(name): Path<String>,
    Json(b): Json<NewConnection>,
) -> J {
    user.require(Role::Admin)?;
    valid_name("connection", &name)?;
    match b.kind.as_str() {
        "postgres" => check_connection_url(&b.url)?,
        "kafka" if b.url.starts_with("kafka://") && !b.url.contains('@') => {}
        "kafka" => return Err(ApiError::bad_request("kafka URLs look like kafka://host:port[,host:port]")),
        k => return Err(ApiError::bad_request(format!("unknown connection type `{k}`; supported: postgres, kafka"))),
    }
    st.db.with(|c| {
        c.execute(
            "INSERT INTO connections (name, kind, url, updated_at, updated_by) VALUES (?1, ?2, ?3, ?4, ?5) \
             ON CONFLICT (name) DO UPDATE SET kind = excluded.kind, url = excluded.url, \
             updated_at = excluded.updated_at, updated_by = excluded.updated_by",
            (&name, &b.kind, &b.url, now(), &user.name),
        )
    })?;
    st.db.audit(&user.name, "connection.save", &name, &b.kind)?;
    Ok(Json(json!({ "name": name, "type": b.kind, "url": b.url })))
}

async fn delete_connection(State(st): State<AppState>, user: User, Path(name): Path<String>) -> J {
    user.require(Role::Admin)?;
    let n = st.db.with(|c| c.execute("DELETE FROM connections WHERE name = ?1", [&name]))?;
    if n == 0 {
        return Err(ApiError::not_found(format!("connection `{name}`")));
    }
    st.db.audit(&user.name, "connection.delete", &name, "")?;
    Ok(Json(json!({})))
}

async fn list_secrets(State(st): State<AppState>, user: User) -> J {
    user.require(Role::Admin)?;
    // Names only: values are write-only through the API.
    let v = st.db.with(|c| {
        let mut s = c.prepare("SELECT name, updated_at, updated_by FROM secrets ORDER BY name")?;
        let rows = s.query_map([], |r| {
            Ok(json!({ "name": r.get::<_, String>(0)?, "updated_at": r.get::<_, String>(1)?,
                       "updated_by": r.get::<_, String>(2)? }))
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    })?;
    Ok(Json(json!(v)))
}

#[derive(Deserialize)]
struct SecretValue {
    value: String,
}

async fn put_secret(State(st): State<AppState>, user: User, Path(name): Path<String>, Json(b): Json<SecretValue>) -> J {
    user.require(Role::Admin)?;
    valid_name("secret", &name)?;
    let (nonce, ct) = st.vault.encrypt(&name, &b.value)?;
    st.db.with(|c| {
        c.execute(
            "INSERT INTO secrets (name, nonce, ciphertext, updated_at, updated_by) VALUES (?1, ?2, ?3, ?4, ?5) \
             ON CONFLICT (name) DO UPDATE SET nonce = excluded.nonce, ciphertext = excluded.ciphertext, \
             updated_at = excluded.updated_at, updated_by = excluded.updated_by",
            (&name, nonce, ct, now(), &user.name),
        )
    })?;
    st.db.audit(&user.name, "secret.save", &name, "")?;
    Ok(Json(json!({ "name": name })))
}

async fn delete_secret(State(st): State<AppState>, user: User, Path(name): Path<String>) -> J {
    user.require(Role::Admin)?;
    let n = st.db.with(|c| c.execute("DELETE FROM secrets WHERE name = ?1", [&name]))?;
    if n == 0 {
        return Err(ApiError::not_found(format!("secret `{name}`")));
    }
    st.db.audit(&user.name, "secret.delete", &name, "")?;
    Ok(Json(json!({})))
}

// ---------------------------------------------------------------- catalog and SQL

async fn catalog(State(st): State<AppState>, _user: User) -> J {
    let mut out = Vec::new();
    for name in st.warehouse.list_tables().await.map_err(ApiError::internal)? {
        let t = st.warehouse.open(&name, None, None).await.map_err(ApiError::internal)?;
        let cols: Vec<Value> = match t.snapshot() {
            Ok(snap) => snap
                .schema()
                .fields()
                .map(|f| json!({ "name": f.name(), "data_type": format!("{}", f.data_type()), "nullable": f.is_nullable() }))
                .collect(),
            Err(_) => vec![],
        };
        out.push(json!({ "name": name, "version": t.version(), "columns": cols }));
    }
    Ok(Json(json!({ "warehouse": st.warehouse.root().to_string(), "tables": out })))
}

async fn table_history(State(st): State<AppState>, _user: User, Path(table): Path<String>) -> J {
    let h = st.warehouse.history(&table, 50).await.map_err(|e| ApiError::bad_request(e.to_string()))?;
    Ok(Json(json!(h)))
}

#[derive(Deserialize)]
struct SqlBody {
    query: String,
    #[serde(default)]
    limit: Option<usize>,
}

async fn sql(State(st): State<AppState>, user: User, Json(b): Json<SqlBody>) -> J {
    user.require(Role::Editor)?;
    let ctx = kiln_engine::new_session(&st.engine_options()).map_err(ApiError::internal)?;
    st.warehouse.register_all(&ctx).await.map_err(ApiError::internal)?;
    // Read-only: no DDL (CREATE EXTERNAL TABLE could read any file), no DML, no COPY or SET.
    let options = SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false);
    let df = ctx.sql_with_options(&b.query, options).await.map_err(|e| ApiError::bad_request(e.to_string()))?;
    let limit = b.limit.unwrap_or(1000).min(10_000);
    let df = df.limit(0, Some(limit)).map_err(|e| ApiError::bad_request(e.to_string()))?;
    let started = std::time::Instant::now();
    let batches = tokio::time::timeout(QUERY_TIMEOUT, df.collect())
        .await
        .map_err(|_| ApiError::bad_request("query timed out"))?
        .map_err(|e| ApiError::bad_request(e.to_string()))?;
    let millis = started.elapsed().as_millis() as u64;
    let (columns, rows) = batches_json(&batches)?;
    st.db.audit(&user.name, "sql", "", &b.query.chars().take(500).collect::<String>())?;
    Ok(Json(json!({ "columns": columns, "rows": rows, "millis": millis })))
}

#[derive(Deserialize)]
struct Limit {
    limit: Option<i64>,
}

async fn audit(State(st): State<AppState>, user: User, Query(l): Query<Limit>) -> J {
    user.require(Role::Admin)?;
    let v = st.db.with(|c| {
        let mut s = c.prepare("SELECT ts, actor, action, target, detail FROM audit ORDER BY id DESC LIMIT ?1")?;
        let rows = s.query_map([l.limit.unwrap_or(200).clamp(1, 5000)], |r| {
            Ok(json!({ "ts": r.get::<_, String>(0)?, "actor": r.get::<_, String>(1)?, "action": r.get::<_, String>(2)?,
                       "target": r.get::<_, String>(3)?, "detail": r.get::<_, String>(4)? }))
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    })?;
    Ok(Json(json!(v)))
}
