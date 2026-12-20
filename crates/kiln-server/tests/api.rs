//! The REST API, driven in-process through the router.

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use kiln_server::{AppState, PROTECTED_ROUTES, ServerConfig, router, start_background};
use serde_json::{Value, json};
use std::time::Duration;
use tower::ServiceExt;

const ADMIN_PASSWORD: &str = "admin-password-for-tests";

struct T {
    app: Router,
    admin: String,
    tmp: tempfile::TempDir,
}

fn config(dir: &std::path::Path) -> ServerConfig {
    let mut c = ServerConfig::new(dir.to_path_buf());
    c.tick = Duration::from_millis(100);
    c.lease = Duration::from_millis(900);
    c
}

async fn setup() -> T {
    // Same value in every test, so setting it concurrently is harmless.
    unsafe { std::env::set_var("DATAKILN_ADMIN_PASSWORD", ADMIN_PASSWORD) };
    let tmp = tempfile::tempdir().unwrap();
    let state = AppState::open(config(tmp.path())).unwrap();
    start_background(&state);
    let app = router(state);
    let (s, v) =
        call(&app, "POST", "/api/login", None, Some(json!({ "name": "admin", "password": ADMIN_PASSWORD }))).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    T { app, admin: v["token"].as_str().unwrap().to_string(), tmp }
}

async fn call(app: &Router, method: &str, path: &str, token: Option<&str>, body: Option<Value>) -> (StatusCode, Value) {
    let mut req = Request::builder().method(method).uri(path);
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    let req = match body {
        Some(b) => req.header("content-type", "application/json").body(Body::from(b.to_string())).unwrap(),
        None => req.body(Body::empty()).unwrap(),
    };
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    let v = serde_json::from_slice(&bytes).unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into()));
    (status, v)
}

impl T {
    async fn admin(&self, method: &str, path: &str, body: Option<Value>) -> (StatusCode, Value) {
        call(&self.app, method, path, Some(&self.admin), body).await
    }

    /// Creates a user with a role and returns a token for it.
    async fn user(&self, name: &str, role: &str) -> String {
        let pw = "a-good-password";
        let (s, v) =
            self.admin("POST", "/api/users", Some(json!({ "name": name, "password": pw, "role": role }))).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        let (_, v) = call(&self.app, "POST", "/api/login", None, Some(json!({ "name": name, "password": pw }))).await;
        v["token"].as_str().unwrap().to_string()
    }

    async fn wait_run(&self, id: i64) -> Value {
        for _ in 0..200 {
            let (_, v) = self.admin("GET", &format!("/api/runs/{id}"), None).await;
            if !matches!(v["status"].as_str(), Some("queued" | "running")) {
                return v;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("run {id} did not finish");
    }
}

const PIPELINE: &str = r#"
apiVersion: datakiln.io/v1
kind: Pipeline
metadata: { name: daily }
steps:
  - { id: raw, type: source.csv, config: { path: in.csv } }
  - id: typed
    type: transform.cast
    input: raw
    config: { columns: { id: int64, amount: "decimal(10,2)" } }
  - { id: lake, type: sink.lakehouse, input: typed, config: { table: sales.orders, mode: merge, keys: [id] } }
  - { id: bad, type: sink.csv, input: typed.reject, config: { path: rejects } }
"#;

#[tokio::test]
async fn every_route_needs_a_token() {
    let t = setup().await;
    let (s, _) = call(&t.app, "GET", "/api/health", None, None).await;
    assert_eq!(s, StatusCode::OK);
    for (m, p) in PROTECTED_ROUTES {
        let (s, _) = call(&t.app, m, p, None, Some(json!({}))).await;
        assert_eq!(s, StatusCode::UNAUTHORIZED, "{m} {p}");
        let (s, _) = call(&t.app, m, p, Some("dk_forged"), Some(json!({}))).await;
        assert_eq!(s, StatusCode::UNAUTHORIZED, "{m} {p} with a forged token");
    }
    let (s, _) = call(&t.app, "POST", "/api/login", None, Some(json!({ "name": "admin", "password": "wrong" }))).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
    // Logging out revokes the token.
    let (s, _) = t.admin("POST", "/api/logout", None).await;
    assert_eq!(s, StatusCode::OK);
    let (s, _) = t.admin("GET", "/api/me", None).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn roles_are_enforced() {
    let t = setup().await;
    let viewer = t.user("vera", "viewer").await;
    let editor = t.user("ed", "editor").await;
    let v = |m, p, b| call(&t.app, m, p, Some(&viewer), b);
    assert_eq!(v("GET", "/api/pipelines", None).await.0, StatusCode::OK);
    assert_eq!(v("PUT", "/api/pipelines/daily", Some(json!({ "yaml": PIPELINE }))).await.0, StatusCode::FORBIDDEN);
    assert_eq!(v("POST", "/api/sql", Some(json!({ "query": "SELECT 1" }))).await.0, StatusCode::FORBIDDEN);
    assert_eq!(v("GET", "/api/secrets", None).await.0, StatusCode::FORBIDDEN);
    assert_eq!(v("GET", "/api/connections", None).await.0, StatusCode::FORBIDDEN);
    let e = |m, p, b| call(&t.app, m, p, Some(&editor), b);
    assert_eq!(e("PUT", "/api/pipelines/daily", Some(json!({ "yaml": PIPELINE }))).await.0, StatusCode::OK);
    assert_eq!(e("GET", "/api/audit", None).await.0, StatusCode::FORBIDDEN);
    assert_eq!(e("GET", "/api/users", None).await.0, StatusCode::FORBIDDEN);
    let conn = json!({ "type": "postgres", "url": "postgres://u@h/db" });
    assert_eq!(e("PUT", "/api/connections/crm", Some(conn)).await.0, StatusCode::FORBIDDEN);
    assert_eq!(e("PUT", "/api/secrets/pw", Some(json!({ "value": "x" }))).await.0, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn secrets_are_write_only() {
    let t = setup().await;
    let secret = "sup3r-s3cret-value-123";
    let (s, _) = t.admin("PUT", "/api/secrets/crm_pw", Some(json!({ "value": secret }))).await;
    assert_eq!(s, StatusCode::OK);
    let good = json!({ "type": "postgres", "url": "postgres://etl:${secret.crm_pw}@127.0.0.1:1/crm" });
    let (s, v) = t.admin("PUT", "/api/connections/crm", Some(good)).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    for url in [
        "postgres://etl:plain@127.0.0.1/crm",
        "postgres://etl@127.0.0.1/crm?password=plain",
        "postgres://etl:${env.HOME}@127.0.0.1/crm",
        "postgres://etl:${secret.CRM_PW}@127.0.0.1/crm",
    ] {
        let (s, v) = t.admin("PUT", "/api/connections/bad", Some(json!({ "type": "postgres", "url": url }))).await;
        assert_eq!(s, StatusCode::BAD_REQUEST, "{url}: {v}");
    }
    // A connection whose secret is missing fails only the pipelines that use it.
    let (s, _) = t
        .admin(
            "PUT",
            "/api/connections/broken",
            Some(json!({ "type": "postgres", "url": "postgres://etl:${secret.not_set}@127.0.0.1:1/x" })),
        )
        .await;
    assert_eq!(s, StatusCode::OK);
    std::fs::write(t.tmp.path().join("files/in.csv"), "id,amount\n1,1.00\n").unwrap();
    let (_, v) = t.admin("POST", "/api/validate", Some(json!({ "yaml": PIPELINE }))).await;
    assert_eq!(v["valid"], true, "{v}");
    let uses_broken = "apiVersion: datakiln.io/v1\nkind: Pipeline\nmetadata: { name: b }\nsteps:\n  - { id: s, type: source.postgres, connection: broken, config: { table: t } }\n  - { id: o, type: sink.csv, input: s, config: { path: o } }\n";
    let (_, v) = t.admin("POST", "/api/validate", Some(json!({ "yaml": uses_broken }))).await;
    assert!(v.to_string().contains("secret `not_set` is not set"), "{v}");
    t.admin("DELETE", "/api/connections/broken", None).await;
    for path in ["/api/connections", "/api/secrets", "/api/audit", "/api/runs", "/api/pipelines", "/api/me"] {
        let (_, v) = t.admin("GET", path, None).await;
        assert!(!v.to_string().contains(secret), "{path} leaks the secret");
    }
    // Not in clear in the metadata files either.
    for f in ["datakiln.db", "datakiln.db-wal"] {
        if let Ok(bytes) = std::fs::read(t.tmp.path().join(f)) {
            assert!(!bytes.windows(secret.len()).any(|w| w == secret.as_bytes()), "{f} holds the secret in clear");
        }
    }
    // The engine does get it: a pipeline using the connection fails on connecting, not on
    // a missing secret.
    let spec = r#"
apiVersion: datakiln.io/v1
kind: Pipeline
metadata: { name: pg }
steps:
  - { id: s, type: source.postgres, connection: crm, config: { table: t } }
  - { id: o, type: sink.csv, input: s, config: { path: o } }
"#;
    let (_, v) = t.admin("POST", "/api/validate", Some(json!({ "yaml": spec }))).await;
    let msg = v["diagnostics"].to_string();
    assert!(!msg.contains("secret `crm_pw` is not set") && !msg.contains(secret), "{msg}");
}

#[tokio::test]
async fn sql_is_read_only() {
    let t = setup().await;
    let (s, v) = t.admin("POST", "/api/sql", Some(json!({ "query": "SELECT 1 AS x" }))).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["rows"], json!([{ "x": 1 }]));
    for q in [
        "CREATE TABLE t (a INT)",
        "CREATE EXTERNAL TABLE e STORED AS CSV LOCATION '/etc/passwd'",
        "INSERT INTO t VALUES (1)",
        "COPY (SELECT 1) TO '/tmp/datakiln-should-not-exist.csv'",
        "SET datafusion.execution.batch_size = 1",
        "SELECT * FROM '/etc/passwd'",
        "DROP TABLE x",
    ] {
        let (s, v) = t.admin("POST", "/api/sql", Some(json!({ "query": q }))).await;
        assert_eq!(s, StatusCode::BAD_REQUEST, "{q}: {v}");
    }
    assert!(!std::path::Path::new("/tmp/datakiln-should-not-exist.csv").exists());
}

#[tokio::test]
async fn paths_stay_in_data_roots() {
    let t = setup().await;
    for path in ["/etc/passwd", "../../outside.csv", "in/../../../x.csv"] {
        let spec = format!(
            "apiVersion: datakiln.io/v1\nkind: Pipeline\nmetadata: {{ name: p }}\nsteps:\n  - {{ id: s, type: source.csv, config: {{ path: \"{path}\" }} }}\n  - {{ id: o, type: sink.csv, input: s, config: {{ path: out }} }}\n"
        );
        let (s, v) = t.admin("POST", "/api/validate", Some(json!({ "yaml": spec }))).await;
        assert_eq!(s, StatusCode::OK);
        assert_eq!(v["valid"], false, "{path}");
        assert!(v["diagnostics"].to_string().contains("outside the allowed data directories"), "{path}: {v}");
    }
}

#[tokio::test]
async fn pipeline_lifecycle_and_runs() {
    let t = setup().await;
    let files = t.tmp.path().join("files");
    std::fs::write(files.join("in.csv"), "id,amount\n1,10.00\n2,20.50\n3,x\n").unwrap();

    let (s, v) = t.admin("PUT", "/api/pipelines/daily", Some(json!({ "yaml": PIPELINE }))).await;
    assert_eq!((s, v["version"].as_i64()), (StatusCode::OK, Some(1)), "{v}");
    let (s, _) = t.admin("PUT", "/api/pipelines/other", Some(json!({ "yaml": PIPELINE }))).await;
    assert_eq!(s, StatusCode::BAD_REQUEST, "name in URL and spec must match");

    // Validate: schemas on every port.
    let (_, v) = t.admin("POST", "/api/validate", Some(json!({ "yaml": PIPELINE }))).await;
    assert_eq!(v["valid"], true, "{v}");
    let ports: Vec<&str> = v["ports"].as_array().unwrap().iter().map(|p| p["port"].as_str().unwrap()).collect();
    assert!(ports.contains(&"typed.reject"), "{ports:?}");

    // Preview the reject port.
    let (_, v) = t.admin("POST", "/api/preview", Some(json!({ "yaml": PIPELINE, "port": "typed.reject" }))).await;
    assert_eq!(v["rows"].as_array().map(Vec::len), Some(1), "{v}");
    assert_eq!(v["rows"][0]["__error_code"], "CAST");

    // The spec round-trips as JSON (what the Studio edits).
    let (_, got) = t.admin("GET", "/api/pipelines/daily", None).await;
    let (s, v) = t.admin("PUT", "/api/pipelines/daily", Some(json!({ "spec": got["spec"] }))).await;
    assert_eq!((s, v["version"].as_i64()), (StatusCode::OK, Some(2)), "{v}");
    let (_, versions) = t.admin("GET", "/api/pipelines/daily/versions", None).await;
    assert_eq!(versions.as_array().unwrap().len(), 2);

    // Run.
    let (s, run) = t.admin("POST", "/api/pipelines/daily/runs", Some(json!({}))).await;
    assert_eq!(s, StatusCode::OK, "{run}");
    let run = t.wait_run(run["id"].as_i64().unwrap()).await;
    assert_eq!(run["status"], "succeeded", "{run}");
    assert_eq!(run["rows"], 3, "2 loaded + 1 rejected");
    let (_, logs) = t.admin("GET", &format!("/api/runs/{}/logs", run["id"]), None).await;
    assert!(logs.to_string().contains("sink `lake`: 2 rows"), "{logs}");

    let (_, cat) = t.admin("GET", "/api/catalog", None).await;
    assert_eq!(cat["tables"][0]["name"], "sales.orders", "{cat}");
    let (_, v) =
        t.admin("POST", "/api/sql", Some(json!({ "query": "SELECT sum(amount) AS s FROM sales.orders" }))).await;
    assert_eq!(v["rows"][0]["s"], "30.50", "{v}");

    let (_, list) = t.admin("GET", "/api/pipelines", None).await;
    assert_eq!(list[0]["last_run_status"], "succeeded");
    let (_, audit) = t.admin("GET", "/api/audit", None).await;
    assert!(audit.to_string().contains("pipeline.save") && audit.to_string().contains("run.start"));

    // Quality: accepted and rejected rows per run.
    let (s, q) = t.admin("GET", "/api/pipelines/daily/quality", None).await;
    assert_eq!(s, StatusCode::OK, "{q}");
    assert_eq!(q[0]["counts"]["accepted"], 2, "{q}");
    assert_eq!(q[0]["counts"]["rejected"], 1, "{q}");
    assert_eq!(q[0]["check_failed"], false);

    // Lineage: the file read and the table plus reject file written.
    let (_, l) = t.admin("GET", "/api/lineage", None).await;
    let edges: Vec<String> = l["edges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| {
            format!(
                "{} {} {}",
                e["direction"].as_str().unwrap(),
                e["step"].as_str().unwrap(),
                e["dataset"].as_str().unwrap()
            )
        })
        .collect();
    let file = |n: &str| files.join(n).display().to_string();
    assert_eq!(
        edges,
        [
            format!("in raw file:{}", file("in.csv")),
            format!("out bad file:{}", file("rejects")),
            "out lake lakehouse:sales.orders".to_string()
        ],
        "{l}"
    );
    let (_, l) = t.admin("GET", "/api/lineage?dataset=lakehouse:sales.orders", None).await;
    assert_eq!(l["pipelines"], json!(["daily"]));
    let (_, l) = t.admin("GET", "/api/lineage?dataset=lakehouse:nope", None).await;
    assert_eq!(l["edges"], json!([]));

    // A failed expectation fails the run and commits nothing.
    let strict =
        PIPELINE.replace("config: { path: rejects } }", "config: { path: rejects }, expect: { max_rows: 0 } }");
    t.admin("PUT", "/api/pipelines/daily", Some(json!({ "yaml": strict }))).await;
    let (_, run) = t.admin("POST", "/api/pipelines/daily/runs", Some(json!({}))).await;
    let run = t.wait_run(run["id"].as_i64().unwrap()).await;
    assert_eq!(run["status"], "failed", "{run}");
    let (_, q) = t.admin("GET", "/api/pipelines/daily/quality", None).await;
    assert_eq!(q[0]["check_failed"], true, "{q}");
    assert!(q[0]["error"].as_str().unwrap().contains("sink `bad` wrote 1 rows, expected at most 0"), "{q}");
}

#[tokio::test]
async fn one_run_per_pipeline_at_a_time() {
    let t = setup().await;
    std::fs::write(t.tmp.path().join("files/in.csv"), "id,amount\n1,1.00\n").unwrap();
    t.admin("PUT", "/api/pipelines/daily", Some(json!({ "yaml": PIPELINE }))).await;
    let mut ids = Vec::new();
    for _ in 0..3 {
        let (_, r) = t.admin("POST", "/api/pipelines/daily/runs", None).await;
        ids.push(r["id"].as_i64().unwrap());
    }
    let mut spans = Vec::new();
    for id in ids {
        let r = t.wait_run(id).await;
        assert_eq!(r["status"], "succeeded", "{r}");
        spans.push((r["started_at"].as_str().unwrap().to_string(), r["finished_at"].as_str().unwrap().to_string()));
    }
    spans.sort();
    for w in spans.windows(2) {
        assert!(w[0].1 <= w[1].0, "runs overlapped: {spans:?}");
    }
}

#[tokio::test]
async fn schedules_fire() {
    let t = setup().await;
    std::fs::write(t.tmp.path().join("files/in.csv"), "id,amount\n1,1.00\n").unwrap();
    t.admin("PUT", "/api/pipelines/daily", Some(json!({ "yaml": PIPELINE }))).await;
    let (s, v) = t.admin("POST", "/api/schedules", Some(json!({ "pipeline": "daily", "cron": "not a cron" }))).await;
    assert_eq!(s, StatusCode::BAD_REQUEST, "{v}");
    // Every second (six fields: with seconds).
    let (s, sched) =
        t.admin("POST", "/api/schedules", Some(json!({ "pipeline": "daily", "cron": "* * * * * *" }))).await;
    assert_eq!(s, StatusCode::OK, "{sched}");
    let mut fired = None;
    for _ in 0..100 {
        let (_, runs) = t.admin("GET", "/api/runs?pipeline=daily", None).await;
        if let Some(r) = runs.as_array().unwrap().iter().find(|r| r["trigger"] == "schedule") {
            fired = Some(r["id"].as_i64().unwrap());
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let id = fired.expect("the schedule did not fire within 10 s");
    assert_eq!(t.wait_run(id).await["status"], "succeeded");
    let (s, v) = t.admin("PATCH", &format!("/api/schedules/{}", sched["id"]), Some(json!({ "enabled": false }))).await;
    assert_eq!((s, &v["enabled"]), (StatusCode::OK, &json!(false)));
}

#[tokio::test]
async fn interrupted_runs_fail_on_restart() {
    unsafe { std::env::set_var("DATAKILN_ADMIN_PASSWORD", ADMIN_PASSWORD) };
    let tmp = tempfile::tempdir().unwrap();
    drop(AppState::open(config(tmp.path())).unwrap());
    let db = rusqlite::Connection::open(tmp.path().join("datakiln.db")).unwrap();
    db.execute(
        "INSERT INTO runs (pipeline, version, status, trigger, params, created_at, created_by, started_at) \
         VALUES ('p', 1, 'running', 'manual', '{}', '2026-01-01T00:00:00.000Z', 'x', '2026-01-01T00:00:00.000Z')",
        [],
    )
    .unwrap();
    drop(db);
    let state = AppState::open(config(tmp.path())).unwrap();
    let app = router(state);
    let (_, v) =
        call(&app, "POST", "/api/login", None, Some(json!({ "name": "admin", "password": ADMIN_PASSWORD }))).await;
    let (_, run) = call(&app, "GET", "/api/runs/1", v["token"].as_str(), None).await;
    assert_eq!(run["status"], "failed", "{run}");
}

const ENDLESS: &str = r#"
apiVersion: datakiln.io/v1
kind: Pipeline
metadata: { name: endless }
steps:
  - { id: raw, type: source.csv, config: { path: in.csv } }
  - id: many
    type: transform.sql
    inputs: { raw: raw }
    config: { query: "SELECT r.id, g.value FROM raw r CROSS JOIN generate_series(1, 2000000000) AS g" }
  - { id: out, type: sink.csv, input: many, config: { path: endless_out } }
"#;

#[tokio::test]
async fn cancelling_a_running_run_commits_nothing() {
    let t = setup().await;
    let files = t.tmp.path().join("files");
    std::fs::write(files.join("in.csv"), "id\n1\n").unwrap();
    let (s, v) = t.admin("PUT", "/api/pipelines/endless", Some(json!({ "yaml": ENDLESS }))).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let (_, run) = t.admin("POST", "/api/pipelines/endless/runs", None).await;
    let id = run["id"].as_i64().unwrap();
    for _ in 0..100 {
        let (_, v) = t.admin("GET", &format!("/api/runs/{id}"), None).await;
        if v["status"] == "running" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (s, v) = t.admin("POST", &format!("/api/runs/{id}/cancel"), None).await;
    assert_eq!(
        (s, v["status"].as_str(), v["cancel_requested"].as_bool()),
        (StatusCode::OK, Some("running"), Some(true)),
        "{v}"
    );
    let run = t.wait_run(id).await;
    assert_eq!(run["status"], "cancelled", "{run}");
    assert!(run["error"].as_str().unwrap().contains("nothing was committed"), "{run}");
    assert!(!files.join("endless_out").exists());
    let leftovers: Vec<_> = std::fs::read_dir(&files).unwrap().map(|e| e.unwrap().file_name()).collect();
    assert_eq!(leftovers, [std::ffi::OsString::from("in.csv")], "staging removed");
    let (s, _) = t.admin("POST", &format!("/api/runs/{id}/cancel"), None).await;
    assert_eq!(s, StatusCode::CONFLICT);
}

#[test]
fn processes_starting_together_share_one_admin_and_key() {
    unsafe { std::env::set_var("DATAKILN_ADMIN_PASSWORD", ADMIN_PASSWORD) };
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().to_path_buf();
    let start = std::sync::Arc::new(std::sync::Barrier::new(4));
    let handles: Vec<_> = (0..4)
        .map(|_| {
            let (dir, start) = (dir.clone(), start.clone());
            std::thread::spawn(move || {
                start.wait();
                AppState::open(config(&dir)).map(|_| ()).map_err(|e| e.message)
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap().unwrap();
    }
    let db = rusqlite::Connection::open(dir.join("datakiln.db")).unwrap();
    let admins: i64 = db.query_row("SELECT count(*) FROM users", [], |r| r.get(0)).unwrap();
    assert_eq!(admins, 1);
    let leftovers: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .filter(|n| n.starts_with("master.key."))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
}
