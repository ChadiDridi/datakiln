//! PostgreSQL source and sink against a real server.
//!
//! Runs only when `DATAKILN_TEST_PG_URL` is set, e.g.
//! `DATAKILN_TEST_PG_URL=postgres://postgres:pw@127.0.0.1:5432/postgres cargo test --test postgres`.
//! Each test works in its own schema, dropped at the end.

use datafusion::arrow::util::pretty::pretty_format_batches;
use kiln_engine::{CompileOptions, EngineOptions, compile, new_session};
use kiln_spec::{Connections, PipelineSpec};
use std::path::Path;
use tokio_postgres::{Client, NoTls};

fn url() -> Option<String> {
    std::env::var("DATAKILN_TEST_PG_URL").ok()
}

async fn client(url: &str) -> Client {
    let (c, conn) = tokio_postgres::connect(url, NoTls).await.unwrap();
    tokio::spawn(conn);
    c
}

/// A fresh schema, unique per test run.
async fn schema(c: &Client, name: &str) -> String {
    let s = format!("dk_{name}_{}", std::process::id());
    c.batch_execute(&format!("DROP SCHEMA IF EXISTS {s} CASCADE; CREATE SCHEMA {s}")).await.unwrap();
    s
}

fn connections() -> Connections {
    Connections::from_yaml("connections:\n  db: { type: postgres, url: '${env.DATAKILN_TEST_PG_URL}' }\n").unwrap()
}

async fn run(dir: &Path, spec: &str) -> Result<kiln_engine::RunReport, String> {
    let opts = CompileOptions {
        base_dir: dir.into(),
        connections: connections(),
        state_dir: Some(dir.join("state")),
        scratch_dir: Some(dir.join("scratch")),
        ..Default::default()
    };
    let c = compile(PipelineSpec::from_yaml(spec).unwrap(), new_session(&EngineOptions::default()).unwrap(), &opts)
        .await
        .map_err(|e| e.to_string())?;
    c.run().await.map_err(|e| e.to_string())
}

async fn parquet(path: &Path, q: &str) -> String {
    let ctx = new_session(&EngineOptions::default()).unwrap();
    ctx.register_parquet("t", path.to_str().unwrap(), Default::default()).await.unwrap();
    pretty_format_batches(&ctx.sql(q).await.unwrap().collect().await.unwrap()).unwrap().to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn types_incremental_and_merge() {
    let Some(url) = url() else {
        eprintln!("skipped: DATAKILN_TEST_PG_URL not set");
        return;
    };
    let c = client(&url).await;
    let s = schema(&c, "inc").await;
    c.batch_execute(&format!(
        "CREATE TABLE {s}.src (id bigint PRIMARY KEY, name text, amount numeric(12,2), ts timestamptz, d date, \
           flag boolean, f float8, small int2, raw bytea, doc jsonb, t time);
         INSERT INTO {s}.src VALUES
           (1, 'a', 10.50, '2026-01-01 10:00:00+00', '2026-01-01', true, 1.5, 7, '\\x0102', '{{\"k\": 1}}', '12:30:00'),
           (2, 'b''s', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
           (3, 'c', -0.01, '2026-06-30 23:59:59.123456+00', '1999-12-31', false, -2.25, -1, '\\x', '[]', '00:00:00.5');"
    ))
    .await
    .unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path().join("out.parquet");
    let spec = format!(
        r#"
apiVersion: datakiln.io/v1
kind: Pipeline
metadata: {{ name: inc }}
steps:
  - id: src
    type: source.postgres
    connection: db
    config: {{ table: {s}.src, incremental: {{ column: id }} }}
  - id: dst
    type: sink.postgres
    connection: db
    input: src
    config: {{ table: {s}.dst, mode: merge, keys: [id] }}
  - id: copy
    type: sink.parquet
    input: src
    config: {{ path: "{out}", mode: append }}
"#,
        out = out.display()
    );

    let r = run(tmp.path(), &spec).await.unwrap();
    assert_eq!(r.sinks.iter().map(|s| s.rows).collect::<Vec<_>>(), [3, 3]);
    let got = parquet(&out, "SELECT id, name, amount, ts, d, flag, f, small, raw, doc, t FROM t ORDER BY id").await;
    let want = "\
+----+------+--------+-----------------------------+------------+-------+-------+-------+------+----------+-------------+
| id | name | amount | ts                          | d          | flag  | f     | small | raw  | doc      | t           |
+----+------+--------+-----------------------------+------------+-------+-------+-------+------+----------+-------------+
| 1  | a    | 10.50  | 2026-01-01T10:00:00Z        | 2026-01-01 | true  | 1.5   | 7     | 0102 | {\"k\": 1} | 12:30:00    |
| 2  | b's  |        |                             |            |       |       |       |      |          |             |
| 3  | c    | -0.01  | 2026-06-30T23:59:59.123456Z | 1999-12-31 | false | -2.25 | -1    |      | []       | 00:00:00.500 |
+----+------+--------+-----------------------------+------------+-------+-------+-------+------+----------+-------------+";
    let rows = |t: &str| t.lines().filter(|l| l.starts_with('|')).map(|l| l.replace(' ', "")).collect::<Vec<_>>();
    assert_eq!(rows(&got), rows(want), "\n{got}");

    let state = std::fs::read_to_string(tmp.path().join("state/inc.json")).unwrap();
    assert!(state.contains("\"value\": \"3\""), "{state}");

    // Second run: no new rows, nothing read, watermark unchanged.
    let r = run(tmp.path(), &spec).await.unwrap();
    assert_eq!(r.sinks[0].rows, 0);

    // New rows and a change to a row already read (id 2, below the watermark: not re-read).
    c.batch_execute(&format!(
        "INSERT INTO {s}.src (id, name, amount) VALUES (4, 'd', 4.00), (5, 'e', 5.00);
         UPDATE {s}.src SET name = 'changed' WHERE id = 2;"
    ))
    .await
    .unwrap();
    let r = run(tmp.path(), &spec).await.unwrap();
    assert_eq!(r.sinks[0].rows, 2);
    let rows = c.query(&format!("SELECT id, name, amount::text FROM {s}.dst ORDER BY id"), &[]).await.unwrap();
    let got: Vec<(i64, String)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    assert_eq!(got, [(1, "a".into()), (2, "b's".into()), (3, "c".into()), (4, "d".into()), (5, "e".into())]);
    assert_eq!(rows[0].get::<_, Option<String>>(2).as_deref(), Some("10.50"));

    // Merge updates existing keys: re-read everything with a query and upsert.
    let upsert = format!(
        r#"
apiVersion: datakiln.io/v1
kind: Pipeline
metadata: {{ name: upsert }}
steps:
  - id: src
    type: source.postgres
    connection: db
    config: {{ query: "SELECT id, upper(name) AS name FROM {s}.src WHERE id <= 2" }}
  - id: dst
    type: sink.postgres
    connection: db
    input: src
    config: {{ table: {s}.dst, mode: merge, keys: [id] }}
"#
    );
    run(tmp.path(), &upsert).await.unwrap();
    let rows = c.query(&format!("SELECT name FROM {s}.dst ORDER BY id"), &[]).await.unwrap();
    let names: Vec<String> = rows.iter().map(|r| r.get(0)).collect();
    assert_eq!(names, ["A", "CHANGED", "c", "d", "e"]);

    c.batch_execute(&format!("DROP SCHEMA {s} CASCADE")).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn partitioned_read_and_transactional_overwrite() {
    let Some(url) = url() else {
        eprintln!("skipped: DATAKILN_TEST_PG_URL not set");
        return;
    };
    let c = client(&url).await;
    let s = schema(&c, "part").await;
    c.batch_execute(&format!(
        "CREATE TABLE {s}.big AS SELECT g AS id, (g % 97)::int4 AS bucket, g * 0.01 AS v FROM generate_series(1, 200000) g;
         INSERT INTO {s}.big VALUES (NULL, 1, 1.0);
         CREATE TABLE {s}.agg (bucket int4 PRIMARY KEY, n bigint, total numeric(38,10));
         INSERT INTO {s}.agg VALUES (-1, 0, 0);"
    ))
    .await
    .unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let spec = |sql_step: &str| {
        format!(
            r#"
apiVersion: datakiln.io/v1
kind: Pipeline
metadata: {{ name: part }}
steps:
  - id: big
    type: source.postgres
    connection: db
    config: {{ table: {s}.big, partition: {{ column: id, count: 4 }} }}
  - id: agg
    type: transform.sql
    inputs: {{ big: big }}
    config: {{ query: "{sql_step}" }}
  - id: out
    type: sink.postgres
    connection: db
    input: agg
    config: {{ table: {s}.agg, mode: overwrite }}
"#
        )
    };
    let r =
        run(tmp.path(), &spec("SELECT bucket, count(*) AS n, sum(v) AS total FROM big GROUP BY bucket")).await.unwrap();
    assert_eq!(r.sinks[0].rows, 97);
    let row =
        c.query_one(&format!("SELECT sum(n)::int8, sum(total)::text, count(*)::int8 FROM {s}.agg"), &[]).await.unwrap();
    let want = c.query_one(&format!("SELECT count(*)::int8, sum(v)::text FROM {s}.big"), &[]).await.unwrap();
    assert_eq!(row.get::<_, i64>(0), want.get::<_, i64>(0), "every row read once, the null id included");
    assert_eq!(row.get::<_, i64>(2), 97);
    assert_eq!(row.get::<_, String>(1).parse::<f64>().unwrap(), want.get::<_, String>(1).parse::<f64>().unwrap());

    // Duplicate keys violate the primary key: the overwrite rolls back, the table is intact.
    let err = run(tmp.path(), &spec("SELECT 1 AS bucket, 1 AS n, 1.0 AS total FROM big LIMIT 2")).await.unwrap_err();
    assert!(err.contains("duplicate key"), "{err}");
    let n: i64 = c.query_one(&format!("SELECT count(*) FROM {s}.agg"), &[]).await.unwrap().get(0);
    assert_eq!(n, 97);

    c.batch_execute(&format!("DROP SCHEMA {s} CASCADE")).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn wide_decimals_are_exact_or_refused() {
    if url().is_none() {
        eprintln!("skipped: DATAKILN_TEST_PG_URL not set");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path().join("n.parquet");
    let spec = |q: &str| {
        format!(
            r#"
apiVersion: datakiln.io/v1
kind: Pipeline
metadata: {{ name: wide }}
steps:
  - id: q
    type: source.postgres
    connection: db
    config: {{ query: "{q}" }}
  - {{ id: o, type: sink.parquet, input: q, config: {{ path: "{out}" }} }}
"#,
            out = out.display()
        )
    };
    // 21 integer digits: beyond rust_decimal's 28-digit mantissa once scaled to 10 places.
    run(tmp.path(), &spec("SELECT 12345678901234567890.5::numeric AS v UNION ALL SELECT -0.0000000001")).await.unwrap();
    let got = parquet(&out, "SELECT CAST(v AS VARCHAR) AS v FROM t ORDER BY v").await;
    assert!(got.contains("12345678901234567890.5000000000"), "\n{got}");
    assert!(got.contains("-0.0000000001"), "\n{got}");
    // An 11th decimal place cannot be stored at scale 10: refused, not rounded.
    let err = run(tmp.path(), &spec("SELECT 0.00000000001::numeric AS v")).await.unwrap_err();
    assert!(err.contains("decimal places"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn cdc_into_lakehouse_with_deletes() {
    let Some(url) = url() else {
        eprintln!("skipped: DATAKILN_TEST_PG_URL not set");
        return;
    };
    let c = client(&url).await;
    let s = schema(&c, "cdc").await;
    let slot = format!("dk_test_slot_{}", std::process::id());
    c.batch_execute(&format!("CREATE TABLE {s}.cust (id int PRIMARY KEY, name text)")).await.unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let wh = kiln_engine::Warehouse::new(&tmp.path().join("wh").to_string_lossy()).unwrap();
    let spec = |extra: &str| {
        format!(
            r#"
apiVersion: datakiln.io/v1
kind: Pipeline
metadata: {{ name: cdc }}
steps:
  - id: changes
    type: source.postgres_cdc
    connection: db
    config: {{ table: {s}.cust, slot: {slot} }}
  - id: latest
    type: transform.dedupe
    input: changes
    config: {{ keys: [id], order_by: [__seq desc], keep: first }}
  - id: typed
    type: transform.cast
    input: latest
    config: {{ columns: {{ id: int32 }} }}
  - id: lake
    type: sink.lakehouse
    input: typed
    config: {{ table: crm.customers, mode: merge, keys: [id], delete_when: "__op = 'delete'" }}
{extra}"#
        )
    };
    let run = |spec: String| {
        let wh = wh.clone();
        let dir = tmp.path().to_path_buf();
        async move {
            let opts = CompileOptions {
                base_dir: dir.clone(),
                connections: connections(),
                warehouse: Some(wh),
                scratch_dir: Some(dir.join("scratch")),
                ..Default::default()
            };
            let c = compile(
                PipelineSpec::from_yaml(&spec).unwrap(),
                new_session(&EngineOptions::default()).unwrap(),
                &opts,
            )
            .await
            .map_err(|e| e.to_string())?;
            c.run().await.map_err(|e| e.to_string())
        }
    };
    let rows = |wh: kiln_engine::Warehouse| async move {
        let ctx = new_session(&EngineOptions::default()).unwrap();
        wh.register_all(&ctx).await.unwrap();
        let b = ctx.sql("SELECT id, name FROM crm.customers ORDER BY id").await.unwrap().collect().await.unwrap();
        pretty_format_batches(&b).unwrap().to_string()
    };

    // First run creates the slot: nothing before it is captured.
    assert_eq!(run(spec("")).await.unwrap().sinks[0].rows, 0);
    c.batch_execute(&format!(
        "INSERT INTO {s}.cust VALUES (1, 'ann'), (2, 'bob');
         UPDATE {s}.cust SET name = 'ann b' WHERE id = 1;
         DELETE FROM {s}.cust WHERE id = 2;
         INSERT INTO {s}.cust VALUES (3, 'it''s cid');"
    ))
    .await
    .unwrap();
    let r = run(spec("")).await.unwrap();
    assert_eq!(r.sinks[0].rows, 3, "latest change per key: 1 update, 2 delete, 3 insert");
    let got = rows(wh.clone()).await;
    assert!(got.contains("| 1  | ann b    |") && got.contains("| 3  | it's cid |") && !got.contains("| 2 "), "\n{got}");

    // A failed run does not consume the changes.
    c.batch_execute(&format!("INSERT INTO {s}.cust VALUES (4, 'dan'); DELETE FROM {s}.cust WHERE id = 1;"))
        .await
        .unwrap();
    let failing = spec(
        "  - { id: strict, type: transform.cast, input: changes, config: { columns: { name: int64 } } }\n  - { id: o, type: sink.csv, input: strict, config: { path: o } }\n",
    );
    assert!(run(failing).await.is_err());
    assert_eq!(rows(wh.clone()).await, got, "the failed run must not change the table");
    let r = run(spec("")).await.unwrap();
    assert_eq!(r.sinks[0].rows, 2);
    let got = rows(wh.clone()).await;
    assert!(got.contains("| 3  | it's cid |") && got.contains("| 4  | dan ") && !got.contains("| 1 "), "\n{got}");
    // Consumed: nothing left.
    assert_eq!(run(spec("")).await.unwrap().sinks[0].rows, 0);

    c.execute("SELECT pg_drop_replication_slot($1)", &[&slot]).await.unwrap();
    c.batch_execute(&format!("DROP SCHEMA {s} CASCADE")).await.unwrap();
}
