//! Delta Lake tables: merge, append, overwrite, time travel, atomic runs, SQL catalog.

use datafusion::arrow::util::pretty::pretty_format_batches;
use kiln_engine::{CompileOptions, EngineOptions, Warehouse, compile, new_session};
use kiln_spec::PipelineSpec;
use std::path::Path;

fn load_spec(mode: &str, extra: &str) -> String {
    format!(
        r#"
apiVersion: datakiln.io/v1
kind: Pipeline
metadata: {{ name: load }}
params:
  input: {{ type: string }}
steps:
  - id: raw
    type: source.csv
    config: {{ path: "${{input}}", infer_types: false }}
  - id: typed
    type: transform.cast
    input: raw
    config:
      columns: {{ order_id: int64, amount: "decimal(10,2)" }}
  - id: orders
    type: sink.lakehouse
    input: typed
    config: {{ table: sales.orders, {mode} }}
{extra}
"#
    )
}

async fn run(dir: &Path, wh: &Warehouse, spec: &str, input: &str) -> Result<(), String> {
    let path = dir.join(format!("{}.csv", input.len()));
    std::fs::write(&path, input).unwrap();
    let opts = CompileOptions {
        base_dir: dir.into(),
        params: vec![("input".into(), path.display().to_string())],
        warehouse: Some(wh.clone()),
        scratch_dir: Some(dir.join("scratch")),
        ..Default::default()
    };
    let c = compile(PipelineSpec::from_yaml(spec).unwrap(), new_session(&EngineOptions::default()).unwrap(), &opts)
        .await
        .map_err(|e| e.to_string())?;
    c.run().await.map(|_| ()).map_err(|e| e.to_string())
}

async fn sql(wh: &Warehouse, q: &str) -> String {
    let ctx = new_session(&EngineOptions::default()).unwrap();
    wh.register_all(&ctx).await.unwrap();
    pretty_format_batches(&ctx.sql(q).await.unwrap().collect().await.unwrap()).unwrap().to_string()
}

fn local(tmp: &Path) -> Warehouse {
    Warehouse::new(&tmp.join("wh").to_string_lossy()).unwrap()
}

/// A fresh prefix under `DATAKILN_TEST_S3_WAREHOUSE` (e.g. `s3://bucket/tests`), with the
/// `AWS_*` variables set for the server (MinIO: `AWS_ENDPOINT_URL`, `AWS_ALLOW_HTTP=true`).
fn s3(tag: &str) -> Option<Warehouse> {
    let base = std::env::var("DATAKILN_TEST_S3_WAREHOUSE").ok()?;
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    Some(Warehouse::new(&format!("{}/{tag}-{nanos}", base.trim_end_matches('/'))).unwrap())
}

#[tokio::test]
async fn merge_time_travel_and_atomicity() {
    let tmp = tempfile::tempdir().unwrap();
    merge_suite(tmp.path(), &local(tmp.path())).await;
}

#[tokio::test]
async fn append_and_overwrite() {
    let tmp = tempfile::tempdir().unwrap();
    append_suite(tmp.path(), &local(tmp.path())).await;
}

#[tokio::test]
async fn s3_warehouse() {
    let (Some(a), Some(b)) = (s3("merge"), s3("append")) else {
        eprintln!("skipped: DATAKILN_TEST_S3_WAREHOUSE not set");
        return;
    };
    let tmp = tempfile::tempdir().unwrap();
    merge_suite(tmp.path(), &a).await;
    append_suite(tmp.path(), &b).await;
}

async fn merge_suite(dir: &Path, wh: &Warehouse) {
    let tmp = dir;
    let merge = load_spec("mode: merge, keys: [order_id]", "");

    run(tmp, wh, &merge, "order_id,amount,status\n1,10.00,new\n2,20.00,new\n3,30.00,new\n").await.unwrap();
    // Order 2 changes, order 4 is new.
    run(tmp, wh, &merge, "order_id,amount,status\n2,25.00,paid\n4,40.00,new\n").await.unwrap();

    assert_eq!(wh.list_tables().await.unwrap(), ["sales.orders"]);
    let now = sql(wh, "SELECT order_id, amount, status FROM sales.orders ORDER BY order_id").await;
    assert_eq!(
        now,
        "\
+----------+--------+--------+
| order_id | amount | status |
+----------+--------+--------+
| 1        | 10.00  | new    |
| 2        | 25.00  | paid   |
| 3        | 30.00  | new    |
| 4        | 40.00  | new    |
+----------+--------+--------+",
        "\n{now}"
    );
    assert_eq!(wh.history("sales.orders", 10).await.unwrap().len(), 2);

    // Time travel: a pipeline reading version 0 sees the first load only.
    let back = r#"
apiVersion: datakiln.io/v1
kind: Pipeline
metadata: { name: back }
params:
  input: { type: string }
steps:
  - { id: v0, type: source.lakehouse, config: { table: sales.orders, version: 0 } }
  - id: total
    type: transform.aggregate
    input: v0
    config: { aggregates: { n: count(*), total: sum(amount) } }
  - { id: snap, type: sink.lakehouse, input: total, config: { table: sales.v0_totals, mode: overwrite } }
"#;
    run(tmp, wh, back, "unused\n").await.unwrap();
    let v0 = sql(wh, "SELECT n, total FROM sales.v0_totals").await;
    assert!(v0.contains("| 3 | 60.00 |"), "\n{v0}");

    // A run where another sink fails commits nothing to the table.
    let with_failure = load_spec(
        "mode: merge, keys: [order_id]",
        r#"  - id: strict
    type: transform.cast
    input: raw
    config: { columns: { status: int64 } }
  - { id: strict_out, type: sink.parquet, input: strict, config: { path: strict } }"#,
    );
    let err = run(tmp, wh, &with_failure, "order_id,amount,status\n5,50.00,new\n").await.unwrap_err();
    assert!(err.contains("rejected"), "{err}");
    let n = sql(wh, "SELECT count(*) AS n FROM sales.orders").await;
    assert!(n.contains("| 4 "), "failed run must not change the table:\n{n}");
    assert_eq!(wh.history("sales.orders", 10).await.unwrap().len(), 2);
}

async fn append_suite(tmp: &Path, wh: &Warehouse) {
    let csv = "order_id,amount,status\n1,1.00,a\n2,2.00,b\n";
    run(tmp, wh, &load_spec("mode: append", ""), csv).await.unwrap();
    run(tmp, wh, &load_spec("mode: append", ""), csv).await.unwrap();
    assert!(sql(wh, "SELECT count(*) AS n FROM sales.orders").await.contains("| 4 "));
    run(tmp, wh, &load_spec("mode: overwrite", ""), csv).await.unwrap();
    assert!(sql(wh, "SELECT count(*) AS n FROM sales.orders").await.contains("| 2 "));
    let err = run(tmp, wh, &load_spec("mode: error_if_exists", ""), csv).await.unwrap_err();
    assert!(err.contains("exists"), "{err}");
}

#[tokio::test]
async fn scd2_keeps_history() {
    let tmp = tempfile::tempdir().unwrap();
    let wh = local(tmp.path());
    let spec = r#"
apiVersion: datakiln.io/v1
kind: Pipeline
metadata: { name: dim }
params:
  input: { type: string }
steps:
  - { id: raw, type: source.csv, config: { path: "${input}" } }
  - id: dim
    type: sink.lakehouse
    input: raw
    config: { table: dw.customers, mode: scd2, keys: [id], close_missing: true }
"#;
    let tmp = tmp.path();
    run(tmp, &wh, spec, "id,name,city\n1,ann,Paris\n2,bob,Rome\n").await.unwrap();
    // Ann moves, Bob is unchanged, Cid arrives.
    run(tmp, &wh, spec, "id,name,city\n1,ann,Lyon\n2,bob,Rome\n3,cid,Oslo\n").await.unwrap();
    // Bob disappears from the snapshot.
    run(tmp, &wh, spec, "id,name,city\n1,ann,Lyon\n3,cid,Oslo\n").await.unwrap();

    let all =
        sql(&wh, "SELECT id, city, is_current, valid_to IS NULL AS open FROM dw.customers ORDER BY id, valid_from")
            .await;
    assert_eq!(
        all,
        "\
+----+-------+------------+-------+
| id | city  | is_current | open  |
+----+-------+------------+-------+
| 1  | Paris | false      | false |
| 1  | Lyon  | true       | true  |
| 2  | Rome  | false      | false |
| 3  | Oslo  | true       | true  |
+----+-------+------------+-------+",
        "\n{all}"
    );
    // A closed version ends exactly when its successor starts.
    let gaps = sql(
        &wh,
        "SELECT count(*) AS n FROM dw.customers a JOIN dw.customers b ON a.id = b.id \
         AND a.valid_to = b.valid_from WHERE a.id = 1",
    )
    .await;
    assert!(gaps.contains("| 1 "), "\n{gaps}");
    // Re-running the same snapshot changes nothing.
    run(tmp, &wh, spec, "id,name,city\n1,ann,Lyon\n3,cid,Oslo\n").await.unwrap();
    assert!(sql(&wh, "SELECT count(*) AS n FROM dw.customers").await.contains("| 4 "));
}
