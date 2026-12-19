//! Runs examples/orders end to end and checks every output.

use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::prelude::*;
use kiln_engine::{CompileOptions, EngineError, EngineOptions, compile, new_session};
use kiln_spec::{PipelineSpec, PortRef};
use std::path::{Path, PathBuf};

fn example_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/orders")
}

fn spec() -> PipelineSpec {
    PipelineSpec::from_yaml(&std::fs::read_to_string(example_dir().join("pipeline.yaml")).unwrap()).unwrap()
}

fn opts(out: &Path) -> CompileOptions {
    CompileOptions {
        base_dir: example_dir(),
        params: vec![("out_dir".into(), out.to_string_lossy().into())],
        ..Default::default()
    }
}

async fn query(sql: &str, tables: &[(&str, PathBuf)]) -> String {
    let ctx = SessionContext::new();
    for (name, path) in tables {
        let p = path.to_string_lossy();
        if p.ends_with(".csv") {
            ctx.register_csv(*name, p.as_ref(), CsvReadOptions::new()).await.unwrap();
        } else {
            ctx.register_parquet(*name, p.as_ref(), ParquetReadOptions::default()).await.unwrap();
        }
    }
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    pretty_format_batches(&batches).unwrap().to_string()
}

#[tokio::test]
async fn orders_pipeline_end_to_end() {
    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path().join("out");
    let compiled = compile(spec(), new_session(&EngineOptions::default()).unwrap(), &opts(&out)).await.unwrap();
    assert!(compiled.warnings.is_empty(), "{:?}", compiled.warnings);

    // Schemas are known before running.
    let typed = compiled.port(&PortRef::new("typed", "out")).unwrap();
    let ty = |n: &str| typed.schema().field_with_unqualified_name(n).unwrap().data_type().to_string();
    assert_eq!(ty("order_date"), "Date32");
    assert_eq!(ty("amount"), "Decimal128(12, 2)");
    let reject = compiled.port(&PortRef::new("typed", "reject")).unwrap();
    assert!(reject.schema().field_with_unqualified_name("__error_message").is_ok());

    let report = compiled.run().await.unwrap();
    let rows = |step: &str| report.sinks.iter().find(|s| s.step == step).unwrap().rows;
    assert_eq!(rows("cast_rejects"), 2);
    assert_eq!(rows("lookup_rejects"), 1);
    assert_eq!(rows("orders_table"), 5);
    assert_eq!(rows("daily_table"), 4);

    let orders = query(
        "SELECT order_id, amount, country_name, region, order_year, amount_class FROM o ORDER BY order_id",
        &[("o", out.join("orders"))],
    )
    .await;
    let expected = "\
+----------+--------+--------------+---------+------------+--------------+
| order_id | amount | country_name | region  | order_year | amount_class |
+----------+--------+--------------+---------+------------+--------------+
| 1        | 120.50 | Tunisia      | Maghreb | 2026       | large        |
| 2        | 85.00  | Morocco      | Maghreb | 2026       | small        |
| 6        | 15.75  | Tunisia      | Maghreb | 2026       | small        |
| 8        |        | Algeria      | Maghreb | 2026       | small        |
| 9        | 999.99 | Tunisia      | Maghreb | 2026       | large        |
+----------+--------+--------------+---------+------------+--------------+";
    assert_eq!(orders, expected, "\n{orders}");

    let daily = query(
        "SELECT CAST(order_date AS VARCHAR) d, region, orders, revenue FROM t ORDER BY d",
        &[("t", out.join("daily_revenue"))],
    )
    .await;
    let expected = "\
+------------+---------+--------+---------+
| d          | region  | orders | revenue |
+------------+---------+--------+---------+
| 2026-01-03 | Maghreb | 2      | 205.50  |
| 2026-01-05 | Maghreb | 1      | 15.75   |
| 2026-01-06 | Maghreb | 1      |         |
| 2026-01-07 | Maghreb | 1      | 999.99  |
+------------+---------+--------+---------+";
    assert_eq!(daily, expected, "\n{daily}");

    let cast = query(
        "SELECT order_id, __error_code, __error_message, __error_step FROM r ORDER BY order_id",
        &[("r", out.join("rejects/cast.csv"))],
    )
    .await;
    assert!(cast.contains("amount: cannot convert 'N/A' to decimal(12,2)"), "\n{cast}");
    assert!(cast.contains("order_date: cannot convert '31/02/2026' to date with format dd/MM/yyyy"), "\n{cast}");
    assert!(cast.contains("| typed "), "\n{cast}");

    let lookup =
        query("SELECT order_id, __error_message FROM r", &[("r", out.join("rejects/unknown_country.csv"))]).await;
    assert!(lookup.contains("no match in lookup for country=XX"), "\n{lookup}");

    // No staging files left behind.
    let leftovers: Vec<_> = std::fs::read_dir(&out)
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with('.'))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
}

#[tokio::test]
async fn rerun_overwrites() {
    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path().join("out");
    for _ in 0..2 {
        let c = compile(spec(), new_session(&EngineOptions::default()).unwrap(), &opts(&out)).await.unwrap();
        c.run().await.unwrap();
    }
    let n = query("SELECT count(*) AS n FROM o", &[("o", out.join("orders"))]).await;
    assert!(n.contains("| 5 "), "\n{n}");
}

#[tokio::test]
async fn unconnected_reject_fails_the_run_and_commits_nothing() {
    let mut s = spec();
    s.steps.retain(|st| st.id != "cast_rejects");
    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path().join("out");
    let c = compile(s, new_session(&EngineOptions::default()).unwrap(), &opts(&out)).await.unwrap();
    let err = c.run().await.unwrap_err().to_string();
    assert!(err.contains("step `typed` rejected"), "{err}");
    assert!(!out.join("orders").exists(), "a failed run must not publish outputs");
    let leftovers = std::fs::read_dir(&out).map(|d| d.count()).unwrap_or(0);
    assert_eq!(leftovers, 1, "only the rejects folder created for the csv sink may remain");
}

#[tokio::test]
async fn compile_errors_are_located() {
    let text = std::fs::read_to_string(example_dir().join("pipeline.yaml"))
        .unwrap()
        .replace("condition: status <> 'refunded'", "condition: statuz <> 'refunded'")
        .replace("keys: { country: code }", "keys: { country: kode }");
    let s = PipelineSpec::from_yaml(&text).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let err = compile(s, new_session(&EngineOptions::default()).unwrap(), &opts(tmp.path())).await;
    let Err(EngineError::Compile(diags)) = err else { panic!("expected compile errors") };
    let steps: Vec<_> = diags.iter().filter_map(|d| d.step.clone()).collect();
    // The filter fails; the lookup downstream is skipped, not reported twice.
    assert_eq!(steps, ["not_refunded"], "{diags:?}");
}

#[tokio::test]
async fn sink_over_a_source_is_refused() {
    // `overwrite` replaces the whole target: writing into the data folder would delete the inputs.
    let text = std::fs::read_to_string(example_dir().join("pipeline.yaml"))
        .unwrap()
        .replace(r#"path: "${out_dir}/orders" }"#, r#"path: data }"#);
    let s = PipelineSpec::from_yaml(&text).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let err = compile(s, new_session(&EngineOptions::default()).unwrap(), &opts(tmp.path())).await;
    let Err(EngineError::Compile(diags)) = err else { panic!("expected compile errors") };
    assert!(
        diags.iter().any(|d| d.step.as_deref() == Some("orders_table") && d.message.contains("raw_orders")),
        "{diags:?}"
    );
    assert!(example_dir().join("data/orders.csv").exists());
}

#[tokio::test]
async fn shared_outputs_are_computed_once() {
    // `random()` differs on every evaluation: two sinks agree only if the step ran once.
    let text = format!(
        r#"
apiVersion: datakiln.io/v1
kind: Pipeline
metadata: {{ name: shared }}
steps:
  - {{ id: src, type: source.csv, config: {{ path: {src} }} }}
  - id: noisy
    type: transform.derive
    input: src
    config: {{ columns: {{ r: random() }} }}
  - {{ id: a, type: sink.parquet, input: noisy, config: {{ path: out/a }} }}
  - {{ id: b, type: sink.parquet, input: noisy, config: {{ path: out/b }} }}
"#,
        src = example_dir().join("data/orders.csv").display()
    );
    let tmp = tempfile::tempdir().unwrap();
    let scratch = tmp.path().join("scratch");
    let opts = CompileOptions { base_dir: tmp.path().into(), scratch_dir: Some(scratch.clone()), ..Default::default() };
    let c = compile(PipelineSpec::from_yaml(&text).unwrap(), new_session(&EngineOptions::default()).unwrap(), &opts)
        .await
        .unwrap();
    c.run().await.unwrap();
    let diff = query(
        "SELECT count(*) AS n FROM a JOIN b USING (order_id, customer_id, amount) WHERE a.r <> b.r",
        &[("a", tmp.path().join("out/a")), ("b", tmp.path().join("out/b"))],
    )
    .await;
    assert!(diff.contains("| 0 "), "\n{diff}");
    let left: Vec<_> = std::fs::read_dir(&scratch).map(|d| d.flatten().collect()).unwrap_or_default();
    assert!(left.is_empty(), "run scratch not cleaned: {left:?}");
}

#[tokio::test]
async fn report_has_lineage_and_quality_counts() {
    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path().join("out");
    let c = compile(spec(), new_session(&EngineOptions::default()).unwrap(), &opts(&out)).await.unwrap();
    let report = c.run().await.unwrap();

    let sources: Vec<String> = report.sources.iter().map(|s| format!("{}={}", s.step, s.dataset)).collect();
    let data = example_dir().join("data");
    assert_eq!(
        sources,
        [
            format!("raw_orders=file:{}", data.join("orders.csv").display()),
            format!("countries=file:{}", data.join("countries.csv").display()),
        ]
    );
    let sink = |step: &str| report.sinks.iter().find(|s| s.step == step).unwrap();
    assert_eq!(
        sink("orders_table").dataset.as_ref().unwrap().to_string(),
        format!("file:{}", out.join("orders").display())
    );
    assert!(sink("cast_rejects").rejects && sink("lookup_rejects").rejects);
    assert!(!sink("orders_table").rejects && !sink("daily_table").rejects);
    assert_eq!(report.rejected_rows(), 3);
    assert_eq!(report.accepted_rows(), 9);
}

#[tokio::test]
async fn dropped_rows_are_counted() {
    let mut s = spec();
    // Drop bad casts instead of routing them: the count must still show up.
    s.steps.retain(|st| st.id != "cast_rejects");
    let typed = s.steps.iter_mut().find(|st| st.id == "typed").unwrap();
    typed.config["on_error"] = "drop".into();
    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path().join("out");
    let c = compile(s, new_session(&EngineOptions::default()).unwrap(), &opts(&out)).await.unwrap();
    let report = c.run().await.unwrap();
    assert_eq!(report.dropped.len(), 1);
    assert_eq!((report.dropped[0].step.as_str(), report.dropped[0].rows), ("typed", 2));
}

#[tokio::test]
async fn failed_expectation_commits_nothing() {
    let mut s = spec();
    let rejects = s.steps.iter_mut().find(|st| st.id == "cast_rejects").unwrap();
    rejects.expect = Some(kiln_spec::Expect { min_rows: None, max_rows: Some(1) });
    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path().join("out");
    let c = compile(s.clone(), new_session(&EngineOptions::default()).unwrap(), &opts(&out)).await.unwrap();
    let err = c.run().await.unwrap_err().to_string();
    assert!(err.contains("sink `cast_rejects` wrote 2 rows, expected at most 1"), "{err}");
    assert!(!out.join("orders").exists(), "a failed check must not publish outputs");
    assert!(!out.join("rejects/cast.csv").exists());

    // Within bounds, the run commits.
    let rejects = s.steps.iter_mut().find(|st| st.id == "cast_rejects").unwrap();
    rejects.expect = Some(kiln_spec::Expect { min_rows: Some(1), max_rows: Some(2) });
    let c = compile(s.clone(), new_session(&EngineOptions::default()).unwrap(), &opts(&out)).await.unwrap();
    c.run().await.unwrap();
    assert!(out.join("orders").exists());

    // `expect` belongs on sinks only.
    s.steps.iter_mut().find(|st| st.id == "typed").unwrap().expect = Some(kiln_spec::Expect::default());
    let Err(err) = compile(s, new_session(&EngineOptions::default()).unwrap(), &opts(&out)).await else { panic!() };
    assert!(err.to_string().contains("only applies to sink steps"), "{err}");
}
