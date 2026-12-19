//! Kafka source and sink against a real broker.
//!
//! Runs when `DATAKILN_TEST_KAFKA_URL` is set, e.g. `kafka://127.0.0.1:9092`
//! (Kafka or Redpanda with auto-created or creatable topics).

use datafusion::arrow::util::pretty::pretty_format_batches;
use kiln_engine::{CompileOptions, EngineOptions, compile, new_session};
use kiln_spec::{Connections, PipelineSpec};
use std::path::Path;

fn url() -> Option<String> {
    std::env::var("DATAKILN_TEST_KAFKA_URL").ok()
}

async fn run(dir: &Path, spec: &str, csv: Option<&str>) -> Result<Vec<u64>, String> {
    if let Some(csv) = csv {
        std::fs::write(dir.join("in.csv"), csv).unwrap();
    }
    let conns = Connections::from_yaml("connections:\n  bus: { type: kafka, url: '${env.DATAKILN_TEST_KAFKA_URL}' }\n")
        .unwrap();
    let opts = CompileOptions {
        base_dir: dir.into(),
        connections: conns,
        state_dir: Some(dir.join("state")),
        scratch_dir: Some(dir.join("scratch")),
        ..Default::default()
    };
    let c = compile(PipelineSpec::from_yaml(spec).unwrap(), new_session(&EngineOptions::default()).unwrap(), &opts)
        .await
        .map_err(|e| e.to_string())?;
    Ok(c.run().await.map_err(|e| e.to_string())?.sinks.iter().map(|s| s.rows).collect())
}

#[tokio::test(flavor = "multi_thread")]
async fn produce_then_consume_exactly_the_new_records() {
    let Some(url) = url() else {
        eprintln!("skipped: DATAKILN_TEST_KAFKA_URL not set");
        return;
    };
    let topic = format!("dk_orders_{}", std::process::id());
    let brokers = vec![url.trim_start_matches("kafka://").to_string()];
    let client = rskafka::client::ClientBuilder::new(brokers).build().await.unwrap();
    client.controller_client().unwrap().create_topic(&topic, 3, 1, 5_000).await.unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let produce = format!(
        r#"
apiVersion: datakiln.io/v1
kind: Pipeline
metadata: {{ name: produce }}
steps:
  - {{ id: raw, type: source.csv, config: {{ path: in.csv }} }}
  - id: typed
    type: transform.cast
    input: raw
    config: {{ columns: {{ id: int64, amount: "decimal(10,2)" }} }}
  - {{ id: out, type: sink.kafka, connection: bus, input: typed, config: {{ topic: {topic}, key: id }} }}
"#
    );
    let consume = |extra: &str| {
        format!(
            r#"
apiVersion: datakiln.io/v1
kind: Pipeline
metadata: {{ name: consume }}
steps:
  - id: msgs
    type: source.kafka
    connection: bus
    config:
      topic: {topic}
      format: json
      columns: {{ id: int64, name: string, amount: "decimal(10,2)" }}
  - {{ id: out, type: sink.parquet, input: msgs, config: {{ path: lake, mode: append }} }}
{extra}"#
        )
    };

    assert_eq!(run(dir, &produce, Some("id,name,amount\n1,ann,10.50\n2,bob,20.00\n3,cid,0.01\n")).await.unwrap(), [3]);
    assert_eq!(run(dir, &consume(""), None).await.unwrap(), [3]);
    assert_eq!(run(dir, &consume(""), None).await.unwrap(), [0], "nothing new");

    // Same key again: same partition.
    assert_eq!(run(dir, &produce, Some("id,name,amount\n1,ann,11.00\n4,dan,4.00\n")).await.unwrap(), [2]);
    // A failing run does not move the offsets.
    let failing = consume(
        "  - { id: bad, type: transform.cast, input: msgs, config: { columns: { name: int64 } } }\n  - { id: o2, type: sink.csv, input: bad, config: { path: o2 } }\n",
    );
    assert!(run(dir, &failing, None).await.is_err());
    assert_eq!(run(dir, &consume(""), None).await.unwrap(), [2]);

    let ctx = new_session(&EngineOptions::default()).unwrap();
    ctx.register_parquet("t", dir.join("lake").to_str().unwrap(), Default::default()).await.unwrap();
    let q = |sql: &'static str| {
        let ctx = ctx.clone();
        async move { pretty_format_batches(&ctx.sql(sql).await.unwrap().collect().await.unwrap()).unwrap().to_string() }
    };
    let totals =
        q("SELECT count(*) AS n, sum(amount) AS total, count(DISTINCT __offset || '-' || __partition) AS uniq FROM t")
            .await;
    assert!(totals.contains("| 5 | 45.51 | 5    |"), "\n{totals}");
    let parts = q("SELECT count(DISTINCT __partition) AS p FROM t WHERE id = 1").await;
    assert!(parts.contains("| 1 "), "key 1 must stay on one partition:\n{parts}");
    let keys = q("SELECT __key FROM t WHERE name = 'dan'").await;
    assert!(keys.contains("| 4 "), "\n{keys}");
}
