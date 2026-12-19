//! Two query workers on localhost run one aggregate together; results match a local run.

use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::prelude::*;
use kiln_dist::{Cluster, WorkerStats, serve_worker, session};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

async fn start_worker(token: &str) -> (url::Url, Arc<WorkerStats>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = url::Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let stats = Arc::new(WorkerStats::default());
    let (token, s) = (Some(token.to_string()), stats.clone());
    tokio::spawn(async move { serve_worker(listener, token, s).await.unwrap() });
    (url, stats)
}

const QUERY: &str = "SELECT k, count(*) AS n, sum(v) AS s, avg(v) AS a FROM t GROUP BY k ORDER BY k";

async fn run(ctx: &SessionContext) -> String {
    let batches = ctx.sql(QUERY).await.unwrap().collect().await.unwrap();
    pretty_format_batches(&batches).unwrap().to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_query_on_two_workers_matches_local() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let local = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(8));
    local
        .sql("SELECT value % 97 AS k, value AS v FROM generate_series(1, 2000000)")
        .await
        .unwrap()
        .repartition(Partitioning::RoundRobinBatch(8))
        .unwrap()
        .write_parquet(dir.to_str().unwrap(), DataFrameWriteOptions::new(), None)
        .await
        .unwrap();
    let dir = format!("{}/", dir.display());
    local.register_parquet("t", &dir, ParquetReadOptions::default()).await.unwrap();
    let expected = run(&local).await;

    let (w1, s1) = start_worker("cluster-test-token").await;
    let (w2, s2) = start_worker("cluster-test-token").await;
    let cluster = Cluster {
        workers: vec![w1.clone(), w2.clone()],
        token: Some("cluster-test-token".into()),
        bytes_per_partition: Some(1),
    };
    let dist = session(&cluster, SessionConfig::new().with_target_partitions(4)).unwrap();
    dist.register_parquet("t", &dir, ParquetReadOptions::default()).await.unwrap();
    let physical = dist.sql(QUERY).await.unwrap().create_physical_plan().await.unwrap();
    let plan = datafusion_distributed::display_plan_ascii(physical.as_ref(), false);
    assert!(plan.contains("NetworkShuffleExec"), "the plan should shuffle between workers:\n{plan}");

    let got = run(&dist).await;
    assert_eq!(got, expected);
    let (r1, r2) = (s1.requests.load(Relaxed), s2.requests.load(Relaxed));
    assert!(r1 > 0 && r2 > 0, "both workers served the query: {r1} and {r2} requests");

    // A wrong token is refused by the workers.
    let bad = Cluster { token: Some("wrong".into()), ..cluster };
    let ctx = session(&bad, SessionConfig::new().with_target_partitions(4)).unwrap();
    ctx.register_parquet("t", &dir, ParquetReadOptions::default()).await.unwrap();
    let err = ctx.sql(QUERY).await.unwrap().collect().await.unwrap_err().to_string();
    assert!(err.contains("bad cluster token"), "{err}");
    assert!(s1.refused.load(Relaxed) + s2.refused.load(Relaxed) > 0);
}
