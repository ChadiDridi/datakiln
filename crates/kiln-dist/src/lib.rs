//! Distributed SQL: one query spread across several machines.
//!
//! A **query worker** (`datakiln query-worker`) is a gRPC server that executes stages of
//! query plans. Any `datakiln` process given the worker addresses plans a query, splits it
//! into stages at shuffles, and streams Arrow data between workers. Built on
//! [datafusion-distributed](https://github.com/datafusion-contrib/datafusion-distributed).
//!
//! Workers read the data themselves, so every worker must see the same paths (a shared
//! filesystem or object storage). A worker executes any plan it is sent, including file
//! scans of any path it can read: protect it with a shared token (`DATAKILN_CLUSTER_TOKEN`)
//! and keep it on a private network. Traffic is not encrypted.

use datafusion::error::DataFusionError;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_distributed::{DistributedExt, SessionStateBuilderExt, Worker, WorkerQueryContext, WorkerResolver};
use http::{HeaderMap, HeaderValue};
use std::net::SocketAddr;
use url::Url;

/// The workers of a cluster and the token they expect.
#[derive(Clone)]
pub struct Cluster {
    pub workers: Vec<Url>,
    pub token: Option<String>,
    /// Bytes of input per scan task: smaller splits a scan over more tasks (and workers).
    /// `None` keeps the library default.
    pub bytes_per_partition: Option<usize>,
}

/// Counters of a query worker.
#[derive(Debug, Default)]
pub struct WorkerStats {
    /// Authenticated requests served.
    pub requests: std::sync::atomic::AtomicU64,
    /// Requests refused for a missing or wrong token.
    pub refused: std::sync::atomic::AtomicU64,
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cluster")
            .field("workers", &self.workers)
            .field("token", &self.token.as_ref().map(|_| "***"))
            .finish()
    }
}

impl Cluster {
    /// Parses `http://host:port,http://host:port`.
    pub fn parse(workers: &str, token: Option<String>) -> Result<Self, String> {
        let workers = workers
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| Url::parse(s).map_err(|e| format!("worker address `{s}`: {e}")))
            .collect::<Result<Vec<_>, _>>()?;
        if workers.is_empty() {
            return Err("no worker addresses".into());
        }
        Ok(Self { workers, token, bytes_per_partition: None })
    }
}

#[derive(Clone)]
struct Static(Vec<Url>);

impl WorkerResolver for Static {
    fn get_urls(&self) -> Result<Vec<Url>, DataFusionError> {
        Ok(self.0.clone())
    }
}

fn auth_headers(token: &Option<String>) -> Result<HeaderMap, DataFusionError> {
    let mut h = HeaderMap::new();
    if let Some(t) = token {
        let v = HeaderValue::from_str(&format!("Bearer {t}"))
            .map_err(|_| DataFusionError::Configuration("the cluster token has invalid characters".into()))?;
        h.insert(http::header::AUTHORIZATION, v);
    }
    Ok(h)
}

/// A session whose queries run on the cluster's workers, with Datakiln's functions.
pub fn session(cluster: &Cluster, config: SessionConfig) -> Result<SessionContext, DataFusionError> {
    let mut b = SessionStateBuilder::new()
        .with_default_features()
        .with_config(config)
        .with_distributed_planner()
        .with_distributed_worker_resolver(Static(cluster.workers.clone()))
        .with_distributed_passthrough_headers(auth_headers(&cluster.token)?)?;
    if let Some(n) = cluster.bytes_per_partition {
        b = b.with_distributed_file_scan_config_bytes_per_partition(n)?;
    }
    let state = b.build();
    let ctx = SessionContext::from(state);
    kiln_engine::functions::register_all(&ctx);
    Ok(ctx)
}

/// Constant-time comparison, so the token cannot be guessed byte by byte from timings.
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Serves a query worker on `listener` until the future is dropped.
pub async fn serve_worker(
    listener: tokio::net::TcpListener,
    token: Option<String>,
    stats: std::sync::Arc<WorkerStats>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use std::sync::atomic::Ordering::Relaxed;
    let forward = token.clone();
    let worker = Worker::from_session_builder(move |ctx: WorkerQueryContext| {
        let headers = auth_headers(&forward);
        async move {
            // Workers call other workers during shuffles: they present the same token.
            let state = ctx.builder.with_distributed_passthrough_headers(headers?)?.build();
            let ctx = SessionContext::from(state);
            kiln_engine::functions::register_all(&ctx);
            Ok(ctx.state())
        }
    });
    let expected = token.map(|t| format!("Bearer {t}"));
    let check = move |req: tonic::Request<()>| -> Result<tonic::Request<()>, tonic::Status> {
        let ok = match &expected {
            None => true,
            Some(e) => {
                same(req.metadata().get("authorization").map(|v| v.as_bytes()).unwrap_or_default(), e.as_bytes())
            }
        };
        if ok {
            stats.requests.fetch_add(1, Relaxed);
            Ok(req)
        } else {
            stats.refused.fetch_add(1, Relaxed);
            Err(tonic::Status::unauthenticated("bad cluster token"))
        }
    };
    let svc = tonic::service::interceptor::InterceptedService::new(worker.into_worker_server(), check);
    tonic::transport::Server::builder()
        .add_service(svc)
        .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
        .await?;
    Ok(())
}

/// Binds `addr` and serves a query worker there.
pub async fn run_worker(
    addr: SocketAddr,
    token: Option<String>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    serve_worker(listener, token, Default::default()).await
}

/// How a physical plan will run: `Some((stages, tasks))` when it is spread over workers,
/// `None` when it runs on this machine only (for example, an input too small to split).
pub fn distribution(plan: &std::sync::Arc<dyn datafusion::physical_plan::ExecutionPlan>) -> Option<(usize, usize)> {
    if !plan.is::<datafusion_distributed::DistributedExec>() {
        return None;
    }
    let text = datafusion_distributed::display_plan_ascii(plan.as_ref(), false);
    let mut stages = 0;
    let mut tasks = 0;
    for line in text.lines().filter(|l| l.contains("── tasks=")) {
        stages += 1;
        tasks += line
            .split("tasks=")
            .nth(1)
            .and_then(|t| t.split(',').next())
            .and_then(|n| n.trim().parse::<usize>().ok())
            .unwrap_or(0);
    }
    Some((stages, tasks))
}
