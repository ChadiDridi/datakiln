//! Datakiln server: `datakiln serve`.
//!
//! A REST API over the engine with a metadata store (SQLite), versioned pipelines, a run
//! queue with history and logs, cron schedules, users with roles and API tokens, encrypted
//! connection secrets, an audit log, a read-only SQL endpoint and the Studio web app.
//!
//! Pipelines submitted over the API are other people's code: file paths are confined to the
//! configured data directories, connections are defined by admins only, secrets never
//! leave the server, and SQL is read-only.

mod api;
pub mod auth;
mod crypto;
pub mod db;
mod error;
mod pg;
mod runner;
mod studio;

use crate::error::{ApiError, ApiResult};
use kiln_engine::{CompileOptions, EngineOptions, Warehouse};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

pub use api::PROTECTED as PROTECTED_ROUTES;
pub use error::ApiError as Error;

#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// Metadata, master key, state, scratch space and (by default) data and warehouse.
    pub data_dir: PathBuf,
    pub bind: SocketAddr,
    /// Directories pipelines may read and write. Default: `<data_dir>/files`.
    pub data_roots: Vec<PathBuf>,
    /// Lakehouse location. Default: `<data_dir>/warehouse`.
    pub warehouse: Option<String>,
    pub engine: EngineOptions,
    /// Runs executed at the same time by this process; 0 runs none (API and scheduler only,
    /// with `datakiln worker`s executing runs).
    pub max_concurrent_runs: usize,
    /// How long a claimed run stays owned without renewal; renewed every third of it.
    pub lease: std::time::Duration,
    /// How often the scheduler and the queue are checked.
    pub tick: std::time::Duration,
    /// Also serve the PostgreSQL wire protocol (read-only SQL for BI tools) here.
    pub pg_bind: Option<SocketAddr>,
}

impl ServerConfig {
    pub fn new(data_dir: PathBuf) -> Self {
        Self {
            data_dir,
            bind: SocketAddr::from(([127, 0, 0, 1], 7070)),
            data_roots: Vec::new(),
            warehouse: None,
            engine: EngineOptions::default(),
            max_concurrent_runs: 2,
            lease: std::time::Duration::from_secs(30),
            tick: std::time::Duration::from_secs(1),
            pg_bind: None,
        }
    }
}

/// Server state shared by handlers and background tasks.
pub struct Inner {
    pub(crate) config: ServerConfig,
    pub(crate) db: db::Db,
    pub(crate) vault: crypto::Vault,
    pub(crate) warehouse: Warehouse,
    pub(crate) data_roots: Vec<PathBuf>,
    /// Wakes the executor when a run is queued.
    pub(crate) wake: tokio::sync::Notify,
    /// Identifies this process in `runs.claimed_by`.
    pub(crate) instance: String,
}

#[derive(Clone)]
pub struct AppState(Arc<Inner>);

impl std::ops::Deref for AppState {
    type Target = Inner;
    fn deref(&self) -> &Inner {
        &self.0
    }
}

impl AppState {
    /// Opens (or creates) the data directory, the metadata store and the master key.
    pub fn open(config: ServerConfig) -> ApiResult<Self> {
        let d = &config.data_dir;
        for sub in ["", "files", "state", "scratch"] {
            std::fs::create_dir_all(d.join(sub)).map_err(ApiError::internal)?;
        }
        let data_roots = if config.data_roots.is_empty() { vec![d.join("files")] } else { config.data_roots.clone() };
        let data_roots = data_roots
            .into_iter()
            .map(|r| std::fs::create_dir_all(&r).and_then(|_| r.canonicalize()).map_err(ApiError::internal))
            .collect::<ApiResult<Vec<_>>>()?;
        let wh = config.warehouse.clone().unwrap_or_else(|| d.join("warehouse").display().to_string());
        let warehouse = Warehouse::new(&wh).map_err(ApiError::internal)?;
        let db = db::Db::open(&d.join("datakiln.db"))?;
        let vault = crypto::Vault::load(d)?;
        let instance = format!("{}-{}", std::process::id(), auth::random_string(4));
        let state = AppState(Arc::new(Inner {
            config,
            db,
            vault,
            warehouse,
            data_roots,
            wake: tokio::sync::Notify::new(),
            instance,
        }));
        auth::bootstrap_admin(&state)?;
        runner::recover(&state)?;
        Ok(state)
    }

    /// Engine options for pipelines run or previewed by the server.
    pub(crate) fn compile_options(&self, params: Vec<(String, String)>, share: bool) -> ApiResult<CompileOptions> {
        Ok(CompileOptions {
            base_dir: self.data_roots[0].clone(),
            params,
            share,
            scratch_dir: Some(self.config.data_dir.join("scratch")),
            warehouse: Some(self.warehouse.clone()),
            connections: self.connections()?,
            state_dir: Some(self.config.data_dir.join("state")),
            data_roots: self.data_roots.clone(),
            ..Default::default()
        })
    }

    pub(crate) fn engine_options(&self) -> EngineOptions {
        let mut e = self.config.engine.clone();
        e.scratch_dir.get_or_insert_with(|| self.config.data_dir.join("scratch"));
        e
    }

    /// Connections with their secrets filled in, for the engine only.
    fn connections(&self) -> ApiResult<kiln_spec::Connections> {
        let (conns, secrets) = self.db.with(|c| {
            let mut stmt = c.prepare("SELECT name, kind, url FROM connections ORDER BY name")?;
            let conns = stmt
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut stmt = c.prepare("SELECT name, nonce, ciphertext FROM secrets")?;
            let secrets = stmt
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Vec<u8>>(1)?, r.get::<_, Vec<u8>>(2)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok((conns, secrets))
        })?;
        let mut all = kiln_spec::Connections::default();
        for (name, kind, url) in conns {
            all.connections.insert(
                name,
                kiln_spec::ConnectionSpec { kind, url, options: Default::default(), resolved: false, error: None },
            );
        }
        Ok(all.with_secrets(|k| {
            secrets.iter().find(|(n, _, _)| n == k).and_then(|(n, nonce, ct)| self.vault.decrypt(n, nonce, ct))
        }))
    }
}

/// The HTTP application: `/api/...` and the Studio.
pub fn router(state: AppState) -> axum::Router {
    api::routes(state.clone())
        .fallback(studio::serve)
        .layer(axum::middleware::map_response(security_headers))
        .with_state(state)
}

async fn security_headers(mut res: axum::response::Response) -> axum::response::Response {
    use axum::http::HeaderValue;
    let h = res.headers_mut();
    h.insert("x-content-type-options", HeaderValue::from_static("nosniff"));
    h.insert("x-frame-options", HeaderValue::from_static("DENY"));
    h.insert("referrer-policy", HeaderValue::from_static("no-referrer"));
    h.insert(
        "content-security-policy",
        HeaderValue::from_static(
            "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'",
        ),
    );
    res
}

/// Runs the server until the process is stopped.
pub async fn serve(config: ServerConfig) -> Result<(), Box<dyn std::error::Error>> {
    let bind = config.bind;
    let state = AppState::open(config).map_err(|e| e.message)?;
    runner::start(state.clone());
    if let Some(pg) = state.config.pg_bind {
        if !pg.ip().is_loopback() {
            eprintln!("warning: the postgres endpoint on {pg} receives passwords in clear; put TLS in front of it");
        }
        let st = state.clone();
        tokio::spawn(async move {
            if let Err(e) = pg::serve(st, pg).await {
                eprintln!("postgres endpoint stopped: {e}");
            }
        });
    }
    let listener = tokio::net::TcpListener::bind(bind).await?;
    eprintln!("datakiln server listening on http://{bind}");
    if !bind.ip().is_loopback() {
        eprintln!("warning: listening on {bind}, reachable from other machines; put TLS in front of it");
    }
    axum::serve(listener, router(state)).await?;
    Ok(())
}

/// Serves the PostgreSQL wire endpoint (for tests; `serve` starts it from the config).
pub async fn serve_postgres(state: AppState, addr: SocketAddr) -> std::io::Result<()> {
    pg::serve(state, addr).await
}

/// Starts the run executor and the scheduler (for tests that drive the router directly).
pub fn start_background(state: &AppState) {
    runner::start(state.clone());
}

/// Starts only the run executor (for tests of several processes sharing a data directory).
pub fn start_worker(state: &AppState) {
    runner::start_worker(state.clone());
}

/// `datakiln worker`: executes queued runs of a data directory shared with `datakiln serve`
/// on the same host, until the process is stopped.
pub async fn work(config: ServerConfig) -> Result<(), Box<dyn std::error::Error>> {
    let state = AppState::open(config).map_err(|e| e.message)?;
    eprintln!(
        "datakiln worker {} executing up to {} run(s) from {}",
        state.instance,
        state.config.max_concurrent_runs,
        state.config.data_dir.display()
    );
    runner::start_worker(state);
    tokio::signal::ctrl_c().await?;
    Ok(())
}
