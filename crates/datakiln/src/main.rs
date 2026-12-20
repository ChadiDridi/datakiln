//! `datakiln` command-line interface.

mod datagen;

use anyhow::{Context, Result, anyhow, bail};
use clap::{Args, Parser, Subcommand};
use kiln_engine::{CompileOptions, Compiled, EngineOptions, Warehouse, compile, new_session};
use kiln_spec::{PipelineSpec, PortRef};
use std::path::{Path, PathBuf};
use std::time::Instant;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser)]
#[command(name = "datakiln", version, about = "Low-code data pipelines on a vectorized Rust engine")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Check a pipeline spec and show the schema of every port.
    Validate {
        spec: PathBuf,
        #[command(flatten)]
        params: ParamArgs,
        #[command(flatten)]
        warehouse: WarehouseArg,
        /// Print schemas as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Run a pipeline on this machine.
    Run {
        spec: PathBuf,
        #[command(flatten)]
        params: ParamArgs,
        #[command(flatten)]
        warehouse: WarehouseArg,
        #[command(flatten)]
        engine: EngineArgs,
        /// Print the run report as JSON.
        #[arg(long)]
        json: bool,
        /// Recompute outputs read by several steps once per reader instead of computing them
        /// once and spilling them to the scratch directory (less disk, more CPU).
        #[arg(long)]
        no_share: bool,
    },
    /// Show the first rows on a port (`step` or `step.port`; a sink shows its input).
    Preview {
        spec: PathBuf,
        port: String,
        #[arg(long, default_value_t = 20)]
        limit: usize,
        #[command(flatten)]
        params: ParamArgs,
        #[command(flatten)]
        warehouse: WarehouseArg,
        #[command(flatten)]
        engine: EngineArgs,
    },
    /// Run a SQL query over Parquet, CSV or JSON files.
    Sql {
        query: String,
        /// Register a table: `name=path` (file or directory; format from the extension,
        /// Parquet for directories).
        #[arg(short, long = "table", value_name = "NAME=PATH")]
        tables: Vec<String>,
        /// Also expose every lakehouse table as `schema.table`.
        #[command(flatten)]
        warehouse: WarehouseArg,
        /// Spread the query over these query workers: `http://host:port,...`. Every worker
        /// must see the table paths. Token from DATAKILN_CLUSTER_TOKEN.
        #[arg(long, env = "DATAKILN_WORKERS")]
        workers: Option<String>,
        /// With --workers: input bytes per scan task (default 16 MiB). Smaller spreads small
        /// inputs over more workers.
        #[arg(long, requires = "workers")]
        bytes_per_task: Option<usize>,
        #[command(flatten)]
        engine: EngineArgs,
    },
    /// Serve a query worker for distributed `sql --workers`.
    QueryWorker {
        /// Address to listen on. Anything but loopback requires DATAKILN_CLUSTER_TOKEN.
        #[arg(long, default_value = "127.0.0.1:7100")]
        bind: std::net::SocketAddr,
    },
    /// List the step types.
    Steps,
    /// Manage lakehouse tables.
    Table {
        #[command(flatten)]
        warehouse: WarehouseArg,
        #[command(subcommand)]
        action: TableCommand,
    },
    /// Start the server: REST API, run queue, schedules, users and the Studio.
    Serve {
        /// Metadata, master key, state and default data locations.
        #[arg(long, env = "DATAKILN_DATA_DIR", default_value = "datakiln-data")]
        data_dir: PathBuf,
        /// Address to listen on. Keep the loopback default unless a TLS proxy is in front.
        #[arg(long, env = "DATAKILN_BIND", default_value = "127.0.0.1:7070")]
        bind: std::net::SocketAddr,
        /// Directory pipelines may read and write. Repeatable. Default: <data-dir>/files.
        #[arg(long = "data-root", value_name = "DIR")]
        data_roots: Vec<PathBuf>,
        /// Lakehouse location (directory or s3://bucket/prefix). Default: <data-dir>/warehouse.
        #[arg(long, env = "DATAKILN_WAREHOUSE")]
        warehouse: Option<String>,
        /// Runs executed at the same time by this process; 0 leaves runs to `datakiln worker`s.
        #[arg(long, default_value_t = 2)]
        max_runs: usize,
        /// Also serve read-only SQL over the PostgreSQL protocol here (e.g. 127.0.0.1:5433).
        #[arg(long, env = "DATAKILN_PG_BIND")]
        pg_bind: Option<std::net::SocketAddr>,
        #[command(flatten)]
        engine: EngineArgs,
    },
    /// Execute queued runs of a server's data directory (same host as `datakiln serve`).
    Worker {
        #[arg(long, env = "DATAKILN_DATA_DIR", default_value = "datakiln-data")]
        data_dir: PathBuf,
        /// Same as the server's.
        #[arg(long = "data-root", value_name = "DIR")]
        data_roots: Vec<PathBuf>,
        /// Same as the server's.
        #[arg(long, env = "DATAKILN_WAREHOUSE")]
        warehouse: Option<String>,
        /// Runs executed at the same time by this worker.
        #[arg(long, default_value_t = 2)]
        max_runs: usize,
        #[command(flatten)]
        engine: EngineArgs,
    },
    /// Generate a synthetic orders CSV for tests and benchmarks.
    GenOrders {
        #[arg(long)]
        rows: u64,
        #[arg(long)]
        out: PathBuf,
        /// Fraction of rows with an unparsable date or amount.
        #[arg(long, default_value_t = 0.001)]
        bad_ratio: f64,
        #[arg(long, default_value_t = 42)]
        seed: u64,
        /// Id of the first order, to generate one data set in several files.
        #[arg(long, default_value_t = 1)]
        first_id: u64,
    },
}

#[derive(Args, Clone)]
struct WarehouseArg {
    /// Lakehouse directory holding Delta tables as <schema>/<table>.
    #[arg(long, env = "DATAKILN_WAREHOUSE")]
    warehouse: Option<PathBuf>,
}

impl WarehouseArg {
    fn open(&self) -> Result<Option<Warehouse>> {
        self.warehouse.as_ref().map(|w| Warehouse::new(&w.to_string_lossy())).transpose().map_err(Into::into)
    }
    fn require(&self) -> Result<Warehouse> {
        self.open()?.ok_or_else(|| anyhow!("pass --warehouse <dir> or set DATAKILN_WAREHOUSE"))
    }
}

#[derive(Subcommand)]
enum TableCommand {
    /// List tables.
    List,
    /// Show a table's commit history, newest first.
    History {
        table: String,
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
    /// Compact small files.
    Optimize { table: String },
    /// Delete data files no longer referenced by recent versions.
    Vacuum {
        table: String,
        #[arg(long, default_value_t = 168)]
        retention_hours: i64,
    },
}

#[derive(Args)]
struct ParamArgs {
    /// Pipeline parameter, `name=value`. Repeatable.
    #[arg(short = 'p', long = "param", value_name = "NAME=VALUE")]
    params: Vec<String>,
    /// Connections file (YAML) for database steps; secrets as `${env.NAME}`.
    #[arg(long, env = "DATAKILN_CONNECTIONS", value_name = "FILE")]
    connections: Option<PathBuf>,
    /// Where incremental sources keep watermarks [default: `.datakiln/state` next to the spec].
    #[arg(long, env = "DATAKILN_STATE_DIR", value_name = "DIR")]
    state_dir: Option<PathBuf>,
}

impl ParamArgs {
    fn connections(&self) -> Result<kiln_spec::Connections> {
        match &self.connections {
            None => Ok(Default::default()),
            Some(p) => {
                let text = std::fs::read_to_string(p).with_context(|| format!("read {}", p.display()))?;
                kiln_spec::Connections::from_yaml(&text).map_err(|e| anyhow!("{}: {e}", p.display()))
            }
        }
    }
}

#[derive(Args)]
struct EngineArgs {
    /// Parallelism (default: number of cores).
    #[arg(long)]
    partitions: Option<usize>,
    /// Memory budget for sorts, aggregations and joins, e.g. `4G` or `512M`.
    #[arg(long)]
    memory_limit: Option<String>,
    /// Directory for spill files.
    #[arg(long)]
    scratch_dir: Option<PathBuf>,
}

impl EngineArgs {
    fn options(&self) -> Result<EngineOptions> {
        Ok(EngineOptions {
            target_partitions: self.partitions,
            memory_limit: self.memory_limit.as_deref().map(parse_size).transpose()?,
            scratch_dir: self.scratch_dir.clone(),
            batch_size: None,
        })
    }
}

fn parse_size(s: &str) -> Result<usize> {
    let s = s.trim();
    let (num, mult) = match s.chars().last().map(|c| c.to_ascii_uppercase()) {
        Some('K') => (&s[..s.len() - 1], 1usize << 10),
        Some('M') => (&s[..s.len() - 1], 1 << 20),
        Some('G') => (&s[..s.len() - 1], 1 << 30),
        _ => (s, 1),
    };
    let n: f64 = num.trim().parse().with_context(|| format!("invalid size `{s}`"))?;
    Ok((n * mult as f64) as usize)
}

fn parse_kv(items: &[String], what: &str) -> Result<Vec<(String, String)>> {
    items
        .iter()
        .map(|s| {
            s.split_once('=')
                .map(|(k, v)| (k.trim().to_string(), v.to_string()))
                .ok_or_else(|| anyhow!("{what} `{s}` must look like name=value"))
        })
        .collect()
}

async fn load(
    spec_path: &Path,
    params: &ParamArgs,
    wh: &WarehouseArg,
    engine: &EngineOptions,
    share: bool,
) -> Result<Compiled> {
    let text = std::fs::read_to_string(spec_path).with_context(|| format!("read {}", spec_path.display()))?;
    let spec = PipelineSpec::from_yaml(&text)?;
    let base_dir =
        spec_path.parent().map(Path::to_path_buf).filter(|p| !p.as_os_str().is_empty()).unwrap_or_else(|| ".".into());
    let opts = CompileOptions {
        params: parse_kv(&params.params, "parameter")?,
        share,
        scratch_dir: engine.scratch_dir.clone(),
        warehouse: wh.open()?,
        connections: params.connections()?,
        state_dir: Some(params.state_dir.clone().unwrap_or_else(|| base_dir.join(".datakiln").join("state"))),
        base_dir,
        ..Default::default()
    };
    let compiled = compile(spec, new_session(engine)?, &opts).await?;
    for w in &compiled.warnings {
        eprintln!("warning: {w}");
    }
    Ok(compiled)
}

#[tokio::main]
async fn main() {
    if let Err(e) = real_main().await {
        eprintln!("error: {e:#}");
        std::process::exit(1);
    }
}

async fn real_main() -> Result<()> {
    match Cli::parse().command {
        Command::Serve { data_dir, bind, data_roots, warehouse, max_runs, pg_bind, engine } => {
            let mut cfg = kiln_server::ServerConfig::new(data_dir);
            cfg.bind = bind;
            cfg.data_roots = data_roots;
            cfg.warehouse = warehouse;
            cfg.max_concurrent_runs = max_runs;
            cfg.pg_bind = pg_bind;
            cfg.engine = engine.options()?;
            kiln_server::serve(cfg).await.map_err(|e| anyhow!("{e}"))?;
        }
        Command::Worker { data_dir, data_roots, warehouse, max_runs, engine } => {
            if max_runs == 0 {
                bail!("--max-runs must be at least 1 for a worker");
            }
            let mut cfg = kiln_server::ServerConfig::new(data_dir);
            cfg.data_roots = data_roots;
            cfg.warehouse = warehouse;
            cfg.max_concurrent_runs = max_runs;
            cfg.engine = engine.options()?;
            kiln_server::work(cfg).await.map_err(|e| anyhow!("{e}"))?;
        }
        Command::Validate { spec, params, warehouse, json } => {
            let c = load(&spec, &params, &warehouse, &EngineOptions::default(), false).await?;
            let schemas = c.schemas();
            if json {
                let v: Vec<_> = schemas
                    .iter()
                    .map(|(p, cols)| serde_json::json!({ "port": p.to_string(), "columns": cols }))
                    .collect();
                println!("{}", serde_json::to_string_pretty(&v)?);
            } else {
                println!(
                    "pipeline `{}` is valid: {} steps, sinks: {}",
                    c.spec.metadata.name,
                    c.spec.steps.len(),
                    c.sink_steps().join(", ")
                );
                for (p, cols) in schemas {
                    println!("\n{p}");
                    for col in cols {
                        println!("  {:<28} {}{}", col.name, col.data_type, if col.nullable { "" } else { " not null" });
                    }
                }
            }
        }
        Command::Run { spec, params, warehouse, engine, json, no_share } => {
            let start = Instant::now();
            let c = load(&spec, &params, &warehouse, &engine.options()?, !no_share).await?;
            let report = c.run().await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                let secs = start.elapsed().as_secs_f64();
                println!("run {} of `{}` succeeded in {:.2}s", report.run_id, report.pipeline, secs);
                for s in &report.sinks {
                    println!("  {:<24} {:>14} rows  {:>8.2}s  {}", s.step, s.rows, s.millis as f64 / 1000.0, s.target);
                }
            }
        }
        Command::Preview { spec, port, limit, params, warehouse, engine } => {
            let c = load(&spec, &params, &warehouse, &engine.options()?, false).await?;
            let r = PortRef::parse(&port).map_err(|e| anyhow!(e))?;
            let df = match c.port(&r) {
                Some(df) => df.clone(),
                None if r.port == "out" => c.sink_input(&r.step).cloned().ok_or_else(|| anyhow!("no port `{port}`"))?,
                None => bail!("no port `{port}`"),
            };
            df.show_limit(limit).await?;
        }
        Command::Sql { query, tables, warehouse, workers, bytes_per_task, engine } => {
            let local = new_session(&engine.options()?)?;
            let ctx = match &workers {
                Some(w) => {
                    if warehouse.open()?.is_some() {
                        bail!("--workers works on files (-t name=path); lakehouse tables run locally only");
                    }
                    let mut cluster =
                        kiln_dist::Cluster::parse(w, cluster_token()).map_err(|e| anyhow!("--workers: {e}"))?;
                    cluster.bytes_per_partition = bytes_per_task;
                    kiln_dist::session(&cluster, local.copied_config())?
                }
                None => local,
            };
            if workers.is_none()
                && let Some(wh) = warehouse.open()?
            {
                wh.register_all(&ctx).await?;
            }
            for (name, path) in parse_kv(&tables, "table")? {
                // Workers resolve paths themselves: pass them absolute.
                let path = if workers.is_some() {
                    std::fs::canonicalize(&path)
                        .with_context(|| format!("table `{name}`: {path}"))?
                        .display()
                        .to_string()
                } else {
                    path
                };
                register(&ctx, &name, &path).await?;
            }
            let start = Instant::now();
            let df = ctx.sql(&query).await?;
            if workers.is_some() {
                let plan = df.create_physical_plan().await?;
                match kiln_dist::distribution(&plan) {
                    Some((stages, tasks)) => eprintln!("distributed: {stages} stage(s), {tasks} task(s)"),
                    None => eprintln!("not distributed: the input is too small to split (see --bytes-per-task)"),
                }
                let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?;
                println!("{}", datafusion::arrow::util::pretty::pretty_format_batches(&batches)?);
            } else {
                df.show().await?;
            }
            eprintln!("{:.3}s", start.elapsed().as_secs_f64());
        }
        Command::Table { warehouse, action } => {
            let wh = warehouse.require()?;
            match action {
                TableCommand::List => {
                    for t in wh.list_tables().await? {
                        println!("{t}");
                    }
                }
                TableCommand::History { table, limit } => {
                    for c in wh.history(&table, limit).await? {
                        println!("{c}");
                    }
                }
                TableCommand::Optimize { table } => println!("{}", wh.optimize(&table).await?),
                TableCommand::Vacuum { table, retention_hours } => {
                    let files = wh.vacuum(&table, retention_hours).await?;
                    println!("deleted {} file(s)", files.len());
                }
            }
        }
        Command::QueryWorker { bind } => {
            let token = cluster_token();
            if token.is_none() && !bind.ip().is_loopback() {
                bail!("a query worker on {bind} runs any plan it is sent: set DATAKILN_CLUSTER_TOKEN");
            }
            eprintln!("datakiln query worker listening on {bind}");
            kiln_dist::run_worker(bind, token).await.map_err(|e| anyhow!("{e}"))?;
        }
        Command::Steps => {
            for (t, d) in kiln_engine::step_types() {
                println!("{t:<22} {d}");
            }
        }
        Command::GenOrders { rows, out, bad_ratio, seed, first_id } => {
            if first_id == 0 {
                bail!("--first-id starts at 1");
            }
            let start = Instant::now();
            datagen::orders(&out, rows, bad_ratio, seed, first_id)?;
            eprintln!("wrote {rows} rows to {} in {:.2}s", out.display(), start.elapsed().as_secs_f64());
        }
    }
    Ok(())
}

fn cluster_token() -> Option<String> {
    std::env::var("DATAKILN_CLUSTER_TOKEN").ok().filter(|t| !t.is_empty())
}

async fn register(ctx: &datafusion::prelude::SessionContext, name: &str, path: &str) -> Result<()> {
    use datafusion::prelude::{CsvReadOptions, JsonReadOptions, ParquetReadOptions};
    let p = Path::new(path);
    let ext = if p.is_dir() {
        "parquet".to_string()
    } else {
        p.extension().map(|e| e.to_string_lossy().to_lowercase()).unwrap_or_default()
    };
    let dot = format!(".{ext}");
    match ext.as_str() {
        "parquet" => ctx.register_parquet(name, path, ParquetReadOptions::default().file_extension(&dot)).await?,
        "csv" => ctx.register_csv(name, path, CsvReadOptions::new().file_extension(&dot)).await?,
        "json" | "ndjson" => ctx.register_json(name, path, JsonReadOptions::default().file_extension(&dot)).await?,
        _ => bail!("cannot tell the format of `{path}`: use a .parquet, .csv or .json file, or a Parquet directory"),
    }
    Ok(())
}
