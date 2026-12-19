use crate::{EngineError, functions};
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use std::path::PathBuf;
use std::sync::Arc;

/// Execution settings for one process.
#[derive(Debug, Clone, Default)]
pub struct EngineOptions {
    /// Parallelism. Defaults to the number of cores.
    pub target_partitions: Option<usize>,
    /// Memory budget in bytes for operators that track memory. Sort, aggregation and
    /// sort-merge join spill to `scratch_dir` when they reach their share.
    pub memory_limit: Option<usize>,
    /// Directory for spill files. Defaults to the OS temporary directory.
    pub scratch_dir: Option<PathBuf>,
    /// Rows per Arrow record batch. Defaults to 8192.
    pub batch_size: Option<usize>,
}

/// Builds a DataFusion session with Datakiln's settings and function library.
pub fn new_session(opts: &EngineOptions) -> Result<SessionContext, EngineError> {
    let mut config = SessionConfig::new().with_information_schema(true);
    if let Some(n) = opts.target_partitions {
        config = config.with_target_partitions(n.max(1));
    }
    if let Some(n) = opts.batch_size {
        config = config.with_batch_size(n.max(1));
    }
    // Parquet output: ZSTD level 3 and page statistics, readable by Spark, Trino and DuckDB.
    config = config
        .set_str("datafusion.execution.parquet.compression", "zstd(3)")
        .set_str("datafusion.execution.parquet.statistics_enabled", "page");

    let mut rt = RuntimeEnvBuilder::new();
    if let Some(limit) = opts.memory_limit {
        rt = rt.with_memory_pool(Arc::new(FairSpillPool::new(limit)));
    }
    if let Some(dir) = &opts.scratch_dir {
        std::fs::create_dir_all(dir)
            .map_err(|e| EngineError::io(format!("create scratch dir {}", dir.display()), e))?;
        rt = rt.with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Directories(vec![dir.clone()])),
        );
    }
    let ctx = SessionContext::new_with_config_rt(config, rt.build_arc()?);
    functions::register_all(&ctx);
    Ok(ctx)
}
