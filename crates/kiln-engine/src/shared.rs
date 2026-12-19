//! Shared subplans: a step output read by several consumers is computed once per run.
//!
//! DataFusion plans are trees, so a port feeding two branches would otherwise be computed
//! once per branch: wasteful, and wrong for sources that change between reads (databases)
//! or for non-deterministic steps. A [`SharedTable`] wraps such a port. The first consumer
//! to be planned runs the subplan once, writing each partition to an Arrow IPC file in the
//! run's scratch directory; every consumer (including the first) then reads those files.
//! Memory stays bounded: batches stream to disk as they are produced.

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::ipc::CompressionType;
use datafusion::arrow::ipc::writer::{FileWriter, IpcWriteOptions};
use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result, exec_err};
use datafusion::datasource::file_format::arrow::ArrowFormat;
use datafusion::datasource::listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{DataFrame, SessionContext};
use futures::StreamExt;
use std::io::BufWriter;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::OnceCell;

/// Creates shared tables under one run's scratch directory.
pub(crate) struct SharedFactory {
    pub dir: PathBuf,
    counter: AtomicUsize,
}

impl SharedFactory {
    pub fn new(dir: PathBuf) -> Self {
        Self { dir, counter: AtomicUsize::new(0) }
    }

    /// Wraps `df` so that it is computed at most once, however many plans read it.
    pub fn wrap(&self, ctx: &SessionContext, name: &str, df: DataFrame) -> Result<DataFrame> {
        let n = self.counter.fetch_add(1, Ordering::Relaxed);
        let schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
        let table = SharedTable {
            name: name.to_string(),
            df,
            schema,
            dir: self.dir.join(format!("shared-{n}")),
            table: OnceCell::new(),
        };
        ctx.read_table(Arc::new(table))
    }
}

pub(crate) struct SharedTable {
    name: String,
    df: DataFrame,
    schema: SchemaRef,
    dir: PathBuf,
    table: OnceCell<std::result::Result<Arc<ListingTable>, String>>,
}

impl std::fmt::Debug for SharedTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedTable").field("name", &self.name).field("dir", &self.dir).finish()
    }
}

impl SharedTable {
    async fn materialize(&self) -> Result<Arc<ListingTable>> {
        std::fs::create_dir_all(&self.dir)?;
        let streams = self.df.clone().execute_stream_partitioned().await?;
        let mut tasks = Vec::with_capacity(streams.len());
        for (i, mut stream) in streams.into_iter().enumerate() {
            let path = self.dir.join(format!("part-{i:04}.arrow"));
            let schema = self.schema.clone();
            tasks.push(tokio::spawn(async move {
                let file = std::fs::File::create(&path)?;
                let opts = IpcWriteOptions::default().try_with_compression(Some(CompressionType::LZ4_FRAME))?;
                let mut writer =
                    FileWriter::try_new_with_options(BufWriter::with_capacity(1 << 20, file), &schema, opts)?;
                while let Some(batch) = stream.next().await {
                    let batch = batch?;
                    // Physical batches may differ from the logical schema in field
                    // metadata or nullability only; rebuild them on the declared schema.
                    let batch = datafusion::arrow::record_batch::RecordBatch::try_new(
                        schema.clone(),
                        batch.columns().to_vec(),
                    )?;
                    writer.write(&batch)?;
                }
                writer.finish()?;
                Ok::<_, DataFusionError>(())
            }));
        }
        for t in tasks {
            t.await.map_err(|e| DataFusionError::External(Box::new(e)))??;
        }
        let url = ListingTableUrl::parse(format!("{}/", self.dir.display()))?;
        let options = ListingOptions::new(Arc::new(ArrowFormat)).with_file_extension(".arrow");
        let config = ListingTableConfig::new(url).with_listing_options(options).with_schema(self.schema.clone());
        Ok(Arc::new(ListingTable::try_new(config)?))
    }
}

#[async_trait::async_trait]
impl TableProvider for SharedTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let table = self.table.get_or_init(|| async { self.materialize().await.map_err(|e| e.to_string()) }).await;
        match table {
            Ok(t) => t.scan(state, projection, filters, limit).await,
            Err(e) => exec_err!("computing shared output `{}` failed: {e}", self.name),
        }
    }
}
