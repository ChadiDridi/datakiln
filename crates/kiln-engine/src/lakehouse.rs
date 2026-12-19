//! Lakehouse: Delta Lake tables in a warehouse location.
//!
//! A table `schema.table` lives at `<warehouse>/<schema>/<table>`. Tables are ordinary Delta
//! tables (Parquet files plus a transaction log), readable by Spark, Trino, DuckDB and
//! others. Writes are ACID per table; time travel reads an earlier version.
//!
//! Delta sinks follow the run's commit protocol: during the run the input is spilled to the
//! run's scratch directory; only when every sink has finished does each Delta sink commit
//! (append, overwrite or merge) in one Delta transaction.

use crate::EngineError;
use crate::shared::{open_spill, spill};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{MemorySchemaProvider, Session};
use datafusion::common::{Column, TableReference};
use datafusion::logical_expr::Expr;
use datafusion::prelude::{DataFrame, SessionContext};
use deltalake::operations::write::SchemaMode;
use deltalake::protocol::SaveMode;
use deltalake::{DeltaTable, DeltaTableBuilder};
use futures::StreamExt;
use kiln_spec::is_valid_id;
use serde::Deserialize;
use std::path::PathBuf;
use std::sync::Arc;
use url::Url;

/// Where managed tables live: a local directory (or, later, an object store URL).
#[derive(Debug, Clone)]
pub struct Warehouse {
    root: Url,
}

fn delta_err(e: deltalake::DeltaTableError) -> EngineError {
    EngineError::Other(format!("delta: {e}"))
}

impl Warehouse {
    /// Opens a warehouse at a local directory, created if missing.
    pub fn new(location: &str) -> Result<Self, EngineError> {
        if location.contains("://") {
            return Err(EngineError::Other(format!(
                "warehouse `{location}`: only local directories are supported in this release"
            )));
        }
        std::fs::create_dir_all(location).map_err(|e| EngineError::io(format!("create warehouse {location}"), e))?;
        let abs =
            std::fs::canonicalize(location).map_err(|e| EngineError::io(format!("open warehouse {location}"), e))?;
        let root = Url::from_directory_path(&abs)
            .map_err(|_| EngineError::Other(format!("invalid warehouse path {}", abs.display())))?;
        Ok(Self { root })
    }

    pub fn root(&self) -> &Url {
        &self.root
    }

    /// Splits and checks `schema.table`.
    pub fn parse_name(name: &str) -> Result<(String, String), String> {
        let (schema, table) =
            name.split_once('.').ok_or_else(|| format!("table `{name}` must be written `schema.table`"))?;
        if !is_valid_id(schema) || !is_valid_id(table) {
            return Err(format!("invalid table name `{name}`: use lowercase letters, digits and `_`"));
        }
        Ok((schema.to_string(), table.to_string()))
    }

    pub fn table_url(&self, name: &str) -> Result<Url, String> {
        let (schema, table) = Self::parse_name(name)?;
        self.root.join(&format!("{schema}/{table}/")).map_err(|e| e.to_string())
    }

    pub fn table_path(&self, name: &str) -> Result<PathBuf, String> {
        self.table_url(name)?.to_file_path().map_err(|_| format!("table `{name}` is not on a local path"))
    }

    /// Opens a table, optionally at an earlier version or time (RFC 3339).
    pub async fn open(&self, name: &str, version: Option<i64>, as_of: Option<&str>) -> Result<DeltaTable, EngineError> {
        let url = self.table_url(name).map_err(EngineError::Other)?;
        if !self.table_path(name).map(|p| p.join("_delta_log").exists()).unwrap_or(false) {
            return Err(EngineError::Other(format!("table `{name}` does not exist")));
        }
        let mut b = DeltaTableBuilder::from_url(url).map_err(delta_err)?;
        if let Some(v) = version {
            b = b.with_version(v as _);
        }
        if let Some(ts) = as_of {
            b = b.with_datestring(ts).map_err(delta_err)?;
        }
        b.load().await.map_err(delta_err)
    }

    /// Lists `schema.table` names, sorted.
    pub fn list_tables(&self) -> Result<Vec<String>, EngineError> {
        let root = self.root.to_file_path().map_err(|_| EngineError::Other("warehouse is not local".into()))?;
        let mut out = Vec::new();
        let read =
            |p: &std::path::Path| std::fs::read_dir(p).map_err(|e| EngineError::io(format!("list {}", p.display()), e));
        for schema in read(&root)?.flatten() {
            if !schema.path().is_dir() {
                continue;
            }
            for table in read(&schema.path())?.flatten() {
                if table.path().join("_delta_log").is_dir() {
                    out.push(format!(
                        "{}.{}",
                        schema.file_name().to_string_lossy(),
                        table.file_name().to_string_lossy()
                    ));
                }
            }
        }
        out.sort();
        Ok(out)
    }

    /// Registers every table so SQL can read it as `schema.table`.
    pub async fn register_all(&self, ctx: &SessionContext) -> Result<(), EngineError> {
        let catalog = ctx.catalog("datafusion").ok_or_else(|| EngineError::Other("no default catalog".into()))?;
        for name in self.list_tables()? {
            let (schema, table) = Self::parse_name(&name).map_err(EngineError::Other)?;
            if catalog.schema(&schema).is_none() {
                catalog.register_schema(&schema, Arc::new(MemorySchemaProvider::new()))?;
            }
            let t = self.open(&name, None, None).await?;
            let provider = provider(ctx, &t).await?;
            ctx.register_table(TableReference::partial(schema, table), provider)?;
        }
        Ok(())
    }

    /// The commit history of a table, newest first, as JSON values.
    pub async fn history(&self, name: &str, limit: usize) -> Result<Vec<serde_json::Value>, EngineError> {
        let t = self.open(name, None, None).await?;
        let mut out = Vec::new();
        let mut stream = t.history(Some(limit));
        while let Some(c) = stream.next().await {
            let c = c.map_err(delta_err)?;
            out.push(serde_json::to_value(&c).unwrap_or(serde_json::Value::Null));
        }
        Ok(out)
    }

    /// Compacts small files. Returns a summary.
    pub async fn optimize(&self, name: &str) -> Result<String, EngineError> {
        let t = self.open(name, None, None).await?;
        let (_, metrics) = t.optimize().await.map_err(delta_err)?;
        Ok(format!("{metrics:?}"))
    }

    /// Deletes files no longer referenced by versions newer than `retention_hours`.
    pub async fn vacuum(&self, name: &str, retention_hours: i64) -> Result<Vec<String>, EngineError> {
        let t = self.open(name, None, None).await?;
        let (_, metrics) = t
            .vacuum()
            .with_retention_period(chrono::Duration::hours(retention_hours))
            .with_enforce_retention_duration(false)
            .await
            .map_err(delta_err)?;
        Ok(metrics.files_deleted)
    }
}

pub(crate) async fn provider(
    ctx: &SessionContext,
    t: &DeltaTable,
) -> Result<Arc<dyn datafusion::datasource::TableProvider>, EngineError> {
    t.update_datafusion_session(&ctx.state()).map_err(delta_err)?;
    Ok(t.table_provider().await?)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DeltaMode {
    #[default]
    Append,
    Overwrite,
    /// Upsert on `keys`: update matching rows, insert the others.
    Merge,
    ErrorIfExists,
}

pub(crate) struct DeltaSink {
    pub table: String,
    pub url: Url,
    pub mode: DeltaMode,
    pub keys: Vec<String>,
    pub partition_by: Vec<String>,
    /// Add new input columns to the table instead of failing.
    pub add_columns: bool,
    pub ctx: SessionContext,
    pub schema: SchemaRef,
}

impl DeltaSink {
    /// Spills the input to `staging`; nothing is visible in the table yet.
    pub async fn prepare(&self, df: DataFrame, staging: &std::path::Path) -> Result<u64, EngineError> {
        Ok(spill(df, staging, self.schema.clone()).await?)
    }

    /// Writes the staged rows to the table in one Delta commit.
    pub async fn commit(&self, staging: &std::path::Path) -> Result<(), EngineError> {
        let input = self.ctx.read_table(open_spill(staging, self.schema.clone())?)?;
        if let Ok(p) = self.url.to_file_path() {
            std::fs::create_dir_all(&p).map_err(|e| EngineError::io(format!("create {}", p.display()), e))?;
        }
        let table = DeltaTable::try_from_url(self.url.clone()).await.map_err(delta_err)?;
        table.update_datafusion_session(&self.ctx.state()).map_err(delta_err)?;
        // Our session (memory budget, scratch, settings) with Delta's planner for its
        // write and merge plan nodes.
        let state = datafusion::execution::SessionStateBuilder::new_from_existing(self.ctx.state())
            .with_query_planner(deltalake::delta_datafusion::planner::DeltaPlanner::new())
            .build();
        let session: Arc<dyn Session> = Arc::new(state);
        let exists = table.version().is_some();

        if self.mode == DeltaMode::Merge && exists {
            let source = |c: &str| Expr::Column(Column::new(Some("source"), c));
            let target = |c: &str| Expr::Column(Column::new(Some("target"), c));
            let predicate = self
                .keys
                .iter()
                .map(|k| target(k).eq(source(k)))
                .reduce(Expr::and)
                .ok_or_else(|| EngineError::Other("merge needs `keys`".into()))?;
            let columns: Vec<String> = self.schema.fields().iter().map(|f| f.name().clone()).collect();
            let updates = columns.clone();
            table
                .merge(input, predicate)
                .with_source_alias("source")
                .with_target_alias("target")
                .with_merge_schema(self.add_columns)
                .with_session_state(session)
                .when_matched_update(move |u| {
                    updates.iter().fold(u, |u, c| u.update(Column::from_name(c.clone()), source(c)))
                })
                .map_err(delta_err)?
                .when_not_matched_insert(move |i| {
                    columns.iter().fold(i, |i, c| i.set(Column::from_name(c.clone()), source(c)))
                })
                .map_err(delta_err)?
                .await
                .map_err(delta_err)?;
            return Ok(());
        }

        let save = match self.mode {
            DeltaMode::Append | DeltaMode::Merge => SaveMode::Append,
            DeltaMode::Overwrite => SaveMode::Overwrite,
            DeltaMode::ErrorIfExists => SaveMode::ErrorIfExists,
        };
        let mut w = table
            .write(Vec::new())
            .with_input_plan(input.logical_plan().clone())
            .with_save_mode(save)
            .with_session_state(session)
            .with_table_name(&self.table);
        if !self.partition_by.is_empty() {
            w = w.with_partition_columns(self.partition_by.clone());
        }
        if self.add_columns {
            w = w.with_schema_mode(if save == SaveMode::Overwrite { SchemaMode::Overwrite } else { SchemaMode::Merge });
        }
        w.await.map_err(delta_err)?;
        Ok(())
    }
}
