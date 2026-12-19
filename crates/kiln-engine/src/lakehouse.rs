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

/// Where managed tables live: a local directory or an S3 location (`s3://bucket/prefix`).
///
/// S3 credentials and endpoint come from the usual environment variables
/// (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, `AWS_ENDPOINT_URL`; for
/// MinIO over plain HTTP also `AWS_ALLOW_HTTP=true`). Commit safety with several writers
/// to one table relies on deltalake's S3 log store; only single-writer use is tested.
#[derive(Debug, Clone)]
pub struct Warehouse {
    root: Url,
}

fn delta_err(e: deltalake::DeltaTableError) -> EngineError {
    EngineError::Other(format!("delta: {e}"))
}

impl Warehouse {
    /// Opens a warehouse at a local directory (created if missing) or an `s3://` URL.
    pub fn new(location: &str) -> Result<Self, EngineError> {
        if let Some((scheme, _)) = location.split_once("://") {
            if scheme != "s3" && scheme != "s3a" {
                return Err(EngineError::Other(format!(
                    "warehouse `{location}`: use a local directory or s3://bucket/prefix"
                )));
            }
            static S3: std::sync::Once = std::sync::Once::new();
            S3.call_once(|| deltalake::aws::register_handlers(None));
            let root = Url::parse(&format!("{}/", location.trim_end_matches('/')))
                .map_err(|e| EngineError::Other(format!("warehouse `{location}`: {e}")))?;
            return Ok(Self { root });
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

    pub fn is_local(&self) -> bool {
        self.root.scheme() == "file"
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
        let missing = || EngineError::Other(format!("table `{name}` does not exist"));
        if self.is_local() && !self.table_path(name).map(|p| p.join("_delta_log").exists()).unwrap_or(false) {
            return Err(missing());
        }
        let mut b = DeltaTableBuilder::from_url(url).map_err(delta_err)?;
        if let Some(v) = version {
            b = b.with_version(v as _);
        }
        if let Some(ts) = as_of {
            b = b.with_datestring(ts).map_err(delta_err)?;
        }
        b.load().await.map_err(|e| match e {
            deltalake::DeltaTableError::NotATable(_) => missing(),
            e => delta_err(e),
        })
    }

    /// Lists `schema.table` names, sorted.
    pub async fn list_tables(&self) -> Result<Vec<String>, EngineError> {
        if !self.is_local() {
            return self.list_remote().await;
        }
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

    async fn list_remote(&self) -> Result<Vec<String>, EngineError> {
        use deltalake::{ObjectStore, Path};
        let store = DeltaTableBuilder::from_url(self.root.clone())
            .map_err(delta_err)?
            .build_storage()
            .map_err(delta_err)?
            .object_store(None);
        let list = |p: Option<Path>| {
            let store = store.clone();
            async move {
                store
                    .list_with_delimiter(p.as_ref())
                    .await
                    .map_err(|e| EngineError::Other(format!("list warehouse: {e}")))
            }
        };
        let mut out = Vec::new();
        for schema in list(None).await?.common_prefixes {
            let Some(s) = schema.filename().map(str::to_string) else { continue };
            for table in list(Some(schema.clone())).await?.common_prefixes {
                let Some(t) = table.filename().map(str::to_string) else { continue };
                let log = list(Some(table.clone().join("_delta_log"))).await?;
                if !log.objects.is_empty() && Self::parse_name(&format!("{s}.{t}")).is_ok() {
                    out.push(format!("{s}.{t}"));
                }
            }
        }
        out.sort();
        Ok(out)
    }

    /// Registers every table so SQL can read it as `schema.table`.
    pub async fn register_all(&self, ctx: &SessionContext) -> Result<(), EngineError> {
        let catalog = ctx.catalog("datafusion").ok_or_else(|| EngineError::Other("no default catalog".into()))?;
        for name in self.list_tables().await? {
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

/// A DataFusion table for a Delta table, scanned with `ctx`'s settings.
pub async fn table_provider(
    ctx: &SessionContext,
    t: &DeltaTable,
) -> Result<Arc<dyn datafusion::datasource::TableProvider>, EngineError> {
    provider(ctx, t).await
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
    /// Slowly changing dimension, type 2: a changed row closes the current version
    /// (`valid_to`, `is_current = false`) and adds a new one; history is kept.
    Scd2,
}

/// Columns added by `mode: scd2`.
pub(crate) const SCD2_COLUMNS: [&str; 3] = ["valid_from", "valid_to", "is_current"];

pub(crate) struct DeltaSink {
    pub table: String,
    pub url: Url,
    pub mode: DeltaMode,
    pub keys: Vec<String>,
    pub partition_by: Vec<String>,
    /// Add new input columns to the table instead of failing.
    pub add_columns: bool,
    /// scd2: columns whose change creates a new version (default: all but the keys).
    pub track: Vec<String>,
    /// scd2: the input is a full snapshot; current rows whose key is absent get closed.
    pub close_missing: bool,
    /// merge: input rows matching this SQL condition delete the target row.
    pub delete_when: Option<String>,
    pub ctx: SessionContext,
}

#[async_trait::async_trait]
impl crate::sink::StagedSink for DeltaSink {
    /// Writes the staged rows to the table in one Delta commit.
    async fn commit(&self, input: DataFrame) -> Result<(), EngineError> {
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

        if self.mode == DeltaMode::Scd2 {
            return self.scd2(table, input, session, exists).await;
        }

        // Merge: columns named `__...` (change metadata such as `__op`) drive the merge but
        // are not written to the table.
        let (input, delete_when) = if self.mode == DeltaMode::Merge {
            let delete_when = match &self.delete_when {
                Some(text) => Some(input.parse_sql_expr(text)?),
                None => None,
            };
            let mut input = input;
            if !exists && let Some(d) = &delete_when {
                input = input.filter(datafusion::logical_expr::not(d.clone().is_true()))?;
            }
            (input, delete_when)
        } else {
            (input, None)
        };
        let written: Vec<String> = input
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .filter(|c| self.mode != DeltaMode::Merge || !c.starts_with("__"))
            .collect();

        if self.mode == DeltaMode::Merge && exists {
            let source = |c: &str| Expr::Column(Column::new(Some("source"), c));
            let target = |c: &str| Expr::Column(Column::new(Some("target"), c));
            let predicate = self
                .keys
                .iter()
                .map(|k| target(k).eq(source(k)))
                .reduce(Expr::and)
                .ok_or_else(|| EngineError::Other("merge needs `keys`".into()))?;
            // The condition is written over input columns; in the merge they are `source.*`.
            let delete_when = delete_when
                .map(|d| {
                    use datafusion::common::tree_node::{Transformed, TreeNode};
                    d.transform(|e| {
                        Ok(match e {
                            Expr::Column(c) => Transformed::yes(source(&c.name)),
                            e => Transformed::no(e),
                        })
                    })
                    .map(|t| t.data)
                })
                .transpose()?;
            let columns = written.clone();
            let updates = written.clone();
            let mut merge = table
                .merge(input, predicate)
                .with_source_alias("source")
                .with_target_alias("target")
                .with_merge_schema(self.add_columns)
                .with_session_state(session);
            if let Some(d) = &delete_when {
                let d = d.clone();
                merge = merge.when_matched_delete(|x| x.predicate(d.is_true())).map_err(delta_err)?;
            }
            let not_deleted = delete_when.clone().map(|d| datafusion::logical_expr::not(d.is_true()));
            merge = merge
                .when_matched_update(|u| {
                    updates.iter().fold(u, |u, c| u.update(Column::from_name(c.clone()), source(c)))
                })
                .map_err(delta_err)?
                .when_not_matched_insert(|i| {
                    let i = columns.iter().fold(i, |i, c| i.set(Column::from_name(c.clone()), source(c)));
                    match not_deleted {
                        Some(p) => i.predicate(p),
                        None => i,
                    }
                })
                .map_err(delta_err)?;
            merge.await.map_err(delta_err)?;
            return Ok(());
        }
        let input = if self.mode == DeltaMode::Merge {
            input.select_columns(&written.iter().map(String::as_str).collect::<Vec<_>>())?
        } else {
            input
        };

        let save = match self.mode {
            DeltaMode::Append | DeltaMode::Merge | DeltaMode::Scd2 => SaveMode::Append,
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

impl DeltaSink {
    /// SCD type 2 in one Delta merge. The source is the input twice: once keyed by the
    /// business keys (to close changed current rows) and once, for changed rows only, with
    /// null merge keys (so they never match and are inserted as new versions).
    async fn scd2(
        &self,
        table: DeltaTable,
        input: DataFrame,
        session: Arc<dyn Session>,
        exists: bool,
    ) -> Result<(), EngineError> {
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::{JoinType, Operator, binary_expr, cast, col, ident, lit};
        let ts_type = datafusion::arrow::datatypes::DataType::Timestamp(
            datafusion::arrow::datatypes::TimeUnit::Microsecond,
            Some("UTC".into()),
        );
        let now =
            lit(ScalarValue::TimestampMicrosecond(Some(chrono::Utc::now().timestamp_micros()), Some("UTC".into())));
        let no_end = cast(lit(ScalarValue::Null), ts_type.clone());
        let columns: Vec<String> = input.schema().fields().iter().map(|f| f.name().clone()).collect();

        if !exists {
            let first = input
                .with_column("valid_from", now.clone())?
                .with_column("valid_to", no_end)?
                .with_column("is_current", lit(true))?;
            table
                .write(Vec::new())
                .with_input_plan(first.logical_plan().clone())
                .with_save_mode(SaveMode::Append)
                .with_session_state(session)
                .with_table_name(&self.table)
                .await
                .map_err(delta_err)?;
            return Ok(());
        }

        let track: Vec<String> = if self.track.is_empty() {
            columns.iter().filter(|c| !self.keys.contains(c)).cloned().collect()
        } else {
            self.track.clone()
        };
        let mk = |k: &str| format!("__dk_mk_{k}");
        let tk = |k: &str| format!("__dk_t_{k}");

        // Current target rows, renamed so they can be joined to the input.
        let provider = provider(&self.ctx, &table).await?;
        let current = self
            .ctx
            .read_table(provider)?
            .filter(col("is_current").eq(lit(true)))?
            .select(self.keys.iter().chain(&track).map(|c| ident(c).alias(tk(c))).collect::<Vec<_>>())?;
        let distinct = |a: Expr, b: Expr| binary_expr(a, Operator::IsDistinctFrom, b);
        let changed_vs = |prefix: &dyn Fn(&str) -> Expr| {
            track.iter().map(|c| distinct(prefix(c), ident(c))).reduce(Expr::or).unwrap_or(lit(false))
        };
        let key_types: Vec<_> = self
            .keys
            .iter()
            .map(|k| input.schema().field_with_unqualified_name(k).map(|f| f.data_type().clone()))
            .collect::<Result<_, _>>()?;

        let left_keys: Vec<&str> = self.keys.iter().map(String::as_str).collect();
        let right_keys: Vec<String> = self.keys.iter().map(|k| tk(k)).collect();
        let right_refs: Vec<&str> = right_keys.iter().map(String::as_str).collect();
        let new_versions = input
            .clone()
            .join(current, JoinType::Inner, &left_keys, &right_refs, None)?
            .filter(changed_vs(&|c| ident(tk(c))))?
            .select(
                columns
                    .iter()
                    .map(ident)
                    .chain(
                        self.keys
                            .iter()
                            .zip(&key_types)
                            .map(|(k, t)| cast(lit(ScalarValue::Null), t.clone()).alias(mk(k))),
                    )
                    .collect::<Vec<_>>(),
            )?;
        let keyed = input.select(
            columns.iter().map(ident).chain(self.keys.iter().map(|k| ident(k).alias(mk(k)))).collect::<Vec<_>>(),
        )?;
        let staged = keyed.union(new_versions)?;

        let source = |c: &str| Expr::Column(Column::new(Some("source"), c));
        let target = |c: &str| Expr::Column(Column::new(Some("target"), c));
        let on =
            self.keys.iter().map(|k| target(k).eq(source(&mk(k)))).fold(target("is_current").eq(lit(true)), Expr::and);
        let changed = track.iter().map(|c| distinct(target(c), source(c))).reduce(Expr::or).unwrap_or(lit(false));
        let inserts = columns.clone();
        let mut merge = table
            .merge(staged, on)
            .with_source_alias("source")
            .with_target_alias("target")
            .with_session_state(session)
            .when_matched_update(|u| {
                u.predicate(changed).update("is_current", lit(false)).update("valid_to", now.clone())
            })
            .map_err(delta_err)?
            .when_not_matched_insert(|i| {
                inserts
                    .iter()
                    .fold(i, |i, c| i.set(Column::from_name(c.clone()), source(c)))
                    .set("valid_from", now.clone())
                    .set("valid_to", cast(lit(ScalarValue::Null), ts_type.clone()))
                    .set("is_current", lit(true))
            })
            .map_err(delta_err)?;
        if self.close_missing {
            merge = merge
                .when_not_matched_by_source_update(|u| {
                    u.predicate(target("is_current").eq(lit(true)))
                        .update("is_current", lit(false))
                        .update("valid_to", now.clone())
                })
                .map_err(delta_err)?;
        }
        merge.await.map_err(delta_err)?;
        Ok(())
    }
}
