//! PostgreSQL source and sink.
//!
//! Source: the schema comes from preparing the query (no rows read). Rows are streamed with
//! `COPY (SELECT ...) TO STDOUT (FORMAT binary)` and decoded straight into Arrow builders.
//! The columns a plan needs and its row limit are pushed into the SQL. With `partition`,
//! the query is split into ranges of an integer column read over parallel connections.
//!
//! Sink: staged like every external sink; at commit, one transaction creates the table if
//! needed, loads the rows with `COPY ... FROM STDIN (FORMAT csv)` and applies the mode
//! (append, overwrite, or merge with `INSERT ... ON CONFLICT`).

use crate::EngineError;
use bytes::Bytes;
use datafusion::arrow::array::{
    ArrayBuilder, ArrayRef, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder,
    Float64Builder, Int16Builder, Int32Builder, Int64Builder, StringBuilder, Time64MicrosecondBuilder,
    TimestampMicrosecondBuilder,
};
use datafusion::arrow::csv::WriterBuilder;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result as DfResult};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::prelude::DataFrame;
use futures::{SinkExt, StreamExt};
use std::sync::Arc;
use tokio_postgres::binary_copy::BinaryCopyOutStream;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, NoTls};

const BATCH_ROWS: usize = 8192;
const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

fn pg_err(e: tokio_postgres::Error) -> EngineError {
    // tokio-postgres errors never include the connection string.
    let detail = e.as_db_error().map(|d| format!(": {}", d.message())).unwrap_or_default();
    EngineError::Other(format!("postgres: {e}{detail}"))
}

pub(crate) async fn connect(url: &str) -> Result<Client, EngineError> {
    let (client, conn) = tokio::time::timeout(CONNECT_TIMEOUT, tokio_postgres::connect(url, NoTls))
        .await
        .map_err(|_| EngineError::Other(format!("postgres: no connection within {CONNECT_TIMEOUT:?}")))?
        .map_err(pg_err)?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(client)
}

/// Quotes an identifier, or a dotted `schema.table` name.
pub(crate) fn quote_ident(name: &str) -> String {
    name.split('.').map(|p| format!("\"{}\"", p.replace('"', "\"\""))).collect::<Vec<_>>().join(".")
}

pub(crate) fn quote_literal(v: &str) -> String {
    format!("'{}'", v.replace('\'', "''"))
}

/// How a Postgres column is read: natively, or cast to text in the query.
#[derive(Debug, Clone)]
struct PgColumn {
    name: String,
    pg: Type,
    arrow: DataType,
}

fn arrow_type(t: &Type, numeric: Option<(u8, i8)>) -> Option<DataType> {
    Some(match *t {
        Type::BOOL => DataType::Boolean,
        Type::INT2 => DataType::Int16,
        Type::INT4 => DataType::Int32,
        Type::INT8 => DataType::Int64,
        Type::FLOAT4 => DataType::Float32,
        Type::FLOAT8 => DataType::Float64,
        Type::NUMERIC => {
            let (p, s) = numeric.unwrap_or((38, 10));
            DataType::Decimal128(p, s)
        }
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME => DataType::Utf8,
        Type::DATE => DataType::Date32,
        Type::TIME => DataType::Time64(TimeUnit::Microsecond),
        Type::TIMESTAMP => DataType::Timestamp(TimeUnit::Microsecond, None),
        Type::TIMESTAMPTZ => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        Type::BYTEA => DataType::Binary,
        _ => return None,
    })
}

/// A Postgres query exposed as a DataFusion table.
pub(crate) struct PgTable {
    url: Arc<String>,
    /// The base query; projections, ranges and limits wrap it.
    base: String,
    columns: Vec<PgColumn>,
    schema: SchemaRef,
    /// One extra `WHERE` condition per partition (empty: one unpartitioned read).
    ranges: Vec<String>,
}

#[derive(serde::Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub(crate) struct Partitioning {
    /// An integer column; its range is split evenly.
    pub column: String,
    pub count: usize,
}

impl PgTable {
    /// Discovers the schema of `base` (a `SELECT`), without reading rows.
    pub async fn open(
        url: String,
        base: String,
        table: Option<&str>,
        partition: Option<Partitioning>,
    ) -> Result<Self, EngineError> {
        let client = connect(&url).await?;
        let stmt = client.prepare(&format!("SELECT * FROM ({base}) AS q LIMIT 0")).await.map_err(pg_err)?;
        // Declared precision and scale of numeric columns, when reading a table.
        let mut numeric = std::collections::HashMap::new();
        if let Some(t) = table {
            let (schema, name) = t.split_once('.').unwrap_or(("public", t));
            let rows = client
                .query(
                    "SELECT column_name::text, numeric_precision::int4, numeric_scale::int4 FROM information_schema.columns \
                     WHERE table_schema = $1 AND table_name = $2 AND data_type = 'numeric'",
                    &[&schema, &name],
                )
                .await
                .map_err(pg_err)?;
            for r in rows {
                let (c, p, s): (String, Option<i32>, Option<i32>) = (r.get(0), r.get(1), r.get(2));
                if let (Some(p), Some(s)) = (p, s)
                    && p <= 38
                {
                    numeric.insert(c, (p as u8, s as i8));
                }
            }
        }
        let columns: Vec<PgColumn> = stmt
            .columns()
            .iter()
            .map(|c| {
                let arrow = arrow_type(c.type_(), numeric.get(c.name()).copied());
                PgColumn {
                    name: c.name().to_string(),
                    pg: if arrow.is_some() { c.type_().clone() } else { Type::TEXT },
                    arrow: arrow.unwrap_or(DataType::Utf8),
                }
            })
            .collect();
        let schema = Arc::new(Schema::new(
            columns.iter().map(|c| Field::new(&c.name, c.arrow.clone(), true)).collect::<Vec<_>>(),
        ));
        let mut ranges = Vec::new();
        if let Some(p) = partition {
            if !columns.iter().any(|c| c.name == p.column && matches!(c.pg, Type::INT2 | Type::INT4 | Type::INT8)) {
                return Err(EngineError::Other(format!("partition column `{}` must be an integer column", p.column)));
            }
            let col = quote_ident(&p.column);
            let row = client
                .query_one(&format!("SELECT min({col})::int8, max({col})::int8 FROM ({base}) AS q"), &[])
                .await
                .map_err(pg_err)?;
            let (min, max): (Option<i64>, Option<i64>) = (row.get(0), row.get(1));
            if let (Some(min), Some(max)) = (min, max) {
                // Boundaries split [min, max]; the first range is open below and the last open
                // above, so rows outside the bounds read at compile time are not lost.
                let n = p.count.max(1) as i128;
                let span = max as i128 - min as i128 + 1;
                let mut bounds: Vec<i64> = (1..n).map(|i| (min as i128 + span * i / n) as i64).collect();
                bounds.dedup();
                bounds.retain(|b| *b > min);
                let mut lo: Option<i64> = None;
                for hi in bounds.iter().map(|b| Some(*b)).chain([None]) {
                    ranges.push(match (lo, hi) {
                        (None, None) => "TRUE".to_string(),
                        (None, Some(h)) => format!("{col} < {h}"),
                        (Some(l), Some(h)) => format!("{col} >= {l} AND {col} < {h}"),
                        (Some(l), None) => format!("{col} >= {l}"),
                    });
                    lo = hi;
                }
                // Rows where the column is null belong to the first range.
                if let Some(first) = ranges.first_mut() {
                    *first = format!("({first} OR {col} IS NULL)");
                }
            }
        }
        Ok(Self { url: Arc::new(url), base, columns, schema, ranges })
    }
}

// Manual `Debug`: the URL may hold a password and plans are printed in errors and logs.
impl std::fmt::Debug for PgTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgTable").field("base", &self.base).field("ranges", &self.ranges).finish_non_exhaustive()
    }
}

impl std::fmt::Debug for PgPartition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgPartition").field("sql", &self.sql).finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl TableProvider for PgTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let idx: Vec<usize> = projection.cloned().unwrap_or_else(|| (0..self.columns.len()).collect());
        let cols: Vec<PgColumn> = idx.iter().map(|&i| self.columns[i].clone()).collect();
        let schema = Arc::new(self.schema.project(&idx)?);
        let select = if cols.is_empty() {
            "1".to_string()
        } else {
            cols.iter()
                .map(|c| {
                    let q = quote_ident(&c.name);
                    if c.pg == Type::TEXT { format!("{q}::text") } else { q }
                })
                .collect::<Vec<_>>()
                .join(", ")
        };
        let limit_sql = limit.map(|l| format!(" LIMIT {l}")).unwrap_or_default();
        let wheres: Vec<Option<&String>> =
            if self.ranges.is_empty() || limit.is_some() { vec![None] } else { self.ranges.iter().map(Some).collect() };
        let partitions: Vec<Arc<dyn PartitionStream>> = wheres
            .into_iter()
            .map(|w| {
                let filter = w.map(|w| format!(" WHERE {w}")).unwrap_or_default();
                let sql = format!(
                    "COPY (SELECT {select} FROM ({}) AS q{filter}{limit_sql}) TO STDOUT (FORMAT binary)",
                    self.base
                );
                Arc::new(PgPartition { url: self.url.clone(), sql, columns: cols.clone(), schema: schema.clone() })
                    as Arc<dyn PartitionStream>
            })
            .collect();
        Ok(Arc::new(StreamingTableExec::try_new(schema, partitions, None, Vec::new(), false, limit)?))
    }
}

struct PgPartition {
    url: Arc<String>,
    sql: String,
    columns: Vec<PgColumn>,
    schema: SchemaRef,
}

impl PartitionStream for PgPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let (mut tx, rx) = futures::channel::mpsc::channel::<DfResult<RecordBatch>>(2);
        let (url, sql, columns, schema) =
            (self.url.clone(), self.sql.clone(), self.columns.clone(), self.schema.clone());
        tokio::spawn(async move {
            if let Err(e) = copy_out(&url, &sql, &columns, &schema, &mut tx).await {
                let _ = tx.send(Err(DataFusionError::External(Box::new(e)))).await;
            }
        });
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), rx))
    }
}

async fn copy_out(
    url: &str,
    sql: &str,
    columns: &[PgColumn],
    schema: &SchemaRef,
    tx: &mut futures::channel::mpsc::Sender<DfResult<RecordBatch>>,
) -> Result<(), EngineError> {
    let client = connect(url).await?;
    // With no columns projected (e.g. `count(*)`), the query selects a constant `1`.
    let types: Vec<Type> =
        if columns.is_empty() { vec![Type::INT4] } else { columns.iter().map(|c| c.pg.clone()).collect() };
    let stream = client.copy_out(sql).await.map_err(pg_err)?;
    let rows = BinaryCopyOutStream::new(stream, &types);
    futures::pin_mut!(rows);
    let mut builders = new_builders(columns);
    let mut n = 0;
    while let Some(row) = rows.next().await {
        let row = row.map_err(pg_err)?;
        for (i, c) in columns.iter().enumerate() {
            append(&mut builders[i], c, &row, i)?;
        }
        n += 1;
        if n == BATCH_ROWS {
            if tx.send(Ok(finish(schema, &mut builders, n)?)).await.is_err() {
                return Ok(()); // consumer stopped (limit reached or cancelled)
            }
            n = 0;
        }
    }
    if n > 0 {
        let _ = tx.send(Ok(finish(schema, &mut builders, n)?)).await;
    }
    Ok(())
}

fn new_builders(columns: &[PgColumn]) -> Vec<Box<dyn ArrayBuilder>> {
    columns
        .iter()
        .map(|c| -> Box<dyn ArrayBuilder> {
            match &c.arrow {
                DataType::Boolean => Box::new(BooleanBuilder::new()),
                DataType::Int16 => Box::new(Int16Builder::new()),
                DataType::Int32 => Box::new(Int32Builder::new()),
                DataType::Int64 => Box::new(Int64Builder::new()),
                DataType::Float32 => Box::new(Float32Builder::new()),
                DataType::Float64 => Box::new(Float64Builder::new()),
                DataType::Decimal128(p, s) => {
                    Box::new(Decimal128Builder::new().with_precision_and_scale(*p, *s).expect("valid"))
                }
                DataType::Date32 => Box::new(Date32Builder::new()),
                DataType::Time64(_) => Box::new(Time64MicrosecondBuilder::new()),
                DataType::Timestamp(_, tz) => {
                    Box::new(TimestampMicrosecondBuilder::new().with_timezone_opt(tz.clone()))
                }
                DataType::Binary => Box::new(BinaryBuilder::new()),
                _ => Box::new(StringBuilder::new()),
            }
        })
        .collect()
}

fn downcast<T: 'static>(b: &mut Box<dyn ArrayBuilder>) -> &mut T {
    b.as_any_mut().downcast_mut::<T>().expect("builder type matches column type")
}

fn append(
    b: &mut Box<dyn ArrayBuilder>,
    c: &PgColumn,
    row: &tokio_postgres::binary_copy::BinaryCopyOutRow,
    i: usize,
) -> Result<(), EngineError> {
    let bad = |e: tokio_postgres::Error| EngineError::Other(format!("postgres column `{}`: {e}", c.name));
    const EPOCH_DAYS_FROM_CE: i32 = 719_163;
    match &c.arrow {
        DataType::Boolean => downcast::<BooleanBuilder>(b).append_option(row.try_get::<Option<bool>>(i).map_err(bad)?),
        DataType::Int16 => downcast::<Int16Builder>(b).append_option(row.try_get::<Option<i16>>(i).map_err(bad)?),
        DataType::Int32 => downcast::<Int32Builder>(b).append_option(row.try_get::<Option<i32>>(i).map_err(bad)?),
        DataType::Int64 => downcast::<Int64Builder>(b).append_option(row.try_get::<Option<i64>>(i).map_err(bad)?),
        DataType::Float32 => downcast::<Float32Builder>(b).append_option(row.try_get::<Option<f32>>(i).map_err(bad)?),
        DataType::Float64 => downcast::<Float64Builder>(b).append_option(row.try_get::<Option<f64>>(i).map_err(bad)?),
        DataType::Decimal128(p, s) => {
            let v = match row.try_get::<Option<RawNumeric>>(i).map_err(bad)? {
                None => None,
                Some(RawNumeric(raw)) => Some(
                    numeric_to_i128(&raw, *p, *s)
                        .map_err(|e| EngineError::Other(format!("postgres column `{}`: {e}", c.name)))?,
                ),
            };
            downcast::<Decimal128Builder>(b).append_option(v)
        }
        DataType::Date32 => downcast::<Date32Builder>(b).append_option(
            row.try_get::<Option<chrono::NaiveDate>>(i)
                .map_err(bad)?
                .map(|d| chrono::Datelike::num_days_from_ce(&d) - EPOCH_DAYS_FROM_CE),
        ),
        DataType::Time64(_) => downcast::<Time64MicrosecondBuilder>(b).append_option(
            row.try_get::<Option<chrono::NaiveTime>>(i).map_err(bad)?.map(|t| {
                (chrono::Timelike::num_seconds_from_midnight(&t) as i64) * 1_000_000
                    + (chrono::Timelike::nanosecond(&t) as i64) / 1000
            }),
        ),
        DataType::Timestamp(_, None) => downcast::<TimestampMicrosecondBuilder>(b).append_option(
            row.try_get::<Option<chrono::NaiveDateTime>>(i).map_err(bad)?.map(|t| t.and_utc().timestamp_micros()),
        ),
        DataType::Timestamp(_, Some(_)) => downcast::<TimestampMicrosecondBuilder>(b).append_option(
            row.try_get::<Option<chrono::DateTime<chrono::Utc>>>(i).map_err(bad)?.map(|t| t.timestamp_micros()),
        ),
        DataType::Binary => downcast::<BinaryBuilder>(b).append_option(row.try_get::<Option<&[u8]>>(i).map_err(bad)?),
        _ => downcast::<StringBuilder>(b).append_option(row.try_get::<Option<&str>>(i).map_err(bad)?),
    }
    Ok(())
}

/// The binary wire form of a `numeric` value.
struct RawNumeric(Vec<u8>);

impl<'a> tokio_postgres::types::FromSql<'a> for RawNumeric {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(RawNumeric(raw.to_vec()))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::NUMERIC
    }
}

/// Converts a binary `numeric` to the unscaled integer of `decimal(precision, scale)`.
/// Exact or an error: never rounds, never wraps.
pub(crate) fn numeric_to_i128(raw: &[u8], precision: u8, scale: i8) -> Result<i128, String> {
    let word = |i: usize| -> Result<u16, String> {
        raw.get(i..i + 2).map(|b| u16::from_be_bytes([b[0], b[1]])).ok_or_else(|| "malformed numeric".to_string())
    };
    let (ndigits, weight, sign) = (word(0)? as usize, word(2)? as i16 as i32, word(4)?);
    match sign {
        0x0000 | 0x4000 => {}
        0xC000 => return Err("NaN does not fit a decimal".into()),
        _ => return Err("infinity does not fit a decimal".into()),
    }
    let too_big = || format!("value does not fit decimal({precision}, {scale})");
    let mut acc: i128 = 0;
    for i in 0..ndigits {
        let d = word(8 + 2 * i)? as i128;
        // This base-10000 digit is worth d * 10^(4 * (weight - i)); at our scale, times 10^scale.
        let e = 4 * (weight - i as i32) + scale as i32;
        let part = if e >= 0 {
            10i128.checked_pow(e as u32).and_then(|m| d.checked_mul(m)).ok_or_else(too_big)?
        } else {
            let div = 10i128.checked_pow((-e) as u32).unwrap_or(i128::MAX);
            if d % div != 0 {
                return Err(format!("value has more than {scale} decimal places; cast it in the query"));
            }
            d / div
        };
        acc = acc.checked_add(part).ok_or_else(too_big)?;
    }
    if acc >= 10i128.pow(precision as u32) {
        return Err(too_big());
    }
    Ok(if sign == 0x4000 { -acc } else { acc })
}

fn finish(schema: &SchemaRef, builders: &mut [Box<dyn ArrayBuilder>], rows: usize) -> DfResult<RecordBatch> {
    let arrays: Vec<ArrayRef> = builders.iter_mut().map(|b| b.finish()).collect();
    let opts = datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(schema.clone(), arrays, &opts)?)
}

// ---------------------------------------------------------------- sink

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PgMode {
    #[default]
    Append,
    /// Empty the table, then load, in one transaction.
    Overwrite,
    /// Upsert on `keys` (needs a unique constraint on them; created with the table).
    Merge,
}

pub(crate) struct PgSink {
    pub url: String,
    pub table: String,
    pub mode: PgMode,
    pub keys: Vec<String>,
    pub create_table: bool,
}

fn pg_type(t: &DataType) -> String {
    match t {
        DataType::Boolean => "boolean".into(),
        DataType::Int8 | DataType::Int16 => "smallint".into(),
        DataType::Int32 => "integer".into(),
        DataType::Int64 => "bigint".into(),
        DataType::Float32 => "real".into(),
        DataType::Float64 => "double precision".into(),
        DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => format!("numeric({p}, {s})"),
        DataType::Date32 | DataType::Date64 => "date".into(),
        DataType::Time64(_) | DataType::Time32(_) => "time".into(),
        DataType::Timestamp(_, None) => "timestamp".into(),
        DataType::Timestamp(_, Some(_)) => "timestamptz".into(),
        _ => "text".into(),
    }
}

#[async_trait::async_trait]
impl crate::sink::StagedSink for PgSink {
    async fn commit(&self, input: DataFrame) -> Result<(), EngineError> {
        let schema = Arc::new(input.schema().as_arrow().clone());
        let cols: Vec<String> = schema.fields().iter().map(|f| quote_ident(f.name())).collect();
        let table = quote_ident(&self.table);
        let mut client = connect(&self.url).await?;
        let tx = client.transaction().await.map_err(pg_err)?;
        if self.create_table {
            let mut defs: Vec<String> = schema
                .fields()
                .iter()
                .map(|f| format!("{} {}", quote_ident(f.name()), pg_type(f.data_type())))
                .collect();
            if !self.keys.is_empty() {
                defs.push(format!(
                    "PRIMARY KEY ({})",
                    self.keys.iter().map(|k| quote_ident(k)).collect::<Vec<_>>().join(", ")
                ));
            }
            tx.batch_execute(&format!("CREATE TABLE IF NOT EXISTS {table} ({})", defs.join(", ")))
                .await
                .map_err(pg_err)?;
        }
        let target = match self.mode {
            PgMode::Merge => {
                tx.batch_execute(&format!(
                    "CREATE TEMP TABLE dk_stage ON COMMIT DROP AS SELECT {} FROM {table} WHERE false",
                    cols.join(", ")
                ))
                .await
                .map_err(pg_err)?;
                "dk_stage".to_string()
            }
            PgMode::Overwrite => {
                tx.batch_execute(&format!("TRUNCATE {table}")).await.map_err(pg_err)?;
                table.clone()
            }
            PgMode::Append => table.clone(),
        };
        let copy = format!("COPY {target} ({}) FROM STDIN (FORMAT csv, NULL '\\N')", cols.join(", "));
        let sink = tx.copy_in::<_, Bytes>(&copy).await.map_err(pg_err)?;
        futures::pin_mut!(sink);
        let mut stream = input.execute_stream().await?;
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            let mut buf = Vec::with_capacity(batch.num_rows() * 64);
            {
                let mut w = WriterBuilder::new().with_header(false).with_null("\\N".to_string()).build(&mut buf);
                w.write(&batch).map_err(DataFusionError::from)?;
            }
            sink.send(Bytes::from(buf)).await.map_err(pg_err)?;
        }
        sink.finish().await.map_err(pg_err)?;
        if self.mode == PgMode::Merge {
            let keys: Vec<String> = self.keys.iter().map(|k| quote_ident(k)).collect();
            let updates: Vec<String> =
                cols.iter().filter(|c| !keys.contains(c)).map(|c| format!("{c} = EXCLUDED.{c}")).collect();
            let action =
                if updates.is_empty() { "NOTHING".to_string() } else { format!("UPDATE SET {}", updates.join(", ")) };
            tx.batch_execute(&format!(
                "INSERT INTO {table} ({c}) SELECT {c} FROM dk_stage ON CONFLICT ({k}) DO {action}",
                c = cols.join(", "),
                k = keys.join(", ")
            ))
            .await
            .map_err(pg_err)?;
        }
        tx.commit().await.map_err(pg_err)?;
        Ok(())
    }
}

/// `> watermark` condition for incremental reads.
pub(crate) fn after(column: &str, watermark: &str) -> String {
    format!("{} > {}", quote_ident(column), quote_literal(watermark))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn numeric(weight: i16, neg: bool, digits: &[u16]) -> Vec<u8> {
        let mut v = Vec::new();
        for w in [digits.len() as u16, weight as u16, if neg { 0x4000 } else { 0 }, 0] {
            v.extend(w.to_be_bytes());
        }
        digits.iter().for_each(|d| v.extend(d.to_be_bytes()));
        v
    }

    #[test]
    fn numeric_decoding() {
        // 12345678901234567890.5 = 1234|5678|9012|3456|7890 . 5000
        let big = numeric(4, false, &[1234, 5678, 9012, 3456, 7890, 5000]);
        assert_eq!(numeric_to_i128(&big, 38, 10).unwrap(), 123456789012345678905000000000);
        assert_eq!(numeric_to_i128(&big, 38, 1).unwrap(), 123456789012345678905);
        assert!(numeric_to_i128(&big, 38, 0).unwrap_err().contains("decimal places"));
        assert!(numeric_to_i128(&big, 20, 1).unwrap_err().contains("does not fit"));
        // -0.01
        assert_eq!(numeric_to_i128(&numeric(-1, true, &[100]), 12, 2).unwrap(), -1);
        assert_eq!(numeric_to_i128(&numeric(0, false, &[]), 12, 2).unwrap(), 0);
        assert!(numeric_to_i128(&[0, 0, 0, 0, 0xC0, 0, 0, 0], 10, 0).is_err());
    }

    #[test]
    fn debug_hides_url() {
        let schema = Arc::new(Schema::empty());
        let t = PgTable {
            url: Arc::new("postgres://u:s3cret@h/db".into()),
            base: "SELECT 1".into(),
            columns: vec![],
            schema: schema.clone(),
            ranges: vec![],
        };
        let p = PgPartition { url: t.url.clone(), sql: "COPY".into(), columns: vec![], schema };
        assert!(!format!("{t:?}{p:?}").contains("s3cret"));
    }
}
