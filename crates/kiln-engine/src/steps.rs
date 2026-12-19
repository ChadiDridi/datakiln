//! Step registry: each step type turns input DataFrames into output DataFrames.

use crate::sink::{FileFormat, SinkPlan, WriteMode};
use crate::types::{is_string, parse_type};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::execution::FunctionRegistry;
use datafusion::execution::context::SQLOptions;
use datafusion::functions::expr_fn::{btrim, concat, concat_ws, nullif};
use datafusion::logical_expr::{Expr, JoinType, SortExpr, cast, ident, lit, try_cast, when};
use datafusion::prelude::{CsvReadOptions, DataFrame, JsonReadOptions, ParquetReadOptions, SessionContext};
use indexmap::IndexMap;
use kiln_spec::{Params, StepSpec};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use std::path::{Path, PathBuf};

pub(crate) const STEP_TYPES: &[(&str, &str)] = &[
    ("source.csv", "Read CSV files (a file or a directory)"),
    ("source.parquet", "Read Parquet files (a file or a directory)"),
    ("source.json", "Read newline-delimited JSON files"),
    ("transform.select", "Keep, drop and rename columns"),
    ("transform.derive", "Add or replace columns with SQL expressions"),
    ("transform.cast", "Change column types, with formats; failed rows go to `reject`"),
    ("transform.validate", "Check row-level rules; failing rows go to `reject`"),
    ("transform.filter", "Keep rows matching a condition"),
    ("transform.join", "Join `left` and `right`: inner, left, right, full, semi, anti"),
    ("transform.lookup", "Enrich from a reference set; rows without a match go to `reject` or stay"),
    ("transform.aggregate", "Group and aggregate"),
    ("transform.sort", "Order rows"),
    ("transform.dedupe", "Keep the first or last row per key"),
    ("transform.union", "Union a list of inputs, by column name"),
    ("transform.sql", "SQL query over named inputs"),
    ("sink.parquet", "Write Parquet files"),
    ("sink.csv", "Write CSV files"),
    ("sink.json", "Write newline-delimited JSON files"),
    ("source.lakehouse", "Read a lakehouse (Delta) table, optionally at a version or time"),
    ("sink.lakehouse", "Write a lakehouse (Delta) table: append, overwrite, merge on keys"),
    ("source.postgres", "Read a PostgreSQL table or query, optionally incremental or partitioned"),
    ("sink.postgres", "Write a PostgreSQL table: append, overwrite, merge (upsert) on keys"),
    ("source.postgres_cdc", "Changes (insert, update, delete) of a PostgreSQL table from a logical slot"),
    ("source.kafka", "Read the new records of a Kafka topic (text or JSON); offsets saved per run"),
    ("sink.kafka", "Produce rows as JSON records to a Kafka topic, optionally keyed"),
];

pub(crate) struct StepCtx<'a> {
    pub step: &'a StepSpec,
    pub params: &'a Params,
    pub base_dir: &'a Path,
    pub ctx: &'a SessionContext,
    pub reject_connected: bool,
    pub run_id: &'a str,
    pub out_consumed: bool,
    /// Present during runs: shares a subplan read by several plans.
    pub shared: Option<&'a crate::shared::SharedFactory>,
    pub warehouse: Option<&'a crate::lakehouse::Warehouse>,
    /// The run's scratch directory (staging for lakehouse sinks).
    pub scratch: &'a Path,
    pub connections: &'a kiln_spec::Connections,
    /// The saved watermark of this step, for incremental sources.
    pub watermark: Option<&'a crate::state::Watermark>,
    pub data_roots: &'a [PathBuf],
    /// Work to do after every sink has committed (e.g. advance a replication slot).
    pub after_commit: &'a std::sync::Mutex<Vec<std::sync::Arc<dyn crate::sink::AfterCommit>>>,
    /// Rows removed by `on_error: drop` (and lookups with `on_no_match: drop`), per step.
    pub dropped: &'a std::sync::Mutex<IndexMap<String, std::sync::Arc<std::sync::atomic::AtomicU64>>>,
}

pub(crate) struct Built {
    pub outputs: Vec<(String, DataFrame)>,
    pub sink: Option<SinkPlan>,
    /// For sources, the path read; sinks must not overwrite it.
    pub source_path: Option<PathBuf>,
    /// For incremental sources, the watermark to save once the run has committed.
    pub watermark: Option<crate::state::Watermark>,
}

type R<T> = Result<T, String>;

fn df_err(e: datafusion::error::DataFusionError) -> String {
    // DataFusion wraps context in nested messages; keep the readable part.
    e.to_string()
}

fn config<T: DeserializeOwned>(step: &StepSpec) -> R<T> {
    let v = if step.config.is_null() { serde_json::json!({}) } else { step.config.clone() };
    serde_json::from_value(v).map_err(|e| format!("config: {e}"))
}

fn out(df: DataFrame) -> Built {
    Built { outputs: vec![("out".into(), df)], sink: None, source_path: None, watermark: None }
}

fn columns(df: &DataFrame) -> Vec<String> {
    df.schema().fields().iter().map(|f| f.name().clone()).collect()
}

fn expr(sc: &StepCtx, df: &DataFrame, text: &str) -> R<Expr> {
    let text = sc.params.substitute_sql(text)?;
    df.parse_sql_expr(&text).map_err(|e| format!("expression `{text}`: {}", df_err(e)))
}

fn require_column(df: &DataFrame, name: &str) -> R<()> {
    if df.schema().fields().iter().any(|f| f.name() == name) {
        Ok(())
    } else {
        Err(format!("unknown column `{name}`; available: {}", columns(df).join(", ")))
    }
}

fn resolve_path(sc: &StepCtx, raw: &str) -> R<PathBuf> {
    let p = PathBuf::from(sc.params.substitute_text(raw)?);
    let p = if p.is_absolute() { p } else { sc.base_dir.join(p) };
    if !sc.data_roots.is_empty() && !crate::sandbox::within(&p, sc.data_roots) {
        return Err(format!("path {} is outside the allowed data directories", p.display()));
    }
    Ok(p)
}

fn expect_inputs(inputs: &IndexMap<String, DataFrame>, ports: &[&str]) -> R<()> {
    for p in ports {
        if !inputs.contains_key(*p) {
            return Err(format!("input port `{p}` is not connected"));
        }
    }
    for p in inputs.keys() {
        if !ports.contains(&p.as_str()) {
            return Err(format!("unknown input port `{p}`; this step has {}", ports.join(", ")));
        }
    }
    Ok(())
}

/// The dataset a source reads or a sink writes, after parameter substitution. Connections
/// are recorded by name, never by URL.
pub(crate) fn dataset(sc: &StepCtx) -> R<Option<crate::Dataset>> {
    #[derive(Deserialize, Default)]
    struct Fields {
        table: Option<String>,
        topic: Option<String>,
        path: Option<String>,
    }
    let Some((_, kind)) = sc.step.step_type.split_once('.') else { return Ok(None) };
    let f: Fields = if sc.step.config.is_object() {
        serde_json::from_value(sc.step.config.clone()).unwrap_or_default()
    } else {
        Fields::default()
    };
    let text = |v: Option<&String>| v.map(|s| sc.params.substitute_text(s)).transpose();
    let ds = |kind: &str, connection: Option<String>, name: String| crate::Dataset {
        kind: kind.to_string(),
        connection,
        name,
    };
    Ok(match kind {
        "lakehouse" => text(f.table.as_ref())?.map(|t| ds("lakehouse", None, t)),
        "postgres" | "postgres_cdc" => {
            // A query source has no single table; it is recorded as `query`.
            let name = text(f.table.as_ref())?.unwrap_or_else(|| "query".into());
            Some(ds("postgres", sc.step.connection.clone(), name))
        }
        "kafka" => text(f.topic.as_ref())?.map(|t| ds("kafka", sc.step.connection.clone(), t)),
        "csv" | "parquet" | "json" => match &f.path {
            Some(p) => Some(ds("file", None, resolve_path(sc, p)?.display().to_string())),
            None => None,
        },
        _ => None,
    })
}

pub(crate) async fn build(sc: &StepCtx<'_>, mut inputs: IndexMap<String, DataFrame>) -> R<Built> {
    let t = sc.step.step_type.as_str();
    if t == "source.lakehouse" {
        expect_inputs(&inputs, &[])?;
        return Ok(out(lakehouse_source(sc).await?));
    }
    if t == "sink.lakehouse" {
        expect_inputs(&inputs, &["in"])?;
        let df = inputs.shift_remove("in").expect("checked");
        return Ok(Built { outputs: vec![], sink: Some(lakehouse_sink(sc, df)?), source_path: None, watermark: None });
    }
    if t == "source.postgres" {
        expect_inputs(&inputs, &[])?;
        let (df, watermark) = postgres_source(sc).await?;
        return Ok(Built { watermark, ..out(df) });
    }
    if t == "source.postgres_cdc" {
        expect_inputs(&inputs, &[])?;
        return Ok(out(postgres_cdc(sc).await?));
    }
    if t == "source.kafka" {
        expect_inputs(&inputs, &[])?;
        let (df, watermark) = kafka_source(sc).await?;
        return Ok(Built { watermark, ..out(df) });
    }
    if t == "sink.kafka" {
        expect_inputs(&inputs, &["in"])?;
        let df = inputs.shift_remove("in").expect("checked");
        return Ok(Built { outputs: vec![], sink: Some(kafka_sink(sc, df)?), source_path: None, watermark: None });
    }
    if t == "sink.postgres" {
        expect_inputs(&inputs, &["in"])?;
        let df = inputs.shift_remove("in").expect("checked");
        return Ok(Built { outputs: vec![], sink: Some(postgres_sink(sc, df)?), source_path: None, watermark: None });
    }
    if t.starts_with("source.") {
        expect_inputs(&inputs, &[])?;
        let path = resolve_path(sc, &config::<FileSource>(sc.step)?.path)?;
        let mut built = out(source(sc, t).await?);
        built.source_path = Some(path);
        return Ok(built);
    }
    if let Some(format) = t.strip_prefix("sink.") {
        expect_inputs(&inputs, &["in"])?;
        let df = inputs.shift_remove("in").expect("checked");
        return Ok(Built { outputs: vec![], sink: Some(sink(sc, format, df)?), source_path: None, watermark: None });
    }
    match t {
        "transform.union" => return union(sc, inputs),
        "transform.sql" => return sql(sc, inputs).await,
        "transform.join" => {
            expect_inputs(&inputs, &["left", "right"])?;
            let right = inputs.shift_remove("right").expect("checked");
            let left = inputs.shift_remove("left").expect("checked");
            return join(sc, left, right).map(out);
        }
        "transform.lookup" => {
            expect_inputs(&inputs, &["in", "lookup"])?;
            let lk = inputs.shift_remove("lookup").expect("checked");
            let input = inputs.shift_remove("in").expect("checked");
            return lookup(sc, input, lk);
        }
        _ => {}
    }
    expect_inputs(&inputs, &["in"])?;
    let df = inputs.shift_remove("in").expect("checked");
    match t {
        "transform.select" => select(sc, df).map(out),
        "transform.derive" => derive(sc, df).map(out),
        "transform.filter" => filter(sc, df).map(out),
        "transform.cast" => cast_step(sc, df),
        "transform.validate" => validate(sc, df),
        "transform.aggregate" => aggregate(sc, df).map(out),
        "transform.sort" => sort(sc, df).map(out),
        "transform.dedupe" => dedupe(sc, df).map(out),
        _ => Err(format!("unknown step type `{t}`; run `datakiln steps` for the list")),
    }
}

// ---------------------------------------------------------------- sources

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileSource {
    path: String,
    #[serde(default = "yes")]
    has_header: bool,
    #[serde(default)]
    delimiter: Option<char>,
    /// When false, every column is read as a string (cast them in a `transform.cast` step).
    #[serde(default = "yes")]
    infer_types: bool,
    #[serde(default)]
    schema_infer_rows: Option<usize>,
    /// Explicit types for some columns, by name.
    #[serde(default)]
    column_types: IndexMap<String, String>,
}

fn yes() -> bool {
    true
}

async fn source(sc: &StepCtx<'_>, t: &str) -> R<DataFrame> {
    let cfg: FileSource = config(sc.step)?;
    let path = resolve_path(sc, &cfg.path)?;
    if !path.exists() {
        return Err(format!("path does not exist: {}", path.display()));
    }
    let path_str = path.to_string_lossy().to_string();
    // A single file is read whatever its extension; directories are filtered by extension.
    let ext = |default: &'static str| -> String {
        if path.is_file() {
            path.extension().map(|e| format!(".{}", e.to_string_lossy())).unwrap_or_default()
        } else {
            default.to_string()
        }
    };
    let ctx = sc.ctx;
    match t {
        "source.csv" => {
            let ext = ext(".csv");
            let delim = cfg.delimiter.unwrap_or(',');
            if !delim.is_ascii() {
                return Err("delimiter must be an ASCII character".into());
            }
            let base = CsvReadOptions::new().has_header(cfg.has_header).delimiter(delim as u8).file_extension(&ext);
            let infer_rows = if cfg.infer_types { cfg.schema_infer_rows.unwrap_or(10_000) } else { 1 };
            let df =
                ctx.read_csv(&path_str, base.clone().schema_infer_max_records(infer_rows)).await.map_err(df_err)?;
            if cfg.infer_types && cfg.column_types.is_empty() {
                return Ok(df);
            }
            for c in cfg.column_types.keys() {
                require_column(&df, c)?;
            }
            let mut fields = Vec::new();
            for f in df.schema().fields() {
                let ty = match cfg.column_types.get(f.name()) {
                    Some(t) => parse_type(t)?,
                    None if !cfg.infer_types => DataType::Utf8,
                    None => f.data_type().clone(),
                };
                fields.push(Field::new(f.name(), ty, true));
            }
            let schema = Schema::new(fields);
            ctx.read_csv(&path_str, base.schema(&schema)).await.map_err(df_err)
        }
        "source.parquet" => {
            only_path(&cfg, "source.parquet")?;
            let ext = ext(".parquet");
            ctx.read_parquet(&path_str, ParquetReadOptions::default().file_extension(&ext)).await.map_err(df_err)
        }
        "source.json" => {
            only_path(&cfg, "source.json")?;
            let ext = ext(".json");
            ctx.read_json(&path_str, JsonReadOptions::default().file_extension(&ext)).await.map_err(df_err)
        }
        _ => Err(format!("unknown source type `{t}`; available: source.csv, source.parquet, source.json")),
    }
}

fn only_path(cfg: &FileSource, t: &str) -> R<()> {
    if cfg.delimiter.is_some() || !cfg.column_types.is_empty() || !cfg.infer_types || cfg.schema_infer_rows.is_some() {
        return Err(format!("{t} only accepts `path`"));
    }
    Ok(())
}

// ---------------------------------------------------------------- sinks

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileSinkConfig {
    path: String,
    #[serde(default)]
    mode: WriteMode,
    #[serde(default)]
    partition_by: Vec<String>,
    /// Write one file at `path` instead of a directory of files.
    #[serde(default)]
    single_file: bool,
    #[serde(default = "yes")]
    has_header: bool,
    #[serde(default)]
    delimiter: Option<char>,
}

fn sink(sc: &StepCtx, format: &str, df: DataFrame) -> R<SinkPlan> {
    let cfg: FileSinkConfig = config(sc.step)?;
    let format = match format {
        "parquet" => FileFormat::Parquet,
        "csv" => FileFormat::Csv,
        "json" => FileFormat::Json,
        _ => return Err(format!("unknown sink type `sink.{format}`; available: sink.parquet, sink.csv, sink.json")),
    };
    if format != FileFormat::Csv && (cfg.delimiter.is_some() || !cfg.has_header) {
        return Err("`delimiter` and `has_header` only apply to sink.csv".into());
    }
    for c in &cfg.partition_by {
        require_column(&df, c)?;
    }
    if cfg.single_file && (!cfg.partition_by.is_empty() || cfg.mode == WriteMode::Append) {
        return Err("single_file cannot be combined with partition_by or mode: append".into());
    }
    let delimiter = cfg.delimiter.unwrap_or(',');
    if !delimiter.is_ascii() {
        return Err("delimiter must be an ASCII character".into());
    }
    let target = resolve_path(sc, &cfg.path)?;
    if cfg.mode == WriteMode::ErrorIfExists && target.exists() {
        return Err(format!("target exists and mode is error_if_exists: {}", target.display()));
    }
    Ok(SinkPlan {
        step: sc.step.id.clone(),
        df,
        format,
        target,
        mode: cfg.mode,
        partition_by: cfg.partition_by,
        single_file: cfg.single_file,
        csv_header: cfg.has_header,
        csv_delimiter: delimiter as u8,
        run_id: sc.run_id.to_string(),
        staged: None,
    })
}

// ---------------------------------------------------------------- simple transforms

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SelectConfig {
    #[serde(default)]
    keep: Vec<String>,
    #[serde(default)]
    drop: Vec<String>,
    #[serde(default)]
    rename: IndexMap<String, String>,
}

fn select(sc: &StepCtx, df: DataFrame) -> R<DataFrame> {
    let cfg: SelectConfig = config(sc.step)?;
    if !cfg.keep.is_empty() && !cfg.drop.is_empty() {
        return Err("use either `keep` or `drop`, not both".into());
    }
    for c in cfg.keep.iter().chain(&cfg.drop).chain(cfg.rename.keys()) {
        require_column(&df, c)?;
    }
    let names: Vec<String> = if cfg.keep.is_empty() {
        columns(&df).into_iter().filter(|c| !cfg.drop.contains(c)).collect()
    } else {
        cfg.keep.clone()
    };
    let exprs: Vec<Expr> = names
        .iter()
        .map(|n| match cfg.rename.get(n) {
            Some(new) => ident(n).alias(new),
            None => ident(n),
        })
        .collect();
    df.select(exprs).map_err(df_err)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeriveConfig {
    columns: IndexMap<String, String>,
}

fn derive(sc: &StepCtx, mut df: DataFrame) -> R<DataFrame> {
    let cfg: DeriveConfig = config(sc.step)?;
    if cfg.columns.is_empty() {
        return Err("`columns` is empty".into());
    }
    // Columns are added in order, so a later expression can use an earlier column.
    for (name, text) in &cfg.columns {
        let e = expr(sc, &df, text).map_err(|e| format!("column `{name}`: {e}"))?;
        df = df.with_column(name, e).map_err(df_err)?;
    }
    Ok(df)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FilterConfig {
    condition: String,
}

fn filter(sc: &StepCtx, df: DataFrame) -> R<DataFrame> {
    let cfg: FilterConfig = config(sc.step)?;
    let e = expr(sc, &df, &cfg.condition)?;
    df.filter(e).map_err(df_err)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AggregateConfig {
    #[serde(default)]
    group_by: Vec<String>,
    aggregates: IndexMap<String, String>,
}

fn aggregate(sc: &StepCtx, df: DataFrame) -> R<DataFrame> {
    let cfg: AggregateConfig = config(sc.step)?;
    let mut groups = Vec::new();
    for g in &cfg.group_by {
        groups.push(expr(sc, &df, g)?);
    }
    let mut aggs = Vec::new();
    for (name, text) in &cfg.aggregates {
        aggs.push(expr(sc, &df, text).map_err(|e| format!("aggregate `{name}`: {e}"))?.alias(name));
    }
    df.aggregate(groups, aggs).map_err(df_err)
}

/// Parses `expr [asc|desc] [nulls first|nulls last]`.
fn sort_expr(sc: &StepCtx, df: &DataFrame, text: &str) -> R<SortExpr> {
    let mut s = text.trim().to_string();
    let lower = |s: &str| s.to_ascii_lowercase();
    let mut nulls_first = None;
    for (suffix, nf) in [(" nulls first", true), (" nulls last", false)] {
        if lower(&s).ends_with(suffix) {
            s.truncate(s.len() - suffix.len());
            nulls_first = Some(nf);
        }
    }
    let mut asc = true;
    for (suffix, a) in [(" asc", true), (" desc", false)] {
        if lower(&s).ends_with(suffix) {
            s.truncate(s.len() - suffix.len());
            asc = a;
        }
    }
    let e = expr(sc, df, &s)?;
    // SQL default: nulls last when ascending, first when descending.
    Ok(e.sort(asc, nulls_first.unwrap_or(!asc)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SortConfig {
    by: Vec<String>,
}

fn sort(sc: &StepCtx, df: DataFrame) -> R<DataFrame> {
    let cfg: SortConfig = config(sc.step)?;
    let keys = cfg.by.iter().map(|s| sort_expr(sc, &df, s)).collect::<R<Vec<_>>>()?;
    df.sort(keys).map_err(df_err)
}

#[derive(Deserialize, Default, PartialEq, Clone, Copy)]
#[serde(rename_all = "snake_case")]
enum Keep {
    #[default]
    First,
    Last,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DedupeConfig {
    keys: Vec<String>,
    #[serde(default)]
    order_by: Vec<String>,
    #[serde(default)]
    keep: Keep,
}

fn dedupe(sc: &StepCtx, df: DataFrame) -> R<DataFrame> {
    let cfg: DedupeConfig = config(sc.step)?;
    if cfg.keys.is_empty() {
        return Err("`keys` is empty".into());
    }
    if cfg.keep == Keep::Last && cfg.order_by.is_empty() {
        return Err("keep: last needs `order_by`".into());
    }
    for k in &cfg.keys {
        require_column(&df, k)?;
    }
    let mut order: Vec<SortExpr> = cfg.keys.iter().map(|k| ident(k).sort(true, false)).collect();
    for s in &cfg.order_by {
        let mut e = sort_expr(sc, &df, s)?;
        if cfg.keep == Keep::Last {
            e = e.reverse();
        }
        order.push(e);
    }
    let on = cfg.keys.iter().map(ident).collect();
    let all = columns(&df).iter().map(ident).collect();
    df.distinct_on(on, all, Some(order)).map_err(df_err)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UnionConfig {
    #[serde(default = "yes")]
    by_name: bool,
}

fn union(sc: &StepCtx, inputs: IndexMap<String, DataFrame>) -> R<Built> {
    let cfg: UnionConfig = config(sc.step)?;
    if inputs.len() < 2 || !inputs.keys().all(|k| k.starts_with("in")) {
        return Err("needs an `inputs` list with at least two references".into());
    }
    let mut it = inputs.into_values();
    let mut df = it.next().expect("checked");
    for other in it {
        df = if cfg.by_name { df.union_by_name(other) } else { df.union(other) }.map_err(df_err)?;
    }
    Ok(out(df))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SqlConfig {
    query: String,
}

async fn sql(sc: &StepCtx<'_>, inputs: IndexMap<String, DataFrame>) -> R<Built> {
    let cfg: SqlConfig = config(sc.step)?;
    if inputs.is_empty() {
        return Err("needs named `inputs`; each appears as a table in the query".into());
    }
    // A private context, so input names never clash with other steps.
    let sub = SessionContext::new_with_config_rt(sc.ctx.copied_config(), sc.ctx.runtime_env());
    crate::functions::register_all(&sub);
    for (name, df) in inputs {
        sub.register_table(name.as_str(), df.into_view()).map_err(df_err)?;
    }
    let query = sc.params.substitute_sql(&cfg.query)?;
    let options = SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false);
    let df = sub.sql_with_options(&query, options).await.map_err(df_err)?;
    let (_, plan) = df.into_parts();
    Ok(out(DataFrame::new(sc.ctx.state(), plan)))
}

// ---------------------------------------------------------------- joins

#[derive(Deserialize)]
#[serde(untagged)]
enum JoinOn {
    Same(Vec<String>),
    Pairs(IndexMap<String, String>),
}

#[derive(Deserialize, Default, Clone, Copy, PartialEq)]
#[serde(rename_all = "snake_case")]
enum JoinKind {
    #[default]
    Inner,
    Left,
    Right,
    Full,
    Semi,
    Anti,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct JoinConfig {
    #[serde(rename = "type", default)]
    kind: JoinKind,
    on: JoinOn,
    /// Prefix for right-side columns whose names exist on the left.
    #[serde(default = "right_prefix")]
    right_prefix: String,
}

fn right_prefix() -> String {
    "right_".into()
}

fn join(sc: &StepCtx, left: DataFrame, right: DataFrame) -> R<DataFrame> {
    let cfg: JoinConfig = config(sc.step)?;
    let pairs: Vec<(String, String)> = match cfg.on {
        JoinOn::Same(v) => v.into_iter().map(|c| (c.clone(), c)).collect(),
        JoinOn::Pairs(m) => m.into_iter().collect(),
    };
    if pairs.is_empty() {
        return Err("`on` is empty".into());
    }
    for (l, r) in &pairs {
        require_column(&left, l).map_err(|e| format!("left: {e}"))?;
        require_column(&right, r).map_err(|e| format!("right: {e}"))?;
    }
    let lcols = columns(&left);
    let mut renamed = IndexMap::new();
    for r in columns(&right) {
        let new = if lcols.contains(&r) { format!("{}{r}", cfg.right_prefix) } else { r.clone() };
        if new != r && lcols.contains(&new) {
            return Err(format!(
                "right column `{r}` clashes with left columns even with prefix `{}`",
                cfg.right_prefix
            ));
        }
        renamed.insert(r, new);
    }
    let right = right.select(renamed.iter().map(|(r, new)| ident(r).alias(new))).map_err(df_err)?;
    let lkeys: Vec<&str> = pairs.iter().map(|(l, _)| l.as_str()).collect();
    let rkeys: Vec<&str> = pairs.iter().map(|(_, r)| renamed[r].as_str()).collect();
    let jt = match cfg.kind {
        JoinKind::Inner => JoinType::Inner,
        JoinKind::Left => JoinType::Left,
        JoinKind::Right => JoinType::Right,
        JoinKind::Full => JoinType::Full,
        JoinKind::Semi => JoinType::LeftSemi,
        JoinKind::Anti => JoinType::LeftAnti,
    };
    let joined = left.join(right, jt, &lkeys, &rkeys, None).map_err(df_err)?;
    // For inner and left joins, a right key equal to its left key adds nothing: drop it.
    if matches!(cfg.kind, JoinKind::Inner | JoinKind::Left) {
        let dup: Vec<&str> = pairs.iter().filter(|(l, r)| l == r).map(|(_, r)| renamed[r].as_str()).collect();
        if !dup.is_empty() {
            return joined.drop_columns(&dup).map_err(df_err);
        }
    }
    Ok(joined)
}

// ---------------------------------------------------------------- row checks with reject ports

#[derive(Deserialize, Clone, Copy, PartialEq, Debug)]
#[serde(rename_all = "snake_case")]
enum OnError {
    Fail,
    Drop,
    Reject,
}

const ERR: &str = "__dk_err";

fn on_error(sc: &StepCtx, configured: Option<OnError>) -> R<OnError> {
    match (configured, sc.reject_connected) {
        (None, true) | (Some(OnError::Reject), true) => Ok(OnError::Reject),
        (None, false) => Ok(OnError::Fail),
        (Some(OnError::Reject), false) => Err("on_error is reject but the `reject` port is not connected".into()),
        (Some(p), true) => Err(format!("the `reject` port is connected but on_error is {p:?}")),
        (Some(p), false) => Ok(p),
    }
}

/// Routes rows of `base` (which carries a `__dk_err` message column, null when the row is
/// fine) to `out` and `reject` according to the policy.
fn route(
    sc: &StepCtx,
    policy: OnError,
    base: DataFrame,
    out_cols: Vec<Expr>,
    reject_cols: Vec<Expr>,
    code: &str,
) -> R<Built> {
    let outputs = match policy {
        OnError::Reject => {
            // `out` and `reject` both read `base`: compute it once.
            let base = match sc.shared {
                Some(f) if sc.out_consumed => f.wrap(sc.ctx, &format!("{}.base", sc.step.id), base).map_err(df_err)?,
                _ => base,
            };
            let good = base.clone().filter(ident(ERR).is_null()).and_then(|d| d.select(out_cols)).map_err(df_err)?;
            let mut rc = reject_cols;
            rc.push(lit(code).alias("__error_code"));
            rc.push(ident(ERR).alias("__error_message"));
            rc.push(lit(sc.step.id.as_str()).alias("__error_step"));
            let bad = base.filter(ident(ERR).is_not_null()).and_then(|d| d.select(rc)).map_err(df_err)?;
            vec![("out".to_string(), good), ("reject".to_string(), bad)]
        }
        OnError::Drop => {
            let counter = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
            sc.dropped.lock().expect("not poisoned").insert(sc.step.id.clone(), counter.clone());
            let keep =
                datafusion::logical_expr::ScalarUDF::from(crate::functions::CountDropped::new(&sc.step.id, counter))
                    .call(vec![ident(ERR).is_null()]);
            vec![("out".to_string(), base.filter(keep).and_then(|d| d.select(out_cols)).map_err(df_err)?)]
        }
        OnError::Fail => {
            let assert = sc.ctx.udf("dk_assert").map_err(df_err)?;
            let check = assert.call(vec![lit(sc.step.id.as_str()), ident(ERR)]);
            vec![("out".to_string(), base.filter(check).and_then(|d| d.select(out_cols)).map_err(df_err)?)]
        }
    };
    Ok(Built { outputs, sink: None, source_path: None, watermark: None })
}

fn combine_messages(msgs: Vec<Expr>) -> Expr {
    nullif(concat_ws(lit("; "), msgs), lit(""))
}

#[derive(Deserialize)]
#[serde(untagged)]
enum CastTarget {
    Type(String),
    Full(CastFull),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CastFull {
    to: String,
    #[serde(default)]
    format: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CastConfig {
    columns: IndexMap<String, CastTarget>,
    #[serde(default)]
    on_error: Option<OnError>,
    /// Treat empty or blank strings as null before casting.
    #[serde(default = "yes")]
    empty_as_null: bool,
}

fn new_col(c: &str) -> String {
    format!("__dk_new_{c}")
}

fn cast_step(sc: &StepCtx, df: DataFrame) -> R<Built> {
    let cfg: CastConfig = config(sc.step).map_err(|e| {
        format!(
            "{e}. Each column takes a type (`int64`, `\"decimal(12,2)\"`) or `{{ to: date, format: dd/MM/yyyy }}`; \
             quote types containing a comma inside `{{ }}`"
        )
    })?;
    let policy = on_error(sc, cfg.on_error)?;
    if cfg.columns.is_empty() {
        return Err("`columns` is empty".into());
    }
    let names = columns(&df);
    let mut base = df;
    let mut msgs = Vec::new();
    for (c, target) in &cfg.columns {
        require_column(&base, c)?;
        let (to, format) = match target {
            CastTarget::Type(t) => (t.as_str(), None),
            CastTarget::Full(f) => (f.to.as_str(), f.format.as_deref()),
        };
        let ty = parse_type(to).map_err(|e| format!("column `{c}`: {e}"))?;
        let in_ty = base.schema().field_with_unqualified_name(c).map_err(df_err)?.data_type().clone();
        let src =
            if is_string(&in_ty) && cfg.empty_as_null { nullif(btrim(vec![ident(c)]), lit("")) } else { ident(c) };
        let converted = match (format, &ty) {
            (Some(f), DataType::Date32) => sc.ctx.udf("try_to_date").map_err(df_err)?.call(vec![src.clone(), lit(f)]),
            (Some(f), DataType::Timestamp(_, tz)) => {
                let ts = sc.ctx.udf("try_to_timestamp").map_err(df_err)?.call(vec![src.clone(), lit(f)]);
                if tz.is_some() { cast(ts, ty.clone()) } else { ts }
            }
            (Some(_), _) => return Err(format!("column `{c}`: `format` only applies to date and timestamp")),
            (None, _) => try_cast(src.clone(), ty.clone()),
        };
        let failed = src.is_not_null().and(converted.clone().is_null());
        let shown = format.map(|f| format!("{to} with format {f}")).unwrap_or_else(|| to.to_string());
        let msg = when(
            failed,
            concat(vec![
                lit(format!("{c}: cannot convert '")),
                cast(ident(c), DataType::Utf8),
                lit(format!("' to {shown}")),
            ]),
        )
        .end()
        .map_err(df_err)?;
        msgs.push(msg);
        base = base.with_column(&new_col(c), converted).map_err(df_err)?;
    }
    base = base.with_column(ERR, combine_messages(msgs)).map_err(df_err)?;
    let out_cols =
        names.iter().map(|n| if cfg.columns.contains_key(n) { ident(new_col(n)).alias(n) } else { ident(n) }).collect();
    let reject_cols = names.iter().map(ident).collect();
    route(sc, policy, base, out_cols, reject_cols, "CAST")
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rule {
    name: String,
    check: String,
    #[serde(default)]
    message: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ValidateConfig {
    rules: Vec<Rule>,
    #[serde(default)]
    on_error: Option<OnError>,
}

fn validate(sc: &StepCtx, df: DataFrame) -> R<Built> {
    let cfg: ValidateConfig = config(sc.step)?;
    let policy = on_error(sc, cfg.on_error)?;
    if cfg.rules.is_empty() {
        return Err("`rules` is empty".into());
    }
    let names = columns(&df);
    let mut msgs = Vec::new();
    for r in &cfg.rules {
        let check = expr(sc, &df, &r.check).map_err(|e| format!("rule `{}`: {e}", r.name))?;
        // A rule passes only when it is true; false and null both fail.
        let text = r.message.clone().unwrap_or_else(|| format!("rule `{}` failed: {}", r.name, r.check));
        msgs.push(when(check.is_not_true(), lit(text)).end().map_err(df_err)?);
    }
    let base = df.with_column(ERR, combine_messages(msgs)).map_err(df_err)?;
    let cols: Vec<Expr> = names.iter().map(ident).collect();
    route(sc, policy, base, cols.clone(), cols, "VALIDATE")
}

#[derive(Deserialize, Default, Clone, Copy, PartialEq, Debug)]
#[serde(rename_all = "snake_case")]
enum NoMatch {
    #[default]
    KeepNull,
    Drop,
    Reject,
    Fail,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LookupConfig {
    /// Input column → lookup column.
    keys: IndexMap<String, String>,
    /// Lookup columns to add. Defaults to all non-key lookup columns.
    #[serde(default)]
    columns: Vec<String>,
    #[serde(default)]
    on_no_match: Option<NoMatch>,
}

fn lookup(sc: &StepCtx, input: DataFrame, lk: DataFrame) -> R<Built> {
    let cfg: LookupConfig = config(sc.step)?;
    if cfg.keys.is_empty() {
        return Err("`keys` is empty".into());
    }
    let no_match = match (cfg.on_no_match, sc.reject_connected) {
        (None, true) => NoMatch::Reject,
        (None, false) => NoMatch::KeepNull,
        (Some(NoMatch::Reject), false) => {
            return Err("on_no_match is reject but the `reject` port is not connected".into());
        }
        (Some(p), true) if p != NoMatch::Reject => {
            return Err(format!("the `reject` port is connected but on_no_match is {p:?}"));
        }
        (Some(p), _) => p,
    };
    for (i, l) in &cfg.keys {
        require_column(&input, i).map_err(|e| format!("in: {e}"))?;
        require_column(&lk, l).map_err(|e| format!("lookup: {e}"))?;
    }
    let lk_keys: Vec<&String> = cfg.keys.values().collect();
    let add: Vec<String> = if cfg.columns.is_empty() {
        columns(&lk).into_iter().filter(|c| !lk_keys.contains(&c)).collect()
    } else {
        cfg.columns.clone()
    };
    let in_cols = columns(&input);
    for c in &add {
        require_column(&lk, c).map_err(|e| format!("lookup: {e}"))?;
        if in_cols.contains(c) {
            return Err(format!("lookup column `{c}` already exists in the input; rename it first"));
        }
    }
    const HIT: &str = "__dk_hit";
    let key_alias = |k: &str| format!("__dk_lk_{k}");
    let mut sel: Vec<Expr> = lk_keys.iter().map(|k| ident(*k).alias(key_alias(k))).collect();
    sel.extend(add.iter().map(ident));
    sel.push(lit(true).alias(HIT));
    // One row per key: a lookup never multiplies input rows.
    let on: Vec<Expr> = lk_keys.iter().map(|k| ident(*k)).collect();
    let lk = lk.distinct_on(on, sel, None).map_err(df_err)?;
    let lkeys: Vec<&str> = cfg.keys.keys().map(|s| s.as_str()).collect();
    let rkeys_owned: Vec<String> = lk_keys.iter().map(|k| key_alias(k)).collect();
    let rkeys: Vec<&str> = rkeys_owned.iter().map(|s| s.as_str()).collect();
    let joined = input.join(lk, JoinType::Left, &lkeys, &rkeys, None).map_err(df_err)?;

    let mut out_cols: Vec<Expr> = in_cols.iter().map(ident).collect();
    out_cols.extend(add.iter().map(ident));
    if no_match == NoMatch::KeepNull {
        return Ok(out(joined.select(out_cols).map_err(df_err)?));
    }
    let key_text = cfg.keys.keys().map(|k| format!("{k}=")).collect::<Vec<_>>();
    let mut parts = vec![lit("no match in lookup for ")];
    for (i, k) in cfg.keys.keys().enumerate() {
        if i > 0 {
            parts.push(lit(", "));
        }
        parts.push(lit(key_text[i].clone()));
        parts.push(cast(ident(k), DataType::Utf8));
    }
    let msg = when(ident(HIT).is_null(), concat(parts)).end().map_err(df_err)?;
    let base = joined.with_column(ERR, msg).map_err(df_err)?;
    let policy = match no_match {
        NoMatch::Reject => OnError::Reject,
        NoMatch::Drop => OnError::Drop,
        NoMatch::Fail => OnError::Fail,
        NoMatch::KeepNull => unreachable!(),
    };
    route(sc, policy, base, out_cols, in_cols.iter().map(ident).collect(), "LOOKUP")
}

// ---------------------------------------------------------------- lakehouse

fn warehouse<'a>(sc: &StepCtx<'a>) -> R<&'a crate::lakehouse::Warehouse> {
    sc.warehouse.ok_or_else(|| "no warehouse configured: pass --warehouse <dir>".to_string())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LakehouseSource {
    table: String,
    /// Read this table version (time travel).
    #[serde(default)]
    version: Option<i64>,
    /// Read the table as of this time, RFC 3339 (time travel).
    #[serde(default)]
    as_of: Option<String>,
}

async fn lakehouse_source(sc: &StepCtx<'_>) -> R<DataFrame> {
    let cfg: LakehouseSource = config(sc.step)?;
    if cfg.version.is_some() && cfg.as_of.is_some() {
        return Err("use either `version` or `as_of`".into());
    }
    let table = sc.params.substitute_text(&cfg.table)?;
    let as_of = cfg.as_of.as_deref().map(|s| sc.params.substitute_text(s)).transpose()?;
    let wh = warehouse(sc)?;
    let t = wh.open(&table, cfg.version, as_of.as_deref()).await.map_err(|e| e.to_string())?;
    let provider = crate::lakehouse::provider(sc.ctx, &t).await.map_err(|e| e.to_string())?;
    sc.ctx.read_table(provider).map_err(df_err)
}

#[derive(Deserialize, Default, PartialEq, Clone, Copy)]
#[serde(rename_all = "snake_case")]
enum OnSchemaChange {
    #[default]
    Fail,
    AddColumns,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LakehouseSink {
    table: String,
    #[serde(default)]
    mode: crate::lakehouse::DeltaMode,
    /// Merge keys (mode: merge).
    #[serde(default)]
    keys: Vec<String>,
    #[serde(default)]
    partition_by: Vec<String>,
    #[serde(default)]
    on_schema_change: OnSchemaChange,
    /// scd2: columns whose change creates a new version (default: all but the keys).
    #[serde(default)]
    track: Vec<String>,
    /// scd2: the input is a full snapshot; close current rows whose key is absent.
    #[serde(default)]
    close_missing: bool,
    /// merge: input rows matching this condition delete the matching row (e.g. CDC deletes).
    #[serde(default)]
    delete_when: Option<String>,
}

fn lakehouse_sink(sc: &StepCtx, df: DataFrame) -> R<SinkPlan> {
    use crate::lakehouse::{DeltaMode, DeltaSink};
    let cfg: LakehouseSink = config(sc.step)?;
    let table = sc.params.substitute_text(&cfg.table)?;
    let wh = warehouse(sc)?;
    let url = wh.table_url(&table)?;
    let keyed = matches!(cfg.mode, DeltaMode::Merge | DeltaMode::Scd2);
    match (keyed, cfg.keys.is_empty()) {
        (true, true) => return Err("modes merge and scd2 need `keys`".into()),
        (false, false) => return Err("`keys` only applies to modes merge and scd2".into()),
        _ => {}
    }
    if cfg.mode != DeltaMode::Merge && cfg.delete_when.is_some() {
        return Err("`delete_when` only applies to mode: merge".into());
    }
    if let Some(d) = &cfg.delete_when {
        expr(sc, &df, d)?;
    }
    if cfg.mode != DeltaMode::Scd2 && (!cfg.track.is_empty() || cfg.close_missing) {
        return Err("`track` and `close_missing` only apply to mode: scd2".into());
    }
    for c in cfg.keys.iter().chain(&cfg.partition_by).chain(&cfg.track) {
        require_column(&df, c)?;
    }
    if cfg.mode == DeltaMode::Scd2 {
        for c in crate::lakehouse::SCD2_COLUMNS {
            if df.schema().fields().iter().any(|f| f.name() == c) {
                return Err(format!("mode: scd2 adds the column `{c}`; the input must not have it"));
            }
        }
    }
    // For remote tables, the URL stands in for a path in reports and overlap checks.
    let target = wh.table_path(&table).unwrap_or_else(|_| PathBuf::from(url.as_str()));
    if wh.is_local() && cfg.mode == DeltaMode::ErrorIfExists && target.join("_delta_log").exists() {
        return Err(format!("table `{table}` exists and mode is error_if_exists"));
    }
    let df_schema = std::sync::Arc::new(df.schema().as_arrow().clone());
    let delta = DeltaSink {
        table: table.clone(),
        url,
        mode: cfg.mode,
        keys: cfg.keys,
        partition_by: cfg.partition_by,
        add_columns: cfg.on_schema_change == OnSchemaChange::AddColumns,
        track: cfg.track,
        close_missing: cfg.close_missing,
        delete_when: cfg.delete_when.map(|d| sc.params.substitute_sql(&d)).transpose()?,
        ctx: sc.ctx.clone(),
    };
    Ok(SinkPlan {
        step: sc.step.id.clone(),
        df,
        format: FileFormat::Parquet,
        target,
        mode: WriteMode::Append,
        partition_by: vec![],
        single_file: false,
        csv_header: false,
        csv_delimiter: b',',
        run_id: sc.run_id.to_string(),
        staged: Some(staged(sc, &df_schema, Box::new(delta))),
    })
}

fn staged(
    sc: &StepCtx,
    schema: &datafusion::arrow::datatypes::SchemaRef,
    sink: Box<dyn crate::sink::StagedSink>,
) -> crate::sink::Staged {
    crate::sink::Staged {
        sink,
        dir: sc.scratch.join(format!("sink-{}", sc.step.id)),
        schema: schema.clone(),
        ctx: sc.ctx.clone(),
    }
}

// ---------------------------------------------------------------- postgres

fn connection_url(sc: &StepCtx, kind: &str) -> R<(String, String)> {
    let name = sc.step.connection.as_deref().ok_or_else(|| format!("this step needs `connection: <name>` ({kind})"))?;
    let conn = sc.connections.connections.get(name).ok_or_else(|| {
        let known: Vec<&str> = sc.connections.connections.keys().map(String::as_str).collect();
        if known.is_empty() {
            format!("unknown connection `{name}`: no connections file loaded (pass --connections <file>)")
        } else {
            format!("unknown connection `{name}`; known: {}", known.join(", "))
        }
    })?;
    if conn.kind != kind {
        return Err(format!("connection `{name}` has type `{}`, this step needs `{kind}`", conn.kind));
    }
    Ok((name.to_string(), conn.resolved_url().map_err(|e| format!("connection `{name}`: {e}"))?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Incremental {
    /// A column that grows with new rows: an id, or a modification time.
    column: String,
    /// Lower bound (exclusive) for the first run.
    #[serde(default)]
    initial: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PostgresSource {
    #[serde(default)]
    table: Option<String>,
    /// A `SELECT` statement; parameters are substituted as SQL literals.
    #[serde(default)]
    query: Option<String>,
    #[serde(default)]
    incremental: Option<Incremental>,
    #[serde(default)]
    partition: Option<crate::postgres::Partitioning>,
}

async fn postgres_source(sc: &StepCtx<'_>) -> R<(DataFrame, Option<crate::state::Watermark>)> {
    use crate::postgres::{PgTable, after, quote_ident};
    let cfg: PostgresSource = config(sc.step)?;
    let (_, url) = connection_url(sc, "postgres")?;
    let table = cfg.table.as_deref().map(|t| sc.params.substitute_text(t)).transpose()?;
    let mut base = match (&table, &cfg.query) {
        (Some(t), None) => format!("SELECT * FROM {}", quote_ident(t)),
        (None, Some(q)) => sc.params.substitute_sql(q)?.trim().trim_end_matches(';').to_string(),
        _ => return Err("set exactly one of `table` or `query`".into()),
    };
    let mut watermark = None;
    if let Some(inc) = &cfg.incremental {
        // Read the window (saved, upper]: `upper` is fixed now, so rows arriving during the
        // run are left for the next one, and the saved value is exactly what was read.
        let client = crate::postgres::connect(&url).await.map_err(|e| e.to_string())?;
        let col = quote_ident(&inc.column);
        let lower = match sc.watermark {
            Some(w) if w.column == inc.column => Some(w.value.clone()),
            _ => inc.initial.as_ref().map(|v| sc.params.substitute_text(v)).transpose()?,
        };
        let lower_sql = lower.as_ref().map(|l| format!(" WHERE {}", after(&inc.column, l))).unwrap_or_default();
        let row = client
            .query_one(&format!("SELECT max({col})::text FROM ({base}) AS q{lower_sql}"), &[])
            .await
            .map_err(|e| format!("incremental: {e}"))?;
        let upper: Option<String> = row.get(0);
        let mut conds = Vec::new();
        conds.extend(lower.as_ref().map(|l| after(&inc.column, l)));
        match &upper {
            Some(u) => {
                conds.push(format!("{col} <= {}", crate::postgres::quote_literal(u)));
                watermark = Some(crate::state::Watermark { column: inc.column.clone(), value: u.clone() });
            }
            // No new rows: read nothing, keep the saved watermark.
            None => conds.push("false".into()),
        }
        base = format!("SELECT * FROM ({base}) AS q WHERE {}", conds.join(" AND "));
    }
    let provider =
        PgTable::open(url, base, table.as_deref(), cfg.partition.clone()).await.map_err(|e| e.to_string())?;
    let df = sc.ctx.read_table(std::sync::Arc::new(provider)).map_err(df_err)?;
    Ok((df, watermark))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PostgresSink {
    table: String,
    #[serde(default)]
    mode: crate::postgres::PgMode,
    #[serde(default)]
    keys: Vec<String>,
    /// Create the table from the input schema when it does not exist.
    #[serde(default = "yes")]
    create_table: bool,
}

fn postgres_sink(sc: &StepCtx, df: DataFrame) -> R<SinkPlan> {
    use crate::postgres::{PgMode, PgSink};
    let cfg: PostgresSink = config(sc.step)?;
    let (conn, url) = connection_url(sc, "postgres")?;
    let table = sc.params.substitute_text(&cfg.table)?;
    match (cfg.mode, cfg.keys.is_empty()) {
        (PgMode::Merge, true) => return Err("mode: merge needs `keys`".into()),
        (m, false) if m != PgMode::Merge => return Err("`keys` only applies to mode: merge".into()),
        _ => {}
    }
    for c in &cfg.keys {
        require_column(&df, c)?;
    }
    let df_schema = std::sync::Arc::new(df.schema().as_arrow().clone());
    let pg = PgSink { url, table: table.clone(), mode: cfg.mode, keys: cfg.keys, create_table: cfg.create_table };
    Ok(SinkPlan {
        step: sc.step.id.clone(),
        df,
        format: FileFormat::Parquet,
        // Not a file: names the table in reports and in the overlap check between sinks.
        target: PathBuf::from(format!("postgres:/{conn}/{table}")),
        mode: WriteMode::Append,
        partition_by: vec![],
        single_file: false,
        csv_header: false,
        csv_delimiter: b',',
        run_id: sc.run_id.to_string(),
        staged: Some(staged(sc, &df_schema, Box::new(pg))),
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PostgresCdc {
    /// `schema.table` (default schema `public`).
    table: String,
    /// Replication slot owned by this step: advancing it consumes the changes of every table.
    slot: String,
    /// Create the slot on the first run.
    #[serde(default = "yes")]
    create_slot: bool,
}

async fn postgres_cdc(sc: &StepCtx<'_>) -> R<DataFrame> {
    let cfg: PostgresCdc = config(sc.step)?;
    if !cfg.slot.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_') || cfg.slot.is_empty() {
        return Err("slot names use lowercase letters, digits and `_`".into());
    }
    let (_, url) = connection_url(sc, "postgres")?;
    // Only runs create slots: a slot keeps WAL on the server until it is consumed.
    let running = sc.shared.is_some();
    let (table, upto) =
        crate::cdc::CdcTable::open(url.clone(), cfg.slot.clone(), &cfg.table, running && cfg.create_slot)
            .await
            .map_err(|e| e.to_string())?;
    if let (true, Some(upto)) = (running, upto) {
        sc.after_commit.lock().expect("not poisoned").push(std::sync::Arc::new(crate::cdc::AdvanceSlot {
            url,
            slot: cfg.slot,
            upto,
        }));
    }
    sc.ctx.read_table(std::sync::Arc::new(table)).map_err(df_err)
}

// ---------------------------------------------------------------- kafka

#[derive(Deserialize, Default, Clone, Copy, PartialEq)]
#[serde(rename_all = "snake_case")]
enum KafkaStart {
    /// First run reads everything still retained.
    #[default]
    Earliest,
    /// First run reads nothing and only remembers where the topic ends.
    Latest,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KafkaSourceConfig {
    topic: String,
    #[serde(default)]
    format: crate::kafka::Format,
    /// For `format: json`: column name to type.
    #[serde(default)]
    columns: IndexMap<String, String>,
    #[serde(default)]
    start: KafkaStart,
}

const KAFKA_OFFSETS: &str = "__kafka_offsets";

async fn kafka_source(sc: &StepCtx<'_>) -> R<(DataFrame, Option<crate::state::Watermark>)> {
    let cfg: KafkaSourceConfig = config(sc.step)?;
    let (_, url) = connection_url(sc, "kafka")?;
    let topic = sc.params.substitute_text(&cfg.topic)?;
    let columns = cfg
        .columns
        .iter()
        .map(|(n, t)| parse_type(t).map(|t| Field::new(n, t, true)).map_err(|e| format!("column `{n}`: {e}")))
        .collect::<R<Vec<_>>>()?;
    let saved: Option<std::collections::BTreeMap<i32, i64>> = match sc.watermark {
        Some(w) if w.column == KAFKA_OFFSETS => {
            Some(serde_json::from_str(&w.value).map_err(|e| format!("saved offsets are unreadable: {e}"))?)
        }
        _ => None,
    };
    let (table, ends) = crate::kafka::KafkaTable::open(
        url,
        topic,
        cfg.format,
        columns,
        saved.as_ref(),
        cfg.start == KafkaStart::Latest,
    )
    .await
    .map_err(|e| e.to_string())?;
    let df = sc.ctx.read_table(std::sync::Arc::new(table)).map_err(df_err)?;
    let w = crate::state::Watermark { column: KAFKA_OFFSETS.into(), value: serde_json::to_string(&ends).expect("map") };
    Ok((df, Some(w)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KafkaSinkConfig {
    topic: String,
    /// Column used as the record key (same key, same partition).
    #[serde(default)]
    key: Option<String>,
}

fn kafka_sink(sc: &StepCtx, df: DataFrame) -> R<SinkPlan> {
    let cfg: KafkaSinkConfig = config(sc.step)?;
    let (conn, url) = connection_url(sc, "kafka")?;
    let topic = sc.params.substitute_text(&cfg.topic)?;
    if let Some(k) = &cfg.key {
        require_column(&df, k)?;
    }
    let schema = std::sync::Arc::new(df.schema().as_arrow().clone());
    let sink = crate::kafka::KafkaSink { url, topic: topic.clone(), key: cfg.key };
    Ok(SinkPlan {
        step: sc.step.id.clone(),
        df,
        format: FileFormat::Parquet,
        target: PathBuf::from(format!("kafka:/{conn}/{topic}")),
        mode: WriteMode::Append,
        partition_by: vec![],
        single_file: false,
        csv_header: false,
        csv_delimiter: b',',
        run_id: sc.run_id.to_string(),
        staged: Some(staged(sc, &schema, Box::new(sink))),
    })
}
