//! Kafka (and Kafka-compatible brokers such as Redpanda) source and sink.
//!
//! Source: each run reads every partition from the saved offset to the end offset seen
//! when the run is compiled, so a run reads a fixed batch of records. The end offsets are
//! saved only after every sink has committed; a failed run reads the same records again.
//! Records are text, or JSON objects decoded into declared columns.
//!
//! Sink: at commit, each row is produced as a JSON object, keyed by a column if given
//! (rows with the same key go to the same partition). Delivery is at least once: a failure
//! part way through producing leaves the records already sent.

use crate::EngineError;
use datafusion::arrow::array::{
    Array, ArrayRef, Int32Builder, Int64Builder, RecordBatch, StringBuilder, TimestampMillisecondBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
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
use rskafka::client::partition::{Compression, OffsetAt, UnknownTopicHandling};
use rskafka::client::{Client, ClientBuilder};
use rskafka::record::Record;
use std::collections::BTreeMap;
use std::sync::Arc;

fn kerr(e: impl std::fmt::Display) -> EngineError {
    EngineError::Other(format!("kafka: {e}"))
}

/// `kafka://host:port[,host:port]` to a broker list.
pub(crate) fn brokers(url: &str) -> Result<Vec<String>, EngineError> {
    let rest = url.strip_prefix("kafka://").ok_or_else(|| kerr("connection URLs look like kafka://host:port"))?;
    Ok(rest.trim_end_matches('/').split(',').map(str::to_string).collect())
}

pub(crate) async fn client(url: &str) -> Result<Client, EngineError> {
    let b = brokers(url)?;
    tokio::time::timeout(std::time::Duration::from_secs(15), ClientBuilder::new(b).build())
        .await
        .map_err(|_| kerr("no connection to the brokers within 15 s"))?
        .map_err(kerr)
}

pub(crate) async fn partitions(c: &Client, topic: &str) -> Result<Vec<i32>, EngineError> {
    let topics = c.list_topics().await.map_err(kerr)?;
    let t = topics.into_iter().find(|t| t.name == topic).ok_or_else(|| kerr(format!("topic `{topic}` not found")))?;
    Ok(t.partitions.into_iter().collect())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Format {
    /// `value` column holding the record as text.
    #[default]
    Text,
    /// JSON objects decoded into the declared `columns`.
    Json,
}

/// The records of a topic between fixed offsets.
pub(crate) struct KafkaTable {
    url: Arc<String>,
    topic: String,
    /// partition -> [start, end)
    ranges: Vec<(i32, i64, i64)>,
    format: Format,
    /// For JSON: the declared columns.
    value_schema: SchemaRef,
    schema: SchemaRef,
}

impl std::fmt::Debug for KafkaTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaTable").field("topic", &self.topic).field("ranges", &self.ranges).finish_non_exhaustive()
    }
}

const META: [&str; 4] = ["__key", "__partition", "__offset", "__timestamp"];

impl KafkaTable {
    /// Fixes the offsets to read. `saved` maps partitions to the next offset to read.
    /// Returns the table and the end offsets, to save after the run commits.
    pub async fn open(
        url: String,
        topic: String,
        format: Format,
        columns: Vec<Field>,
        saved: Option<&BTreeMap<i32, i64>>,
        from_latest: bool,
    ) -> Result<(Self, BTreeMap<i32, i64>), EngineError> {
        let c = client(&url).await?;
        let mut ranges = Vec::new();
        let mut ends = BTreeMap::new();
        for p in partitions(&c, &topic).await? {
            let pc = c.partition_client(topic.clone(), p, UnknownTopicHandling::Error).await.map_err(kerr)?;
            let earliest = pc.get_offset(OffsetAt::Earliest).await.map_err(kerr)?;
            let end = pc.get_offset(OffsetAt::Latest).await.map_err(kerr)?;
            let start = match saved.and_then(|s| s.get(&p)) {
                // Records removed by retention since the last run are skipped.
                Some(&o) => o.max(earliest),
                None if from_latest => end,
                None => earliest,
            };
            ranges.push((p, start, end));
            ends.insert(p, end);
        }
        if let Some(c) = columns.iter().find(|f| META.contains(&f.name().as_str())) {
            return Err(kerr(format!("column `{}` clashes with a record column", c.name())));
        }
        let value_fields: Vec<Field> = match format {
            Format::Text => vec![Field::new("value", DataType::Utf8, true)],
            Format::Json if columns.is_empty() => return Err(kerr("format: json needs `columns`")),
            Format::Json => columns,
        };
        let meta = [
            Field::new("__key", DataType::Utf8, true),
            Field::new("__partition", DataType::Int32, false),
            Field::new("__offset", DataType::Int64, false),
            Field::new("__timestamp", DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())), false),
        ];
        let value_schema = Arc::new(Schema::new(value_fields.clone()));
        let schema = Arc::new(Schema::new(value_fields.into_iter().chain(meta).collect::<Vec<_>>()));
        Ok((Self { url: Arc::new(url), topic, ranges, format, value_schema, schema }, ends))
    }
}

#[async_trait::async_trait]
impl TableProvider for KafkaTable {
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
        let partitions: Vec<Arc<dyn PartitionStream>> = self
            .ranges
            .iter()
            .filter(|(_, s, e)| s < e)
            .map(|&(p, start, end)| {
                Arc::new(KafkaPartition {
                    url: self.url.clone(),
                    topic: self.topic.clone(),
                    partition: p,
                    start,
                    end,
                    format: self.format,
                    value_schema: self.value_schema.clone(),
                    schema: self.schema.clone(),
                }) as Arc<dyn PartitionStream>
            })
            .collect();
        if partitions.is_empty() {
            let empty = datafusion::datasource::MemTable::try_new(self.schema.clone(), vec![vec![]])?;
            return empty.scan(_state, projection, &[], limit).await;
        }
        Ok(Arc::new(StreamingTableExec::try_new(
            self.schema.clone(),
            partitions,
            projection,
            Vec::new(),
            false,
            limit,
        )?))
    }
}

#[derive(Debug)]
struct KafkaPartition {
    url: Arc<String>,
    topic: String,
    partition: i32,
    start: i64,
    end: i64,
    format: Format,
    value_schema: SchemaRef,
    schema: SchemaRef,
}

impl PartitionStream for KafkaPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let (mut tx, rx) = futures::channel::mpsc::channel::<DfResult<RecordBatch>>(2);
        let p = KafkaPartition {
            url: self.url.clone(),
            topic: self.topic.clone(),
            value_schema: self.value_schema.clone(),
            schema: self.schema.clone(),
            ..*self
        };
        tokio::spawn(async move {
            if let Err(e) = p.read(&mut tx).await {
                let _ = tx.send(Err(DataFusionError::External(Box::new(e)))).await;
            }
        });
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), rx))
    }
}

impl KafkaPartition {
    async fn read(&self, tx: &mut futures::channel::mpsc::Sender<DfResult<RecordBatch>>) -> Result<(), EngineError> {
        let c = client(&self.url).await?;
        let pc =
            c.partition_client(self.topic.clone(), self.partition, UnknownTopicHandling::Error).await.map_err(kerr)?;
        let mut offset = self.start;
        while offset < self.end {
            let (records, _high) = pc.fetch_records(offset, 1..8_000_000, 1_000).await.map_err(kerr)?;
            let records: Vec<_> = records.into_iter().filter(|r| r.offset >= offset && r.offset < self.end).collect();
            let Some(last) = records.last().map(|r| r.offset) else {
                // Offsets can have gaps (transactions, compaction): stop at an empty fetch
                // once nothing more is readable below `end`.
                break;
            };
            offset = last + 1;
            let batch = self.decode(&records)?;
            if tx.send(Ok(batch)).await.is_err() {
                return Ok(());
            }
        }
        Ok(())
    }

    fn decode(&self, records: &[rskafka::record::RecordAndOffset]) -> Result<RecordBatch, EngineError> {
        let mut key = StringBuilder::new();
        let mut part = Int32Builder::new();
        let mut off = Int64Builder::new();
        let mut ts = TimestampMillisecondBuilder::new().with_timezone("UTC");
        for r in records {
            key.append_option(r.record.key.as_deref().map(String::from_utf8_lossy));
            part.append_value(self.partition);
            off.append_value(r.offset);
            ts.append_value(r.record.timestamp.timestamp_millis());
        }
        let values: Vec<ArrayRef> = match self.format {
            Format::Text => {
                let mut v = StringBuilder::new();
                for r in records {
                    v.append_option(r.record.value.as_deref().map(String::from_utf8_lossy));
                }
                vec![Arc::new(v.finish())]
            }
            Format::Json => {
                let mut d = datafusion::arrow::json::ReaderBuilder::new(self.value_schema.clone())
                    .build_decoder()
                    .map_err(kerr)?;
                for r in records {
                    let v = r.record.value.as_deref().unwrap_or(b"null");
                    let bad = |e: datafusion::arrow::error::ArrowError| {
                        kerr(format!(
                            "record at partition {} offset {} is not valid JSON for the columns: {e}",
                            self.partition, r.offset
                        ))
                    };
                    let n = d.decode(v).map_err(bad)?;
                    if n != v.len() {
                        return Err(kerr(format!(
                            "record at partition {} offset {}: trailing data",
                            self.partition, r.offset
                        )));
                    }
                    d.decode(b"\n").map_err(bad)?;
                }
                let batch =
                    d.flush().map_err(kerr)?.unwrap_or_else(|| RecordBatch::new_empty(self.value_schema.clone()));
                batch.columns().to_vec()
            }
        };
        let arrays: Vec<ArrayRef> = values
            .into_iter()
            .chain([
                Arc::new(key.finish()) as ArrayRef,
                Arc::new(part.finish()),
                Arc::new(off.finish()),
                Arc::new(ts.finish()),
            ])
            .collect();
        RecordBatch::try_new(self.schema.clone(), arrays).map_err(kerr)
    }
}

/// Produces rows as JSON records at commit time.
pub(crate) struct KafkaSink {
    pub url: String,
    pub topic: String,
    pub key: Option<String>,
}

#[async_trait::async_trait]
impl crate::sink::StagedSink for KafkaSink {
    async fn commit(&self, input: DataFrame) -> Result<(), EngineError> {
        let c = client(&self.url).await?;
        let parts = partitions(&c, &self.topic).await?;
        let mut clients = Vec::new();
        for p in &parts {
            clients.push(c.partition_client(self.topic.clone(), *p, UnknownTopicHandling::Error).await.map_err(kerr)?);
        }
        let mut stream = input.execute_stream().await?;
        let mut next = 0usize;
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            let keys: Option<Vec<Option<String>>> = match &self.key {
                Some(k) => {
                    let col = batch.column_by_name(k).ok_or_else(|| kerr(format!("no column `{k}`")))?;
                    let s = datafusion::arrow::compute::cast(col, &DataType::Utf8).map_err(kerr)?;
                    let s = s.as_any().downcast_ref::<datafusion::arrow::array::StringArray>().expect("utf8");
                    Some((0..s.len()).map(|i| s.is_valid(i).then(|| s.value(i).to_string())).collect())
                }
                None => None,
            };
            let mut buf = Vec::new();
            {
                let mut w = datafusion::arrow::json::LineDelimitedWriter::new(&mut buf);
                w.write(&batch).map_err(kerr)?;
                w.finish().map_err(kerr)?;
            }
            let mut per_partition: Vec<Vec<Record>> = vec![Vec::new(); parts.len()];
            let now = chrono::Utc::now();
            for (i, line) in buf.split(|b| *b == b'\n').filter(|l| !l.is_empty()).enumerate() {
                let key = keys.as_ref().and_then(|k| k[i].clone());
                let slot = match &key {
                    // Stable across runs and processes (not the std hasher, which is seeded).
                    Some(k) => (fnv1a(k.as_bytes()) % parts.len() as u64) as usize,
                    None => {
                        next = (next + 1) % parts.len();
                        next
                    }
                };
                per_partition[slot].push(Record {
                    key: key.map(String::into_bytes),
                    value: Some(line.to_vec()),
                    headers: BTreeMap::new(),
                    timestamp: now,
                });
            }
            for (i, records) in per_partition.into_iter().enumerate() {
                for chunk in records.chunks(1000) {
                    clients[i].produce(chunk.to_vec(), Compression::Lz4).await.map_err(kerr)?;
                }
            }
        }
        Ok(())
    }
}

fn fnv1a(b: &[u8]) -> u64 {
    b.iter().fold(0xcbf29ce484222325u64, |h, x| (h ^ *x as u64).wrapping_mul(0x100000001b3))
}
