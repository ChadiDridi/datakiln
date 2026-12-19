//! Change data capture from PostgreSQL through a logical replication slot.
//!
//! The slot uses the built-in `test_decoding` plugin, so the source database needs only
//! `wal_level = logical` and a user with the REPLICATION attribute (no extension). A run
//! reads the changes up to the WAL position current when it is compiled with
//! `pg_logical_slot_peek_changes`, which does not consume them; the slot is advanced to that
//! position only after every sink has committed. A failed run therefore reads the same
//! changes again.
//!
//! Each change is a row: `__op` (`insert`, `update`, `delete`), `__seq` (order of the change
//! in this read), `__lsn`, `__xid`, then the table's columns as text (cast them with
//! `transform.cast`). Deletes carry the key columns only.

use crate::EngineError;
use crate::postgres::{connect, quote_literal};
use datafusion::arrow::array::{ArrayRef, Int64Builder, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::Session;
use datafusion::common::Result as DfResult;
use datafusion::datasource::{MemTable, TableProvider, TableType};
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::ExecutionPlan;
use std::sync::Arc;

#[derive(Debug, PartialEq)]
pub(crate) struct Change {
    pub table: String,
    pub op: &'static str,
    pub values: Vec<(String, Option<String>)>,
}

/// Parses one `test_decoding` line. `BEGIN`/`COMMIT` and unknown lines give `None`.
pub(crate) fn parse_change(line: &str) -> Option<Change> {
    let rest = line.strip_prefix("table ")?;
    let (table, rest) = split_ident_until(rest, ':')?;
    let rest = rest.strip_prefix(':')?.trim_start();
    let (op, rest) = [("INSERT:", "insert"), ("UPDATE:", "update"), ("DELETE:", "delete")]
        .iter()
        .find_map(|(tag, op)| rest.strip_prefix(tag).map(|r| (*op, r)))?;
    let mut rest = rest.trim_start();
    // An update that changed the key lists the old key, then the new tuple.
    if let Some(i) = rest.find("new-tuple:")
        && rest.starts_with("old-key:")
    {
        rest = rest[i + "new-tuple:".len()..].trim_start();
    }
    let mut values = Vec::new();
    if rest.starts_with("(no-tuple-data)") {
        return Some(Change { table: unquote_name(&table), op, values });
    }
    while !rest.is_empty() {
        let (name, r) = split_ident_until(rest, '[')?;
        let r = r.strip_prefix('[')?;
        let end = r.find("]:")?;
        let r = &r[end + 2..];
        let (value, r) = if let Some(q) = r.strip_prefix('\'') {
            let mut out = String::new();
            let mut chars = q.char_indices().peekable();
            let mut consumed = None;
            while let Some((i, c)) = chars.next() {
                if c == '\'' {
                    if let Some((_, '\'')) = chars.peek() {
                        out.push('\'');
                        chars.next();
                    } else {
                        consumed = Some(i + 1);
                        break;
                    }
                } else {
                    out.push(c);
                }
            }
            (Some(out), &q[consumed?..])
        } else {
            let end = r.find(' ').unwrap_or(r.len());
            let raw = &r[..end];
            (if raw == "null" { None } else { Some(raw.to_string()) }, &r[end..])
        };
        // Unchanged TOASTed values are not in the WAL record.
        let value = value.filter(|v| v != "unchanged-toast-datum");
        values.push((unquote_name(&name), value));
        rest = r.trim_start();
    }
    Some(Change { table: unquote_name(&table), op, values })
}

/// Splits at the first `stop` outside double quotes.
fn split_ident_until(s: &str, stop: char) -> Option<(String, &str)> {
    let mut in_quotes = false;
    for (i, c) in s.char_indices() {
        match c {
            '"' => in_quotes = !in_quotes,
            c if c == stop && !in_quotes => return Some((s[..i].to_string(), &s[i..])),
            _ => {}
        }
    }
    None
}

/// `public."My Table"` -> `public.My Table`; `"a""b"` -> `a"b`.
fn unquote_name(s: &str) -> String {
    let mut out = String::new();
    let mut in_quotes = false;
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '"' {
            if in_quotes && chars.peek() == Some(&'"') {
                out.push('"');
                chars.next();
            } else {
                in_quotes = !in_quotes;
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// The changes of one table in a slot, up to a fixed WAL position.
pub(crate) struct CdcTable {
    url: Arc<String>,
    slot: String,
    /// `schema.table`, as test_decoding prints it.
    table: String,
    upto: Option<String>,
    columns: Vec<String>,
    schema: SchemaRef,
}

impl std::fmt::Debug for CdcTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CdcTable").field("slot", &self.slot).field("table", &self.table).finish_non_exhaustive()
    }
}

const META: [&str; 4] = ["__op", "__seq", "__lsn", "__xid"];

impl CdcTable {
    /// Reads the table's columns and fixes the upper WAL position. With `create`, creates
    /// the slot when missing (changes before its creation are not captured).
    pub async fn open(
        url: String,
        slot: String,
        table: &str,
        create: bool,
    ) -> Result<(Self, Option<String>), EngineError> {
        let bad = |e: tokio_postgres::Error| EngineError::Other(format!("postgres cdc: {e}"));
        let client = connect(&url).await?;
        let (schema_name, name) = table.split_once('.').unwrap_or(("public", table));
        let rows = client
            .query(
                "SELECT column_name::text FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 \
                 ORDER BY ordinal_position",
                &[&schema_name, &name],
            )
            .await
            .map_err(bad)?;
        let columns: Vec<String> = rows.iter().map(|r| r.get(0)).collect();
        if columns.is_empty() {
            return Err(EngineError::Other(format!("postgres cdc: table `{table}` not found")));
        }
        if let Some(c) = columns.iter().find(|c| META.contains(&c.as_str())) {
            return Err(EngineError::Other(format!("postgres cdc: column `{c}` clashes with a change column")));
        }
        let exists = client
            .query_opt("SELECT plugin::text FROM pg_replication_slots WHERE slot_name = $1", &[&slot])
            .await
            .map_err(bad)?;
        match exists.map(|r| r.get::<_, String>(0)) {
            Some(p) if p == "test_decoding" => {}
            Some(p) => {
                return Err(EngineError::Other(format!("slot `{slot}` uses plugin `{p}`, not test_decoding")));
            }
            None if create => {
                client
                    .execute("SELECT pg_create_logical_replication_slot($1, 'test_decoding')", &[&slot])
                    .await
                    .map_err(bad)?;
            }
            None => {}
        }
        let slot_exists = client
            .query_opt("SELECT 1 FROM pg_replication_slots WHERE slot_name = $1", &[&slot])
            .await
            .map_err(bad)?
            .is_some();
        let upto: Option<String> = if slot_exists {
            Some(client.query_one("SELECT pg_current_wal_lsn()::text", &[]).await.map_err(bad)?.get(0))
        } else {
            None
        };
        let fields: Vec<Field> = [
            Field::new("__op", DataType::Utf8, false),
            Field::new("__seq", DataType::Int64, false),
            Field::new("__lsn", DataType::Utf8, false),
            Field::new("__xid", DataType::Utf8, false),
        ]
        .into_iter()
        .chain(columns.iter().map(|c| Field::new(c, DataType::Utf8, true)))
        .collect();
        let table = format!("{schema_name}.{name}");
        let t = Self {
            url: Arc::new(url),
            slot,
            table,
            upto: upto.clone(),
            columns,
            schema: Arc::new(Schema::new(fields)),
        };
        Ok((t, upto))
    }

    async fn read(&self) -> Result<RecordBatch, EngineError> {
        let mut op = StringBuilder::new();
        let mut seq = Int64Builder::new();
        let mut lsn = StringBuilder::new();
        let mut xid = StringBuilder::new();
        let mut cols: Vec<StringBuilder> = self.columns.iter().map(|_| StringBuilder::new()).collect();
        if let Some(upto) = &self.upto {
            let client = connect(&self.url).await?;
            let rows = client
                .query(
                    &format!(
                        "SELECT lsn::text, xid::text, data FROM pg_logical_slot_peek_changes({}, {}::pg_lsn, NULL)",
                        quote_literal(&self.slot),
                        quote_literal(upto)
                    ),
                    &[],
                )
                .await
                .map_err(|e| EngineError::Other(format!("postgres cdc: {e}")))?;
            let mut n = 0i64;
            for r in rows {
                let data: String = r.get(2);
                let Some(change) = parse_change(&data) else { continue };
                if change.table != self.table {
                    continue;
                }
                n += 1;
                op.append_value(change.op);
                seq.append_value(n);
                lsn.append_value(r.get::<_, String>(0));
                xid.append_value(r.get::<_, String>(1));
                for (i, c) in self.columns.iter().enumerate() {
                    let v = change.values.iter().find(|(name, _)| name == c).and_then(|(_, v)| v.as_deref());
                    cols[i].append_option(v);
                }
            }
        }
        let arrays: Vec<ArrayRef> =
            [Arc::new(op.finish()) as ArrayRef, Arc::new(seq.finish()), Arc::new(lsn.finish()), Arc::new(xid.finish())]
                .into_iter()
                .chain(cols.iter_mut().map(|b| Arc::new(b.finish()) as ArrayRef))
                .collect();
        RecordBatch::try_new(self.schema.clone(), arrays).map_err(|e| EngineError::Other(e.to_string()))
    }
}

#[async_trait::async_trait]
impl TableProvider for CdcTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let batch = self.read().await.map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?;
        MemTable::try_new(self.schema.clone(), vec![vec![batch]])?.scan(state, projection, filters, limit).await
    }
}

/// Moves the slot past the changes a successful run has read.
pub(crate) struct AdvanceSlot {
    pub url: String,
    pub slot: String,
    pub upto: String,
}

#[async_trait::async_trait]
impl crate::sink::AfterCommit for AdvanceSlot {
    async fn run(&self) -> Result<(), EngineError> {
        let client = connect(&self.url).await?;
        client
            .execute("SELECT pg_replication_slot_advance($1, $2::text::pg_lsn)", &[&self.slot, &self.upto])
            .await
            .map_err(|e| EngineError::Other(format!("postgres cdc: advance slot `{}`: {e}", self.slot)))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(pairs: &[(&str, Option<&str>)]) -> Vec<(String, Option<String>)> {
        pairs.iter().map(|(k, v)| (k.to_string(), v.map(str::to_string))).collect()
    }

    #[test]
    fn parses_test_decoding() {
        assert_eq!(parse_change("BEGIN 750"), None);
        assert_eq!(
            parse_change(
                "table public.t: INSERT: id[integer]:1 name[text]:'it''s a b' ts[timestamp without time zone]:'2026-01-01 10:00:00' n[numeric]:null"
            ),
            Some(Change {
                table: "public.t".into(),
                op: "insert",
                values: v(&[
                    ("id", Some("1")),
                    ("name", Some("it's a b")),
                    ("ts", Some("2026-01-01 10:00:00")),
                    ("n", None)
                ])
            })
        );
        assert_eq!(
            parse_change("table public.t: UPDATE: old-key: id[integer]:1 new-tuple: id[integer]:5 name[text]:'x'")
                .unwrap()
                .values,
            v(&[("id", Some("5")), ("name", Some("x"))])
        );
        assert_eq!(parse_change("table public.t: DELETE: id[integer]:2").unwrap().op, "delete");
        let q = parse_change(r#"table "My Schema"."T 1": INSERT: "a b"[text]:'v' big[text]:unchanged-toast-datum"#)
            .unwrap();
        assert_eq!(q.table, "My Schema.T 1");
        assert_eq!(q.values, v(&[("a b", Some("v")), ("big", None)]));
        assert_eq!(parse_change("table public.t: DELETE: (no-tuple-data)").unwrap().values, vec![]);
    }
}
