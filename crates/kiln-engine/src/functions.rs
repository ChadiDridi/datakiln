//! Datakiln function library, registered in every session.
//!
//! - `try_to_date(text, format)` and `try_to_timestamp(text, format)`: parse with a format,
//!   returning null instead of failing. The format is strftime (`%d/%m/%Y`) or, when it has
//!   no `%`, a Java pattern (`dd/MM/yyyy`) as used in Talend and Informatica jobs.
//! - `dk_assert(step, message)`: internal. Returns true, or fails the query with the first
//!   non-null message. Used for `on_error: fail`.

use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, Date32Array, StringArray, TimestampMicrosecondArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::{Result, ScalarValue, exec_err};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::prelude::SessionContext;
use std::sync::Arc;

pub(crate) fn register_all(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::from(ParseTemporal::new(Temporal::Date)));
    ctx.register_udf(ScalarUDF::from(ParseTemporal::new(Temporal::Timestamp)));
    ctx.register_udf(ScalarUDF::from(Assert::new()));
}

/// Converts a Java `SimpleDateFormat`/`DateTimeFormatter` pattern to strftime. Patterns that
/// already contain `%` are returned unchanged.
pub fn to_strftime(pattern: &str) -> String {
    if pattern.contains('%') {
        return pattern.to_string();
    }
    let chars: Vec<char> = pattern.chars().collect();
    let mut out = String::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c == '\'' {
            // Quoted literal; '' is a single quote.
            i += 1;
            if i < chars.len() && chars[i] == '\'' {
                out.push('\'');
                i += 1;
                continue;
            }
            while i < chars.len() && chars[i] != '\'' {
                out.push(chars[i]);
                i += 1;
            }
            i += 1;
            continue;
        }
        let mut n = 1;
        while i + n < chars.len() && chars[i + n] == c {
            n += 1;
        }
        let spec = match (c, n) {
            ('y' | 'u', 2) => "%y".to_string(),
            ('y' | 'u', _) => "%Y".to_string(),
            ('M', 1..=2) => "%m".to_string(),
            ('M', 3) => "%b".to_string(),
            ('M', _) => "%B".to_string(),
            ('d', _) => "%d".to_string(),
            ('H', _) => "%H".to_string(),
            ('h', _) => "%I".to_string(),
            ('m', _) => "%M".to_string(),
            ('s', _) => "%S".to_string(),
            ('S', 1..=3) => "%3f".to_string(),
            ('S', 4..=6) => "%6f".to_string(),
            ('S', _) => "%9f".to_string(),
            ('a', _) => "%p".to_string(),
            ('E', 1..=3) => "%a".to_string(),
            ('E', _) => "%A".to_string(),
            ('Z' | 'X' | 'x', _) => "%z".to_string(),
            ('%', _) => "%%".repeat(n),
            _ => std::iter::repeat_n(c, n).collect(),
        };
        out.push_str(&spec);
        i += n;
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Temporal {
    Date,
    Timestamp,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ParseTemporal {
    kind: Temporal,
    signature: Signature,
}

impl ParseTemporal {
    fn new(kind: Temporal) -> Self {
        Self { kind, signature: Signature::any(2, Volatility::Immutable) }
    }
}

fn scalar_string(v: &ColumnarValue, what: &str) -> Result<Option<String>> {
    match v {
        ColumnarValue::Scalar(ScalarValue::Utf8(s) | ScalarValue::Utf8View(s) | ScalarValue::LargeUtf8(s)) => {
            Ok(s.clone())
        }
        _ => exec_err!("{what} must be a constant string"),
    }
}

impl ScalarUDFImpl for ParseTemporal {
    fn name(&self) -> &str {
        match self.kind {
            Temporal::Date => "try_to_date",
            Temporal::Timestamp => "try_to_timestamp",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(match self.kind {
            Temporal::Date => DataType::Date32,
            Temporal::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let Some(format) = scalar_string(&args.args[1], "format")? else {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from(self.return_type(&[])?)?));
        };
        let format = to_strftime(&format);
        let input = args.args[0].to_array(args.number_rows)?;
        let input = cast(&input, &DataType::Utf8)?;
        let input = input.as_any().downcast_ref::<StringArray>().expect("cast to Utf8");
        let out: ArrayRef = match self.kind {
            Temporal::Date => {
                const EPOCH_DAYS_FROM_CE: i32 = 719_163;
                Arc::new(
                    input
                        .iter()
                        .map(|v| {
                            v.and_then(|s| chrono::NaiveDate::parse_from_str(s.trim(), &format).ok())
                                .map(|d| chrono::Datelike::num_days_from_ce(&d) - EPOCH_DAYS_FROM_CE)
                        })
                        .collect::<Date32Array>(),
                )
            }
            Temporal::Timestamp => Arc::new(
                input
                    .iter()
                    .map(|v| {
                        v.and_then(|s| chrono::NaiveDateTime::parse_from_str(s.trim(), &format).ok())
                            .map(|t| t.and_utc().timestamp_micros())
                    })
                    .collect::<TimestampMicrosecondArray>(),
            ),
        };
        Ok(ColumnarValue::Array(out))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Assert {
    signature: Signature,
}

impl Assert {
    fn new() -> Self {
        // Volatile so the optimizer never folds or moves it.
        Self { signature: Signature::any(2, Volatility::Volatile) }
    }
}

impl ScalarUDFImpl for Assert {
    fn name(&self) -> &str {
        "dk_assert"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let step = scalar_string(&args.args[0], "step")?.unwrap_or_default();
        let messages = args.args[1].to_array(args.number_rows)?;
        let messages = cast(&messages, &DataType::Utf8)?;
        let messages = messages.as_any().downcast_ref::<StringArray>().expect("cast to Utf8");
        let failed = messages.len() - messages.null_count();
        if let Some(first) = messages.iter().flatten().next() {
            return exec_err!(
                "step `{step}` rejected {failed} row(s) in a batch and has on_error: fail. First: {first}. \
                 Connect its `reject` port or set on_error: reject or drop"
            );
        }
        Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(vec![true; args.number_rows]))))
    }
}

/// `keep(ok)`: returns `ok` unchanged and counts the rows where it is false, i.e. the rows
/// a filter on it drops. Built per step (never registered by name) so a run can report how
/// many rows each `on_error: drop` step removed, from the execution that wrote the data.
#[derive(Debug)]
pub(crate) struct CountDropped {
    step: String,
    counter: Arc<std::sync::atomic::AtomicU64>,
    signature: Signature,
}

impl CountDropped {
    pub(crate) fn new(step: &str, counter: Arc<std::sync::atomic::AtomicU64>) -> Self {
        Self { step: step.to_string(), counter, signature: Signature::any(1, Volatility::Volatile) }
    }
}

impl PartialEq for CountDropped {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.counter, &other.counter)
    }
}

impl Eq for CountDropped {}

impl std::hash::Hash for CountDropped {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.step.hash(state);
    }
}

impl ScalarUDFImpl for CountDropped {
    fn name(&self) -> &str {
        "dk_count_dropped"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let keep = args.args[0].to_array(args.number_rows)?;
        let flags = keep.as_any().downcast_ref::<BooleanArray>().expect("boolean argument");
        let dropped = flags.len() - flags.true_count();
        self.counter.fetch_add(dropped as u64, std::sync::atomic::Ordering::Relaxed);
        Ok(ColumnarValue::Array(keep))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn java_patterns() {
        assert_eq!(to_strftime("dd/MM/yyyy"), "%d/%m/%Y");
        assert_eq!(to_strftime("yyyy-MM-dd'T'HH:mm:ss.SSS"), "%Y-%m-%dT%H:%M:%S.%3f");
        assert_eq!(to_strftime("dd-MMM-yy"), "%d-%b-%y");
        assert_eq!(to_strftime("%d/%m/%Y"), "%d/%m/%Y");
        assert_eq!(to_strftime("HH'h'mm"), "%Hh%M");
    }
}
