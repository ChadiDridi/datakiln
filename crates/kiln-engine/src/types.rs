//! Datakiln type names to Arrow types.

use datafusion::arrow::datatypes::{DataType, TimeUnit};

/// Parses a Datakiln type name: `boolean`, `int16`, `int32`, `int64`, `float32`, `float64`,
/// `decimal(p, s)`, `string`, `binary`, `date`, `time`, `timestamp`, `timestamptz`.
pub fn parse_type(s: &str) -> Result<DataType, String> {
    let t = s.trim().to_ascii_lowercase();
    let t = t.as_str();
    Ok(match t {
        "boolean" | "bool" => DataType::Boolean,
        "int8" => DataType::Int8,
        "int16" | "smallint" => DataType::Int16,
        "int32" | "int" | "integer" => DataType::Int32,
        "int64" | "bigint" | "long" => DataType::Int64,
        "float32" | "float" | "real" => DataType::Float32,
        "float64" | "double" => DataType::Float64,
        "string" | "text" | "varchar" => DataType::Utf8,
        "binary" => DataType::Binary,
        "date" => DataType::Date32,
        "time" => DataType::Time64(TimeUnit::Microsecond),
        "timestamp" => DataType::Timestamp(TimeUnit::Microsecond, None),
        "timestamptz" => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        _ => {
            if let Some(args) = t.strip_prefix("decimal(").and_then(|r| r.strip_suffix(')')) {
                let (p, sc) = args.split_once(',').ok_or_else(|| format!("expected decimal(p, s), got `{s}`"))?;
                let p: u8 = p.trim().parse().map_err(|_| format!("bad precision in `{s}`"))?;
                let sc: i8 = sc.trim().parse().map_err(|_| format!("bad scale in `{s}`"))?;
                if p == 0 || p > 76 || sc < 0 || sc as u8 > p {
                    return Err(format!("invalid decimal precision or scale in `{s}`"));
                }
                if p <= 38 { DataType::Decimal128(p, sc) } else { DataType::Decimal256(p, sc) }
            } else {
                return Err(format!("unknown type `{s}`"));
            }
        }
    })
}

pub(crate) fn is_string(t: &DataType) -> bool {
    matches!(t, DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_types() {
        assert_eq!(parse_type("decimal(12, 3)").unwrap(), DataType::Decimal128(12, 3));
        assert_eq!(parse_type("Decimal(50,2)").unwrap(), DataType::Decimal256(50, 2));
        assert_eq!(parse_type("date").unwrap(), DataType::Date32);
        assert!(parse_type("decimal(3,4)").is_err());
        assert!(parse_type("nope").is_err());
    }
}
