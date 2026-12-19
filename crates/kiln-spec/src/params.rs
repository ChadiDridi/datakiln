//! Typed pipeline parameters and `${name}` substitution.
//!
//! In SQL expressions, parameters become typed SQL literals (strings are quoted and escaped),
//! never raw text, so a parameter value cannot inject SQL. In paths they become plain text.

use crate::{Diagnostic, ParamType, PipelineSpec, SpecError};
use indexmap::IndexMap;

#[derive(Debug, Clone, PartialEq)]
pub enum ParamValue {
    String(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    /// ISO date, `YYYY-MM-DD`.
    Date(String),
}

impl ParamValue {
    fn parse(ty: ParamType, raw: &str) -> Result<Self, String> {
        match ty {
            ParamType::String => Ok(Self::String(raw.to_string())),
            ParamType::Int => raw.trim().parse().map(Self::Int).map_err(|_| format!("`{raw}` is not an integer")),
            ParamType::Float => {
                let v: f64 = raw.trim().parse().map_err(|_| format!("`{raw}` is not a number"))?;
                if v.is_finite() { Ok(Self::Float(v)) } else { Err(format!("`{raw}` is not finite")) }
            }
            ParamType::Bool => match raw.trim() {
                "true" => Ok(Self::Bool(true)),
                "false" => Ok(Self::Bool(false)),
                _ => Err(format!("`{raw}` is not true or false")),
            },
            ParamType::Date => {
                let ok = raw.len() == 10
                    && raw
                        .bytes()
                        .enumerate()
                        .all(|(i, c)| if i == 4 || i == 7 { c == b'-' } else { c.is_ascii_digit() });
                if ok { Ok(Self::Date(raw.to_string())) } else { Err(format!("`{raw}` is not a date (YYYY-MM-DD)")) }
            }
        }
    }

    fn from_json(ty: ParamType, v: &serde_json::Value) -> Result<Self, String> {
        match v {
            serde_json::Value::String(s) => Self::parse(ty, s),
            serde_json::Value::Number(_) | serde_json::Value::Bool(_) => Self::parse(ty, &v.to_string()),
            _ => Err(format!("unsupported default value {v}")),
        }
    }

    /// The value as a SQL literal.
    pub fn to_sql_literal(&self) -> String {
        match self {
            Self::String(s) => format!("'{}'", s.replace('\'', "''")),
            Self::Int(i) => i.to_string(),
            Self::Float(f) => format!("{f:?}"),
            Self::Bool(b) => b.to_string(),
            Self::Date(d) => format!("DATE '{d}'"),
        }
    }

    /// The value as plain text, for paths and file names.
    pub fn to_text(&self) -> String {
        match self {
            Self::String(s) | Self::Date(s) => s.clone(),
            Self::Int(i) => i.to_string(),
            Self::Float(f) => f.to_string(),
            Self::Bool(b) => b.to_string(),
        }
    }
}

/// Resolved parameter values.
#[derive(Debug, Clone, Default)]
pub struct Params(pub IndexMap<String, ParamValue>);

impl Params {
    /// Replaces `${name}` with SQL literals.
    pub fn substitute_sql(&self, text: &str) -> Result<String, String> {
        self.substitute(text, ParamValue::to_sql_literal)
    }

    /// Replaces `${name}` with plain text.
    pub fn substitute_text(&self, text: &str) -> Result<String, String> {
        self.substitute(text, ParamValue::to_text)
    }

    fn substitute(&self, text: &str, render: impl Fn(&ParamValue) -> String) -> Result<String, String> {
        let mut out = String::with_capacity(text.len());
        let mut rest = text;
        while let Some(start) = rest.find("${") {
            out.push_str(&rest[..start]);
            let after = &rest[start + 2..];
            let end = after.find('}').ok_or_else(|| format!("unclosed `${{` in `{text}`"))?;
            let name = after[..end].trim();
            let value = self.0.get(name).ok_or_else(|| format!("unknown parameter `{name}`"))?;
            out.push_str(&render(value));
            rest = &after[end + 1..];
        }
        out.push_str(rest);
        Ok(out)
    }
}

/// Resolves parameters from defaults and `name=value` overrides.
pub fn resolve_params(spec: &PipelineSpec, overrides: &[(String, String)]) -> Result<Params, SpecError> {
    let mut diags = Vec::new();
    let mut values = IndexMap::new();
    for (name, _) in overrides {
        if !spec.params.contains_key(name) {
            diags.push(Diagnostic::global(format!("unknown parameter `{name}`")));
        }
    }
    for (name, p) in &spec.params {
        let given = overrides.iter().rev().find(|(k, _)| k == name).map(|(_, v)| v);
        let value = match (given, &p.default) {
            (Some(raw), _) => ParamValue::parse(p.ty, raw),
            (None, Some(d)) => ParamValue::from_json(p.ty, d),
            (None, None) => Err("no value given and no default".to_string()),
        };
        match value {
            Ok(v) => {
                values.insert(name.clone(), v);
            }
            Err(e) => diags.push(Diagnostic::global(format!("parameter `{name}`: {e}"))),
        }
    }
    if diags.is_empty() { Ok(Params(values)) } else { Err(SpecError::Invalid(diags)) }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params() -> Params {
        let mut m = IndexMap::new();
        m.insert("country".into(), ParamValue::String("T'N".into()));
        m.insert("day".into(), ParamValue::Date("2026-12-19".into()));
        m.insert("n".into(), ParamValue::Int(3));
        Params(m)
    }

    #[test]
    fn sql_substitution_quotes_strings() {
        let p = params();
        assert_eq!(p.substitute_sql("c = ${country}").unwrap(), "c = 'T''N'");
        assert_eq!(p.substitute_sql("d >= ${day} and x < ${ n }").unwrap(), "d >= DATE '2026-12-19' and x < 3");
        assert!(p.substitute_sql("${missing}").is_err());
        assert!(p.substitute_sql("${country").is_err());
    }

    #[test]
    fn text_substitution() {
        assert_eq!(params().substitute_text("data/${day}/x.csv").unwrap(), "data/2026-12-19/x.csv");
    }

    #[test]
    fn resolves_defaults_and_overrides() {
        let spec = PipelineSpec::from_yaml(
            "apiVersion: datakiln.io/v1\nkind: Pipeline\nmetadata: { name: t }\nparams:\n  a: { type: int, default: 5 }\n  b: { type: date }\nsteps: []\n",
        )
        .unwrap();
        assert!(resolve_params(&spec, &[]).is_err());
        let p = resolve_params(&spec, &[("b".into(), "2026-01-31".into())]).unwrap();
        assert_eq!(p.0["a"], ParamValue::Int(5));
        assert!(resolve_params(&spec, &[("b".into(), "31/01/2026".into())]).is_err());
        assert!(resolve_params(&spec, &[("b".into(), "2026-01-31".into()), ("zz".into(), "1".into())]).is_err());
    }
}
