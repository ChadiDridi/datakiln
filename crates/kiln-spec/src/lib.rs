//! Datakiln pipeline specification.
//!
//! A pipeline is a directed acyclic graph of steps, stored as a versioned YAML (or JSON)
//! document. This crate parses specs, resolves parameters and validates the graph. It knows
//! nothing about step semantics: the engine owns the step registry and per-step config.

mod connections;
mod graph;
mod params;

pub use connections::{ConnectionSpec, Connections};
pub use graph::{ValidatedGraph, validate_graph};
pub use params::{ParamValue, Params, resolve_params};

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use std::fmt;

/// The only spec version this release reads and writes.
pub const API_VERSION: &str = "datakiln.io/v1";

/// A pipeline spec, as written by users and by the Studio.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct PipelineSpec {
    pub api_version: String,
    pub kind: String,
    pub metadata: Metadata,
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub params: IndexMap<String, ParamSpec>,
    pub steps: Vec<StepSpec>,
    /// Canvas positions. Ignored by the engine.
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub layout: IndexMap<String, [f64; 2]>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Metadata {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub labels: IndexMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ParamSpec {
    #[serde(rename = "type")]
    pub ty: ParamType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ParamType {
    String,
    Int,
    Float,
    Bool,
    Date,
}

/// One node of the pipeline graph.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct StepSpec {
    pub id: String,
    #[serde(rename = "type")]
    pub step_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Name of a connection (database, broker) defined outside the spec.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection: Option<String>,
    /// Shorthand for `inputs: { in: <ref> }`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inputs: Option<Inputs>,
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub config: serde_json::Value,
    /// Sinks only: row-count checks made after the run has written to staging and before
    /// anything is committed. A failed check fails the run and commits nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<Expect>,
}

/// Bounds on the rows a sink writes in one run.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Expect {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_rows: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<u64>,
}

impl Expect {
    /// A description of the failed bound, if `rows` is outside it.
    pub fn check(&self, rows: u64) -> Option<String> {
        match (self.min_rows, self.max_rows) {
            (Some(min), _) if rows < min => Some(format!("wrote {rows} rows, expected at least {min}")),
            (_, Some(max)) if rows > max => Some(format!("wrote {rows} rows, expected at most {max}")),
            _ => None,
        }
    }
}

/// Named inputs (`{left: a, right: b}`) or a list (`[a, b, c]`, ports `in0`, `in1`, ...).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum Inputs {
    Named(IndexMap<String, String>),
    List(Vec<String>),
}

impl StepSpec {
    /// The step's inputs as `(input port, reference)` pairs, in declaration order.
    pub fn input_refs(&self) -> Result<Vec<(String, PortRef)>, String> {
        let mut out = Vec::new();
        if let Some(r) = &self.input {
            out.push(("in".to_string(), PortRef::parse(r)?));
        }
        match &self.inputs {
            None => {}
            Some(Inputs::Named(m)) => {
                for (port, r) in m {
                    if port == "in" && self.input.is_some() {
                        return Err("both `input` and `inputs.in` are set".into());
                    }
                    out.push((port.clone(), PortRef::parse(r)?));
                }
            }
            Some(Inputs::List(v)) => {
                if self.input.is_some() {
                    return Err("both `input` and an `inputs` list are set".into());
                }
                for (i, r) in v.iter().enumerate() {
                    out.push((format!("in{i}"), PortRef::parse(r)?));
                }
            }
        }
        Ok(out)
    }
}

/// A reference to an output port: `step` (port `out`) or `step.port`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PortRef {
    pub step: String,
    pub port: String,
}

impl PortRef {
    pub fn new(step: impl Into<String>, port: impl Into<String>) -> Self {
        Self { step: step.into(), port: port.into() }
    }

    pub fn parse(s: &str) -> Result<Self, String> {
        let s = s.trim();
        let (step, port) = match s.split_once('.') {
            Some((a, b)) => (a, b),
            None => (s, "out"),
        };
        if !is_valid_id(step) || !is_valid_id(port) {
            return Err(format!("invalid port reference `{s}`: expected `step` or `step.port`"));
        }
        Ok(Self::new(step, port))
    }
}

impl fmt::Display for PortRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.port == "out" { write!(f, "{}", self.step) } else { write!(f, "{}.{}", self.step, self.port) }
    }
}

/// Step and port ids: `[a-z][a-z0-9_]{0,62}`.
/// Pipeline names: like ids, also allowing `-`.
pub fn is_valid_name(s: &str) -> bool {
    !s.is_empty() && is_valid_id(&s.replace('-', "_")) && !s.ends_with('-')
}

pub fn is_valid_id(s: &str) -> bool {
    let b = s.as_bytes();
    !b.is_empty()
        && b.len() <= 63
        && b[0].is_ascii_lowercase()
        && b.iter().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'_')
}

/// A problem found in a spec, located by step when possible.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
    pub step: Option<String>,
    pub message: String,
}

impl Diagnostic {
    pub fn global(message: impl Into<String>) -> Self {
        Self { step: None, message: message.into() }
    }
    pub fn at(step: impl Into<String>, message: impl Into<String>) -> Self {
        Self { step: Some(step.into()), message: message.into() }
    }
}

impl fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.step {
            Some(s) => write!(f, "step `{s}`: {}", self.message),
            None => write!(f, "{}", self.message),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum SpecError {
    #[error("cannot parse pipeline spec: {0}")]
    Parse(String),
    #[error("invalid pipeline spec:\n{}", .0.iter().map(|d| format!("  - {d}")).collect::<Vec<_>>().join("\n"))]
    Invalid(Vec<Diagnostic>),
}

impl PipelineSpec {
    /// Parses YAML (JSON is valid YAML) and checks the header fields.
    pub fn from_yaml(text: &str) -> Result<Self, SpecError> {
        let spec: PipelineSpec = serde_saphyr::from_str(text).map_err(|e| SpecError::Parse(e.to_string()))?;
        let mut diags = Vec::new();
        if spec.api_version != API_VERSION {
            diags.push(Diagnostic::global(format!(
                "unsupported apiVersion `{}`, expected `{API_VERSION}`",
                spec.api_version
            )));
        }
        if spec.kind != "Pipeline" {
            diags.push(Diagnostic::global(format!("kind must be `Pipeline`, got `{}`", spec.kind)));
        }
        if diags.is_empty() { Ok(spec) } else { Err(SpecError::Invalid(diags)) }
    }

    pub fn step(&self, id: &str) -> Option<&StepSpec> {
        self.steps.iter().find(|s| s.id == id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINI: &str = r#"
apiVersion: datakiln.io/v1
kind: Pipeline
metadata: { name: mini }
steps:
  - id: src
    type: source.csv
    config: { path: in.csv }
  - id: out
    type: sink.parquet
    input: src
    config: { path: out }
"#;

    #[test]
    fn parses_minimal_spec() {
        let spec = PipelineSpec::from_yaml(MINI).unwrap();
        assert_eq!(spec.metadata.name, "mini");
        assert_eq!(spec.steps.len(), 2);
        let refs = spec.steps[1].input_refs().unwrap();
        assert_eq!(refs, vec![("in".to_string(), PortRef::new("src", "out"))]);
    }

    #[test]
    fn rejects_unknown_fields() {
        let bad = MINI.replace("kind: Pipeline", "kind: Pipeline\nfoo: 1");
        assert!(matches!(PipelineSpec::from_yaml(&bad), Err(SpecError::Parse(_))));
    }

    #[test]
    fn rejects_wrong_version() {
        let bad = MINI.replace("datakiln.io/v1", "datakiln.io/v9");
        assert!(matches!(PipelineSpec::from_yaml(&bad), Err(SpecError::Invalid(_))));
    }

    #[test]
    fn port_refs() {
        assert_eq!(PortRef::parse("a.reject").unwrap(), PortRef::new("a", "reject"));
        assert_eq!(PortRef::parse("a").unwrap().to_string(), "a");
        assert!(PortRef::parse("A").is_err());
        assert!(PortRef::parse("a.b.c").is_err());
    }

    #[test]
    fn list_inputs_get_numbered_ports() {
        let s = StepSpec {
            id: "u".into(),
            step_type: "transform.union".into(),
            description: None,
            connection: None,
            input: None,
            inputs: Some(Inputs::List(vec!["a".into(), "b.out".into()])),
            config: serde_json::Value::Null,
            expect: None,
        };
        let refs = s.input_refs().unwrap();
        assert_eq!(refs[1].0, "in1");
        assert_eq!(refs[1].1, PortRef::new("b", "out"));
    }
}
