//! Named connections to external systems, kept outside pipeline specs.
//!
//! ```yaml
//! connections:
//!   crm:
//!     type: postgres
//!     url: postgres://etl:${env.CRM_PASSWORD}@db.internal:5432/crm
//! ```
//!
//! Secrets are referenced as `${env.NAME}` and resolved from the environment when the
//! connection is used, so connection files can be versioned without credentials.

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Connections {
    #[serde(default)]
    pub connections: IndexMap<String, ConnectionSpec>,
}

#[derive(Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ConnectionSpec {
    #[serde(rename = "type")]
    pub kind: String,
    pub url: String,
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub options: IndexMap<String, String>,
}

impl fmt::Debug for ConnectionSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Never print URLs: they may hold resolved secrets.
        f.debug_struct("ConnectionSpec").field("kind", &self.kind).finish_non_exhaustive()
    }
}

impl Connections {
    pub fn from_yaml(text: &str) -> Result<Self, String> {
        serde_saphyr::from_str(text).map_err(|e| format!("cannot parse connections: {e}"))
    }
}

impl ConnectionSpec {
    /// The URL with `${env.NAME}` references replaced by environment values.
    pub fn resolved_url(&self) -> Result<String, String> {
        resolve_env(&self.url, |k| std::env::var(k).ok())
    }
}

pub(crate) fn resolve_env(text: &str, get: impl Fn(&str) -> Option<String>) -> Result<String, String> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("${env.") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 6..];
        let end = after.find('}').ok_or("unclosed `${env.`")?;
        let name = &after[..end];
        out.push_str(&get(name).ok_or_else(|| format!("environment variable `{name}` is not set"))?);
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_env_and_hides_url() {
        let get = |k: &str| (k == "PW").then(|| "s3cret".to_string());
        assert_eq!(resolve_env("postgres://u:${env.PW}@h/db", get).unwrap(), "postgres://u:s3cret@h/db");
        assert!(resolve_env("${env.NOPE}", get).is_err());
        let c =
            Connections::from_yaml("connections:\n  crm: { type: postgres, url: 'postgres://u:pw@h/db' }\n").unwrap();
        assert!(!format!("{c:?}").contains("pw@"));
    }
}
