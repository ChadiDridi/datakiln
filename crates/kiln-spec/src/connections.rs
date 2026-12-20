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
    /// Set once secrets are substituted into `url` (by `Connections::with_secrets`).
    #[serde(skip)]
    pub resolved: bool,
    /// Why the URL could not be prepared (for example a missing secret). Reported to steps
    /// that use this connection only, so one broken connection does not stop the others.
    #[serde(skip)]
    pub error: Option<String>,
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

    /// For servers: substitutes `${secret.NAME}` from a secret store and refuses `${env.}`,
    /// so people who can define connections cannot read the server's environment.
    pub fn with_secrets(&self, lookup: impl Fn(&str) -> Option<String>) -> Self {
        let mut out = self.clone();
        for (name, c) in out.connections.iter_mut() {
            let url = if c.url.contains("${env.") {
                Err("`${env.}` is not allowed here; use `${secret.NAME}`".to_string())
            } else {
                substitute(&c.url, "${secret.", |k| lookup(k).ok_or_else(|| format!("secret `{k}` is not set")))
            };
            match url {
                Ok(u) => c.url = u,
                Err(e) => {
                    c.url = String::new();
                    c.error = Some(format!("connection `{name}`: {e}"));
                }
            }
            c.resolved = true;
        }
        out
    }
}

impl ConnectionSpec {
    /// The URL with `${env.NAME}` references replaced by environment values (or the URL
    /// prepared by `Connections::with_secrets`).
    pub fn resolved_url(&self) -> Result<String, String> {
        if let Some(e) = &self.error {
            return Err(e.clone());
        }
        if self.resolved {
            return Ok(self.url.clone());
        }
        resolve_env(&self.url, |k| std::env::var(k).ok())
    }
}

pub(crate) fn resolve_env(text: &str, get: impl Fn(&str) -> Option<String>) -> Result<String, String> {
    substitute(text, "${env.", |k| get(k).ok_or_else(|| format!("environment variable `{k}` is not set")))
}

fn substitute(text: &str, open: &str, get: impl Fn(&str) -> Result<String, String>) -> Result<String, String> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find(open) {
        out.push_str(&rest[..start]);
        let after = &rest[start + open.len()..];
        let end = after.find('}').ok_or_else(|| format!("unclosed `{open}`"))?;
        out.push_str(&get(&after[..end])?);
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

    #[test]
    fn server_secrets_and_no_env() {
        let c =
            Connections::from_yaml("connections:\n  a: { type: postgres, url: 'postgres://u:${secret.pw}@h/db' }\n")
                .unwrap();
        let r = c.with_secrets(|k| (k == "pw").then(|| "x${env.HOME}".to_string()));
        // Substituted once: a secret's own text is not expanded again.
        assert_eq!(r.connections["a"].resolved_url().unwrap(), "postgres://u:x${env.HOME}@h/db");
        let e =
            Connections::from_yaml("connections:\n  a: { type: postgres, url: 'postgres://${env.HOME}' }\n").unwrap();
        assert!(e.with_secrets(|_| None).connections["a"].resolved_url().unwrap_err().contains("not allowed"));
        // A missing secret fails only the connection that needs it.
        let two = Connections::from_yaml(
            "connections:\n  a: { type: postgres, url: 'postgres://u:${secret.pw}@h/db' }\n  b: { type: kafka, url: 'kafka://k:9092' }\n",
        )
        .unwrap()
        .with_secrets(|_| None);
        assert_eq!(two.connections["a"].resolved_url().unwrap_err(), "connection `a`: secret `pw` is not set");
        assert_eq!(two.connections["b"].resolved_url().unwrap(), "kafka://k:9092");
    }
}
