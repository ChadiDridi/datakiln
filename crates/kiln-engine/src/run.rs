use crate::{Compiled, EngineError};
use serde::{Deserialize, Serialize};
use std::time::Instant;

/// A table, topic or path that a pipeline reads or writes. Connections appear by name.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct Dataset {
    /// `file`, `lakehouse`, `postgres` or `kafka`.
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection: Option<String>,
    /// Absolute path, table name or topic.
    pub name: String,
}

impl std::fmt::Display for Dataset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.connection {
            Some(c) => write!(f, "{}:{}/{}", self.kind, c, self.name),
            None => write!(f, "{}:{}", self.kind, self.name),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SinkReport {
    pub step: String,
    pub target: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dataset: Option<Dataset>,
    pub rows: u64,
    /// The sink is fed by a `reject` port: its rows are rejected rows.
    #[serde(default)]
    pub rejects: bool,
    pub millis: u128,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceReport {
    pub step: String,
    pub dataset: Dataset,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DroppedReport {
    pub step: String,
    pub rows: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunReport {
    pub pipeline: String,
    pub run_id: String,
    pub millis: u128,
    #[serde(default)]
    pub sources: Vec<SourceReport>,
    pub sinks: Vec<SinkReport>,
    /// Rows removed by steps with `on_error: drop` or `on_no_match: drop`.
    #[serde(default)]
    pub dropped: Vec<DroppedReport>,
}

impl RunReport {
    pub fn total_rows(&self) -> u64 {
        self.sinks.iter().map(|s| s.rows).sum()
    }

    /// Rows written by sinks that are not fed by a `reject` port.
    pub fn accepted_rows(&self) -> u64 {
        self.sinks.iter().filter(|s| !s.rejects).map(|s| s.rows).sum()
    }

    pub fn rejected_rows(&self) -> u64 {
        self.sinks.iter().filter(|s| s.rejects).map(|s| s.rows).sum()
    }

    pub fn dropped_rows(&self) -> u64 {
        self.dropped.iter().map(|d| d.rows).sum()
    }
}

impl Compiled {
    /// Runs every sink concurrently into staging, then commits all of them. If any sink
    /// fails, nothing is committed and staging is removed.
    pub async fn run(&self) -> Result<RunReport, EngineError> {
        let result = self.run_sinks().await;
        if let Some(dir) = &self.run_scratch {
            let _ = std::fs::remove_dir_all(dir);
        }
        result
    }

    async fn run_sinks(&self) -> Result<RunReport, EngineError> {
        let start = Instant::now();
        let futures = self.sinks.iter().map(|s| async move {
            let t = Instant::now();
            let rows = s.write_staged().await;
            (rows, t.elapsed().as_millis())
        });
        let results = futures::future::join_all(futures).await;

        let mut reports = Vec::new();
        let mut first_err = None;
        for (sink, (res, millis)) in self.sinks.iter().zip(results) {
            match res {
                Ok(rows) => reports.push(SinkReport {
                    step: sink.step.clone(),
                    target: sink.target.display().to_string(),
                    dataset: self.datasets.get(&sink.step).cloned(),
                    rows,
                    rejects: self.reject_sinks.contains(&sink.step),
                    millis,
                }),
                Err(e) if first_err.is_none() => {
                    first_err = Some(EngineError::Other(format!("sink `{}` failed: {e}", sink.step)))
                }
                Err(_) => {}
            }
        }
        if first_err.is_none() {
            // Quality gate: everything is staged, nothing is visible yet.
            let failed: Vec<String> = reports
                .iter()
                .filter_map(|r| {
                    let expect = self.spec.steps.iter().find(|s| s.id == r.step)?.expect.as_ref()?;
                    expect.check(r.rows).map(|m| format!("sink `{}` {m}", r.step))
                })
                .collect();
            if !failed.is_empty() {
                first_err = Some(EngineError::Other(format!(
                    "quality check failed, nothing was committed: {}",
                    failed.join("; ")
                )));
            }
        }
        if let Some(e) = first_err {
            self.sinks.iter().for_each(|s| s.abort());
            return Err(e);
        }
        for (i, sink) in self.sinks.iter().enumerate() {
            if let Err(e) = sink.commit().await {
                // Sinks before `i` are already visible; the rest are discarded.
                self.sinks[i + 1..].iter().for_each(|s| s.abort());
                return Err(e);
            }
        }
        if let Some(dir) = &self.state_dir
            && !self.watermarks.is_empty()
        {
            crate::state::save(dir, &self.spec.metadata.name, &self.watermarks)?;
        }
        for hook in &self.after_commit {
            hook.run().await.map_err(|e| {
                EngineError::Other(format!(
                    "outputs were committed, but saving the read position failed (the next run will read \
                     the same changes again): {e}"
                ))
            })?;
        }
        Ok(RunReport {
            pipeline: self.spec.metadata.name.clone(),
            run_id: self.run_id.clone(),
            millis: start.elapsed().as_millis(),
            sources: self
                .datasets
                .iter()
                .filter(|(step, _)| !self.sinks.iter().any(|s| &s.step == *step))
                .map(|(step, d)| SourceReport { step: step.clone(), dataset: d.clone() })
                .collect(),
            sinks: reports,
            dropped: self
                .dropped
                .iter()
                .map(|(step, n)| DroppedReport {
                    step: step.clone(),
                    rows: n.load(std::sync::atomic::Ordering::Relaxed),
                })
                .collect(),
        })
    }
}
