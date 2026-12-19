use crate::{Compiled, EngineError};
use serde::Serialize;
use std::time::Instant;

#[derive(Debug, Clone, Serialize)]
pub struct SinkReport {
    pub step: String,
    pub target: String,
    pub rows: u64,
    pub millis: u128,
}

#[derive(Debug, Clone, Serialize)]
pub struct RunReport {
    pub pipeline: String,
    pub run_id: String,
    pub millis: u128,
    pub sinks: Vec<SinkReport>,
}

impl RunReport {
    pub fn total_rows(&self) -> u64 {
        self.sinks.iter().map(|s| s.rows).sum()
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
                    rows,
                    millis,
                }),
                Err(e) if first_err.is_none() => {
                    first_err = Some(EngineError::Other(format!("sink `{}` failed: {e}", sink.step)))
                }
                Err(_) => {}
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
            sinks: reports,
        })
    }
}
