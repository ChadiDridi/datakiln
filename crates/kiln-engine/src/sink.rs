//! File sinks with staged writes.
//!
//! Each sink writes into a hidden staging path next to its target. Only when every sink of
//! the run has finished writing are the staging paths moved into place, so a failed run
//! leaves existing outputs untouched and never exposes partial files.

use crate::EngineError;
use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::UInt64Type;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::config::CsvOptions;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::prelude::DataFrame;
use serde::Deserialize;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileFormat {
    Parquet,
    Csv,
    Json,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum WriteMode {
    /// Replace the target.
    #[default]
    Overwrite,
    /// Add new files to the target directory.
    Append,
    /// Fail if the target exists.
    ErrorIfExists,
}

pub(crate) struct SinkPlan {
    pub step: String,
    pub df: DataFrame,
    pub format: FileFormat,
    pub target: PathBuf,
    pub mode: WriteMode,
    pub partition_by: Vec<String>,
    pub single_file: bool,
    pub csv_header: bool,
    pub csv_delimiter: u8,
    pub run_id: String,
    /// Set for sinks that commit to an external system (lakehouse, databases): the input is
    /// staged to scratch files during the run and handed to the sink at commit.
    pub staged: Option<Staged>,
}

/// A sink that writes all its rows in one step at commit time.
#[async_trait::async_trait]
pub(crate) trait StagedSink: Send + Sync {
    async fn commit(&self, input: DataFrame) -> Result<(), EngineError>;
}

/// Work done once every sink of a run has committed (saving read positions).
#[async_trait::async_trait]
pub(crate) trait AfterCommit: Send + Sync {
    async fn run(&self) -> Result<(), EngineError>;
}

pub(crate) struct Staged {
    pub sink: Box<dyn StagedSink>,
    pub dir: PathBuf,
    pub schema: datafusion::arrow::datatypes::SchemaRef,
    pub ctx: datafusion::prelude::SessionContext,
}

fn sibling(target: &Path, tag: &str, run_id: &str) -> PathBuf {
    let name = target.file_name().map(|n| n.to_string_lossy().to_string()).unwrap_or_else(|| "out".into());
    target.with_file_name(format!(".{name}.dk-{tag}-{run_id}"))
}

impl SinkPlan {
    pub fn staging(&self) -> PathBuf {
        sibling(&self.target, "staging", &self.run_id)
    }

    /// Writes all rows to the staging path. Returns the row count.
    pub async fn write_staged(&self) -> Result<u64, EngineError> {
        if let Some(st) = &self.staged {
            return Ok(crate::shared::spill(self.df.clone(), &st.dir, st.schema.clone()).await?);
        }
        let staging = self.staging();
        if let Some(parent) = staging.parent() {
            std::fs::create_dir_all(parent).map_err(|e| EngineError::io(format!("create {}", parent.display()), e))?;
        }
        let mut path = staging.to_string_lossy().to_string();
        if !self.single_file {
            // An empty result writes no file: create the directory so the commit still
            // produces an (empty) target.
            std::fs::create_dir_all(&staging).map_err(|e| EngineError::io(format!("create {path}"), e))?;
            path.push('/');
        }
        let opts = DataFrameWriteOptions::new()
            .with_single_file_output(self.single_file)
            .with_partition_by(self.partition_by.clone());
        let df = self.df.clone();
        let batches = match self.format {
            FileFormat::Parquet => df.write_parquet(&path, opts, None).await?,
            FileFormat::Json => df.write_json(&path, opts, None).await?,
            FileFormat::Csv => {
                let csv = CsvOptions::default().with_has_header(self.csv_header).with_delimiter(self.csv_delimiter);
                df.write_csv(&path, opts, Some(csv)).await?
            }
        };
        Ok(count_rows(&batches))
    }

    /// Moves the staged output into place.
    pub async fn commit(&self) -> Result<(), EngineError> {
        if let Some(st) = &self.staged {
            let r = async {
                let input = st.ctx.read_table(crate::shared::open_spill(&st.dir, st.schema.clone())?)?;
                st.sink.commit(input).await
            }
            .await;
            let _ = remove_path(&st.dir);
            return r.map_err(|e| EngineError::Other(format!("sink `{}`: {e}", self.step)));
        }
        let staging = self.staging();
        let target = &self.target;
        let io = |what: &str, e| EngineError::io(format!("commit sink `{}`: {what}", self.step), e);
        match self.mode {
            WriteMode::Overwrite | WriteMode::ErrorIfExists => {
                if self.mode == WriteMode::ErrorIfExists && target.exists() {
                    return Err(EngineError::Other(format!(
                        "sink `{}`: target appeared during the run and mode is error_if_exists: {}",
                        self.step,
                        target.display()
                    )));
                }
                let old = sibling(target, "old", &self.run_id);
                let had_old = target.exists();
                if had_old {
                    std::fs::rename(target, &old).map_err(|e| io("move old output aside", e))?;
                }
                if let Err(e) = std::fs::rename(&staging, target) {
                    if had_old {
                        let _ = std::fs::rename(&old, target);
                    }
                    return Err(io("move staged output into place", e));
                }
                if had_old {
                    remove_path(&old).map_err(|e| io("remove old output", e))?;
                }
            }
            WriteMode::Append => {
                std::fs::create_dir_all(target).map_err(|e| io("create target", e))?;
                move_files(&staging, target, &self.run_id).map_err(|e| io("move staged files", e))?;
                remove_path(&staging).map_err(|e| io("remove staging", e))?;
            }
        }
        Ok(())
    }

    pub fn abort(&self) {
        if let Some(st) = &self.staged {
            let _ = remove_path(&st.dir);
            return;
        }
        let _ = remove_path(&self.staging());
    }
}

fn count_rows(batches: &[RecordBatch]) -> u64 {
    batches
        .iter()
        .filter(|b| b.num_columns() > 0)
        .map(|b| {
            let c = b.column(0);
            c.as_primitive_opt::<UInt64Type>().map(|a| a.iter().flatten().sum::<u64>()).unwrap_or(c.len() as u64)
        })
        .sum()
}

fn remove_path(p: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(p) {
        Ok(m) if m.is_dir() => std::fs::remove_dir_all(p),
        Ok(_) => std::fs::remove_file(p),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Moves every file under `from` to the same relative place under `to`, prefixing file
/// names with the run id so appends never overwrite earlier files.
fn move_files(from: &Path, to: &Path, run_id: &str) -> std::io::Result<()> {
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let dest_dir = to;
        if entry.file_type()?.is_dir() {
            let sub = dest_dir.join(entry.file_name());
            std::fs::create_dir_all(&sub)?;
            move_files(&entry.path(), &sub, run_id)?;
        } else {
            let name = format!("{run_id}-{}", entry.file_name().to_string_lossy());
            std::fs::rename(entry.path(), dest_dir.join(name))?;
        }
    }
    Ok(())
}
