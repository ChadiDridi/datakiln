//! Pipeline state kept between runs: the watermarks of incremental sources.
//!
//! One JSON file per pipeline, `<state_dir>/<pipeline>.json`, mapping a step id to the
//! highest value of its incremental column already read. A run reads the window
//! `(saved, upper]` where `upper` is the column's maximum when the run is compiled, and saves
//! `upper` only after every sink has committed: a failed run reads the same window again.

use crate::EngineError;
use indexmap::IndexMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize, PartialEq)]
pub struct Watermark {
    pub column: String,
    pub value: String,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct PipelineState {
    #[serde(default)]
    pub watermarks: IndexMap<String, Watermark>,
}

pub fn state_file(dir: &Path, pipeline: &str) -> PathBuf {
    dir.join(format!("{pipeline}.json"))
}

pub fn load(dir: &Path, pipeline: &str) -> Result<PipelineState, EngineError> {
    let path = state_file(dir, pipeline);
    match std::fs::read_to_string(&path) {
        Ok(text) => serde_json::from_str(&text)
            .map_err(|e| EngineError::Other(format!("cannot read state {}: {e}", path.display()))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(PipelineState::default()),
        Err(e) => Err(EngineError::Other(format!("cannot read state {}: {e}", path.display()))),
    }
}

/// Merges `updates` into the saved state, atomically (write then rename).
pub fn save(dir: &Path, pipeline: &str, updates: &IndexMap<String, Watermark>) -> Result<(), EngineError> {
    let io = |e: std::io::Error| EngineError::Other(format!("cannot save state in {}: {e}", dir.display()));
    std::fs::create_dir_all(dir).map_err(io)?;
    let mut state = load(dir, pipeline)?;
    for (k, v) in updates {
        state.watermarks.insert(k.clone(), v.clone());
    }
    let path = state_file(dir, pipeline);
    let tmp = path.with_extension(format!("json.tmp-{}", std::process::id()));
    std::fs::write(&tmp, serde_json::to_vec_pretty(&state).expect("serializable")).map_err(io)?;
    std::fs::rename(&tmp, &path).map_err(io)?;
    Ok(())
}
