//! Datakiln engine: compiles a pipeline spec into Apache DataFusion plans and runs them.
//!
//! Compilation is a topological pass over the validated graph. Each step turns the
//! DataFrames on its input ports into DataFrames on its output ports, so every port has a
//! known schema before anything runs (what `datakiln validate` and the Studio show).
//! Running a pipeline executes one plan per sink concurrently, writes each sink to a
//! staging location and makes all outputs visible only after every sink has succeeded.

mod cdc;
mod compile;
mod error;
pub mod functions;
mod kafka;
pub mod lakehouse;
mod postgres;
mod run;
mod sandbox;
mod session;
mod shared;
mod sink;
pub mod state;
mod steps;
mod types;

pub use compile::{ColumnInfo, CompileOptions, Compiled, compile};
pub use error::EngineError;
pub use lakehouse::Warehouse;
pub use run::{Dataset, DroppedReport, RunReport, SinkReport, SourceReport};
pub use session::{EngineOptions, new_session};
pub use types::parse_type;

/// Step types this engine knows, for `datakiln steps` and editor tooling.
pub fn step_types() -> &'static [(&'static str, &'static str)] {
    steps::STEP_TYPES
}
