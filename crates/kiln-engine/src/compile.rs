use crate::EngineError;
use crate::sink::SinkPlan;
use crate::steps::{self, StepCtx};
use datafusion::prelude::{DataFrame, SessionContext};
use indexmap::{IndexMap, IndexSet};
use kiln_spec::{Diagnostic, Params, PipelineSpec, PortRef, resolve_params, validate_graph};
use std::path::PathBuf;

#[derive(Debug, Clone)]
pub struct CompileOptions {
    /// Relative paths in the spec resolve against this directory (the spec file's folder).
    pub base_dir: PathBuf,
    /// `name=value` parameter overrides.
    pub params: Vec<(String, String)>,
    /// Identifies the run in staging file names.
    pub run_id: String,
}

impl Default for CompileOptions {
    fn default() -> Self {
        Self { base_dir: PathBuf::from("."), params: Vec::new(), run_id: new_run_id() }
    }
}

pub(crate) fn new_run_id() -> String {
    format!("{}-{}", chrono::Utc::now().format("%Y%m%dT%H%M%S%3f"), std::process::id())
}

/// A compiled pipeline: a DataFusion plan on every port, ready to preview or run.
pub struct Compiled {
    pub spec: PipelineSpec,
    pub params: Params,
    pub ctx: SessionContext,
    pub run_id: String,
    /// Every output port with its plan, in topological order.
    pub ports: IndexMap<PortRef, DataFrame>,
    pub warnings: Vec<Diagnostic>,
    pub(crate) sinks: Vec<SinkPlan>,
}

/// A column as shown to users: name, Arrow type, nullability.
#[derive(Debug, Clone, serde::Serialize)]
pub struct ColumnInfo {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
}

impl Compiled {
    pub fn port(&self, port: &PortRef) -> Option<&DataFrame> {
        self.ports.get(port)
    }

    /// The input of a sink step, so sinks can be previewed too.
    pub fn sink_input(&self, step: &str) -> Option<&DataFrame> {
        self.sinks.iter().find(|s| s.step == step).map(|s| &s.df)
    }

    pub fn sink_steps(&self) -> Vec<&str> {
        self.sinks.iter().map(|s| s.step.as_str()).collect()
    }

    pub fn schemas(&self) -> Vec<(PortRef, Vec<ColumnInfo>)> {
        self.ports
            .iter()
            .map(|(p, df)| {
                let cols = df
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| ColumnInfo {
                        name: f.name().clone(),
                        data_type: f.data_type().to_string(),
                        nullable: f.is_nullable(),
                    })
                    .collect();
                (p.clone(), cols)
            })
            .collect()
    }
}

/// Compiles a spec: resolves parameters, validates the graph, then builds a plan for every
/// port in topological order. All problems found are reported together.
pub async fn compile(spec: PipelineSpec, ctx: SessionContext, opts: &CompileOptions) -> Result<Compiled, EngineError> {
    let params = resolve_params(&spec, &opts.params)?;
    let graph = validate_graph(&spec)?;

    let mut ports: IndexMap<PortRef, DataFrame> = IndexMap::new();
    let mut sinks = Vec::new();
    let mut diags = Vec::new();
    let mut failed: IndexSet<String> = IndexSet::new();

    for &i in &graph.topo_order {
        let step = &spec.steps[i];
        let refs = &graph.inputs[i];
        if refs.iter().any(|(_, r)| failed.contains(&r.step)) {
            // An upstream step already reported a problem; don't cascade.
            failed.insert(step.id.clone());
            continue;
        }
        let mut inputs = IndexMap::new();
        let mut ok = true;
        for (port, r) in refs {
            match ports.get(r) {
                Some(df) => {
                    inputs.insert(port.clone(), df.clone());
                }
                None => {
                    diags.push(Diagnostic::at(
                        &step.id,
                        format!("input `{port}`: step `{}` has no output port `{}`", r.step, r.port),
                    ));
                    ok = false;
                }
            }
        }
        if !ok {
            failed.insert(step.id.clone());
            continue;
        }
        let sc = StepCtx {
            step,
            params: &params,
            base_dir: &opts.base_dir,
            ctx: &ctx,
            reject_connected: graph.is_consumed(&PortRef::new(&step.id, "reject")),
            run_id: &opts.run_id,
        };
        match steps::build(&sc, inputs).await {
            Ok(built) => {
                for (port, df) in built.outputs {
                    ports.insert(PortRef::new(&step.id, port), df);
                }
                sinks.extend(built.sink);
            }
            Err(e) => {
                diags.push(Diagnostic::at(&step.id, e));
                failed.insert(step.id.clone());
            }
        }
    }
    if !diags.is_empty() {
        return Err(EngineError::Compile(diags));
    }
    if sinks.is_empty() {
        return Err(EngineError::Compile(vec![Diagnostic::global("pipeline has no sink step")]));
    }
    let warnings = ports
        .keys()
        .filter(|p| !graph.is_consumed(p))
        .map(|p| Diagnostic::at(&p.step, format!("output port `{}` is not used", p.port)))
        .collect();

    Ok(Compiled { spec, params, ctx, run_id: opts.run_id.clone(), ports, warnings, sinks })
}
