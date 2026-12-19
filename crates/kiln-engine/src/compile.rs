use crate::EngineError;
use crate::shared::SharedFactory;
use crate::sink::SinkPlan;
use crate::steps::{self, StepCtx};
use datafusion::prelude::{DataFrame, SessionContext};
use indexmap::{IndexMap, IndexSet};
use kiln_spec::{Diagnostic, Params, PipelineSpec, PortRef, resolve_params, validate_graph};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct CompileOptions {
    /// Relative paths in the spec resolve against this directory (the spec file's folder).
    pub base_dir: PathBuf,
    /// `name=value` parameter overrides.
    pub params: Vec<(String, String)>,
    /// Identifies the run in staging file names.
    pub run_id: String,
    /// Compute outputs read by several consumers once, spilling them to `scratch_dir`.
    /// On for runs; off for validation and preview, which must stay lazy.
    pub share: bool,
    /// Parent of the run's scratch directory. Defaults to the OS temporary directory.
    pub scratch_dir: Option<PathBuf>,
    /// Lakehouse location for `source.lakehouse` and `sink.lakehouse`.
    pub warehouse: Option<crate::lakehouse::Warehouse>,
    /// Named connections for database steps.
    pub connections: kiln_spec::Connections,
    /// Where incremental sources keep their watermarks. Without it, incremental sources
    /// start from `initial` every run and nothing is saved.
    pub state_dir: Option<PathBuf>,
    /// When not empty, file steps may only read and write under these directories
    /// (servers set this; the CLI does not).
    pub data_roots: Vec<PathBuf>,
}

impl Default for CompileOptions {
    fn default() -> Self {
        Self {
            base_dir: PathBuf::from("."),
            params: Vec::new(),
            run_id: new_run_id(),
            share: true,
            scratch_dir: None,
            warehouse: None,
            connections: Default::default(),
            state_dir: None,
            data_roots: Vec::new(),
        }
    }
}

/// Unique per run, also for several runs started by one process in the same millisecond.
pub(crate) fn new_run_id() -> String {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("{}-{}-{seq}", chrono::Utc::now().format("%Y%m%dT%H%M%S%3f"), std::process::id())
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
    /// Scratch directory of this run, removed when the run ends.
    pub(crate) run_scratch: Option<PathBuf>,
    /// Watermarks to save after a successful run, and where.
    pub(crate) state_dir: Option<PathBuf>,
    pub(crate) watermarks: IndexMap<String, crate::state::Watermark>,
    pub(crate) after_commit: Vec<std::sync::Arc<dyn crate::sink::AfterCommit>>,
    /// Dataset read or written by each source and sink step (lineage).
    pub datasets: IndexMap<String, crate::Dataset>,
    /// Sink steps fed, directly or through other steps, by a `reject` port.
    pub reject_sinks: IndexSet<String>,
    pub(crate) dropped: IndexMap<String, std::sync::Arc<std::sync::atomic::AtomicU64>>,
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
    let mut sources: Vec<(String, PathBuf)> = Vec::new();
    let scratch = opts.scratch_dir.clone().unwrap_or_else(std::env::temp_dir).join(format!("datakiln-{}", opts.run_id));
    let shared = opts.share.then(|| SharedFactory::new(scratch.clone()));
    let state = match &opts.state_dir {
        Some(dir) => crate::state::load(dir, &spec.metadata.name)?,
        None => Default::default(),
    };
    let mut watermarks = IndexMap::new();
    let after_commit = std::sync::Mutex::new(Vec::new());
    let dropped = std::sync::Mutex::new(IndexMap::new());
    let mut datasets = IndexMap::new();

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
            out_consumed: graph.is_consumed(&PortRef::new(&step.id, "out")),
            shared: shared.as_ref(),
            warehouse: opts.warehouse.as_ref(),
            scratch: &scratch,
            connections: &opts.connections,
            watermark: state.watermarks.get(&step.id),
            data_roots: &opts.data_roots,
            after_commit: &after_commit,
            dropped: &dropped,
        };
        match steps::dataset(&sc) {
            Ok(Some(d)) => {
                datasets.insert(step.id.clone(), d);
            }
            Ok(None) => {}
            Err(e) => {
                diags.push(Diagnostic::at(&step.id, e));
                failed.insert(step.id.clone());
                continue;
            }
        }
        match steps::build(&sc, inputs).await {
            Ok(built) => {
                for (port, df) in built.outputs {
                    let r = PortRef::new(&step.id, port);
                    let readers = graph.consumers.get(&r).map_or(0, Vec::len);
                    let df = match &shared {
                        Some(f) if readers > 1 => match f.wrap(&ctx, &r.to_string(), df) {
                            Ok(df) => df,
                            Err(e) => {
                                diags.push(Diagnostic::at(&step.id, e.to_string()));
                                continue;
                            }
                        },
                        _ => df,
                    };
                    ports.insert(r, df);
                }
                sinks.extend(built.sink);
                watermarks.extend(built.watermark.map(|w| (step.id.clone(), w)));
                sources.extend(built.source_path.map(|p| (step.id.clone(), p)));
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
    diags.extend(overlapping_paths(&sources, &sinks));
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

    let reject_sinks = reject_fed(&spec, &graph, sinks.iter().map(|s| s.step.as_str()));

    Ok(Compiled {
        spec,
        params,
        ctx,
        run_id: opts.run_id.clone(),
        ports,
        warnings,
        sinks,
        run_scratch: Some(scratch),
        state_dir: opts.state_dir.clone(),
        watermarks,
        after_commit: after_commit.into_inner().expect("not poisoned"),
        datasets,
        reject_sinks,
        dropped: dropped.into_inner().expect("not poisoned"),
    })
}

/// The sinks among `sinks` that read a `reject` port, directly or through other steps.
fn reject_fed<'a>(
    spec: &PipelineSpec,
    graph: &kiln_spec::ValidatedGraph,
    sinks: impl Iterator<Item = &'a str>,
) -> IndexSet<String> {
    let index: std::collections::HashMap<&str, usize> =
        spec.steps.iter().enumerate().map(|(i, s)| (s.id.as_str(), i)).collect();
    let mut memo: std::collections::HashMap<usize, bool> = std::collections::HashMap::new();
    fn walk(
        i: usize,
        graph: &kiln_spec::ValidatedGraph,
        index: &std::collections::HashMap<&str, usize>,
        memo: &mut std::collections::HashMap<usize, bool>,
    ) -> bool {
        if let Some(&v) = memo.get(&i) {
            return v;
        }
        memo.insert(i, false); // the graph is acyclic; this only guards against surprises
        let v = graph.inputs[i].iter().any(|(_, r)| {
            r.port == "reject" || index.get(r.step.as_str()).is_some_and(|&j| walk(j, graph, index, memo))
        });
        memo.insert(i, v);
        v
    }
    sinks.filter(|s| index.get(s).is_some_and(|&i| walk(i, graph, &index, &mut memo))).map(str::to_string).collect()
}

/// Absolute, normalized form of a path that may not exist yet.
fn normalize(p: &Path) -> PathBuf {
    if let Ok(c) = p.canonicalize() {
        return c;
    }
    match (p.parent(), p.file_name()) {
        (Some(parent), Some(name)) => normalize(parent).join(name),
        _ => p.to_path_buf(),
    }
}

fn overlaps(a: &Path, b: &Path) -> bool {
    a.starts_with(b) || b.starts_with(a)
}

/// A sink in overwrite mode replaces its whole target, so a target that contains, or lies
/// inside, a source or another sink's target would destroy data. Refuse such pipelines.
fn overlapping_paths(sources: &[(String, PathBuf)], sinks: &[SinkPlan]) -> Vec<Diagnostic> {
    let mut diags = Vec::new();
    let targets: Vec<PathBuf> = sinks.iter().map(|s| normalize(&s.target)).collect();
    for (i, sink) in sinks.iter().enumerate() {
        for (step, src) in sources {
            if overlaps(&targets[i], &normalize(src)) {
                diags.push(Diagnostic::at(
                    &sink.step,
                    format!("target {} overlaps the path read by source `{step}`", sink.target.display()),
                ));
            }
        }
        for (j, other) in sinks.iter().enumerate().skip(i + 1) {
            if overlaps(&targets[i], &targets[j]) {
                diags.push(Diagnostic::at(
                    &sink.step,
                    format!("target {} overlaps the target of sink `{}`", sink.target.display(), other.step),
                ));
            }
        }
    }
    diags
}
