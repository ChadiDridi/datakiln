//! Graph validation: unique ids, resolvable references, acyclicity, topological order.

use crate::{Diagnostic, PipelineSpec, PortRef, SpecError, is_valid_id};
use indexmap::{IndexMap, IndexSet};

/// A spec whose graph is known to be well formed.
#[derive(Debug, Clone)]
pub struct ValidatedGraph {
    /// Step indexes (into `spec.steps`) in an order where producers come before consumers.
    pub topo_order: Vec<usize>,
    /// For each step index, its inputs as `(input port, producer reference)`.
    pub inputs: Vec<Vec<(String, PortRef)>>,
    /// For each referenced output port, the steps (and their input ports) that read it.
    pub consumers: IndexMap<PortRef, Vec<(String, String)>>,
}

impl ValidatedGraph {
    pub fn is_consumed(&self, port: &PortRef) -> bool {
        self.consumers.contains_key(port)
    }
}

/// Checks the graph structure. Port names are checked later by the engine, which knows
/// which ports each step type has.
pub fn validate_graph(spec: &PipelineSpec) -> Result<ValidatedGraph, SpecError> {
    let mut diags = Vec::new();
    let mut index: IndexMap<&str, usize> = IndexMap::new();

    if spec.steps.is_empty() {
        diags.push(Diagnostic::global("pipeline has no steps"));
    }
    // The name keys stored state (file names, metadata rows): no paths, no surprises.
    if !crate::is_valid_name(&spec.metadata.name) {
        diags.push(Diagnostic::global(format!(
            "invalid pipeline name `{}`: use lowercase letters, digits, `_` and `-`, starting with a letter, at most 63 characters",
            spec.metadata.name
        )));
    }
    for (i, step) in spec.steps.iter().enumerate() {
        if !is_valid_id(&step.id) {
            diags.push(Diagnostic::at(
                &step.id,
                "invalid id: use lowercase letters, digits and `_`, starting with a letter, at most 63 characters",
            ));
        }
        if index.insert(step.id.as_str(), i).is_some() {
            diags.push(Diagnostic::at(&step.id, "duplicate step id"));
        }
        if let Some(e) = &step.expect {
            if !step.step_type.starts_with("sink.") {
                diags.push(Diagnostic::at(&step.id, "`expect` only applies to sink steps"));
            }
            if let (Some(min), Some(max)) = (e.min_rows, e.max_rows)
                && min > max
            {
                diags.push(Diagnostic::at(&step.id, "`expect`: min_rows is greater than max_rows"));
            }
        }
    }
    for id in spec.layout.keys() {
        if !index.contains_key(id.as_str()) {
            diags.push(Diagnostic::global(format!("layout refers to unknown step `{id}`")));
        }
    }

    let mut inputs = Vec::with_capacity(spec.steps.len());
    let mut consumers: IndexMap<PortRef, Vec<(String, String)>> = IndexMap::new();
    for step in &spec.steps {
        match step.input_refs() {
            Ok(refs) => {
                for (port, r) in &refs {
                    if !index.contains_key(r.step.as_str()) {
                        diags.push(Diagnostic::at(
                            &step.id,
                            format!("input `{port}` refers to unknown step `{}`", r.step),
                        ));
                    } else if r.step == step.id {
                        diags.push(Diagnostic::at(&step.id, "step reads its own output"));
                    }
                    consumers.entry(r.clone()).or_default().push((step.id.clone(), port.clone()));
                }
                inputs.push(refs);
            }
            Err(e) => {
                diags.push(Diagnostic::at(&step.id, e));
                inputs.push(Vec::new());
            }
        }
    }
    if !diags.is_empty() {
        return Err(SpecError::Invalid(diags));
    }

    // Kahn's algorithm, keeping declaration order among ready steps for stable output.
    let n = spec.steps.len();
    let mut indegree = vec![0usize; n];
    let mut downstream: Vec<IndexSet<usize>> = vec![IndexSet::new(); n];
    for (i, refs) in inputs.iter().enumerate() {
        for (_, r) in refs {
            let p = index[r.step.as_str()];
            if downstream[p].insert(i) {
                indegree[i] += 1;
            }
        }
    }
    let mut ready: Vec<usize> = (0..n).filter(|&i| indegree[i] == 0).collect();
    ready.reverse();
    let mut order = Vec::with_capacity(n);
    while let Some(i) = ready.pop() {
        order.push(i);
        let mut newly = Vec::new();
        for &d in &downstream[i] {
            indegree[d] -= 1;
            if indegree[d] == 0 {
                newly.push(d);
            }
        }
        newly.sort_unstable_by(|a, b| b.cmp(a));
        ready.extend(newly);
        ready.sort_unstable_by(|a, b| b.cmp(a));
    }
    if order.len() != n {
        let cycle = find_cycle(&downstream, &indegree)
            .into_iter()
            .map(|i| spec.steps[i].id.clone())
            .collect::<Vec<_>>()
            .join(" -> ");
        return Err(SpecError::Invalid(vec![Diagnostic::global(format!("cycle: {cycle}"))]));
    }

    Ok(ValidatedGraph { topo_order: order, inputs, consumers })
}

/// Returns one cycle among the steps left with a positive in-degree.
fn find_cycle(downstream: &[IndexSet<usize>], indegree: &[usize]) -> Vec<usize> {
    let start = indegree.iter().position(|&d| d > 0).unwrap_or(0);
    let mut path = vec![start];
    let mut seen = vec![usize::MAX; downstream.len()];
    seen[start] = 0;
    let mut cur = start;
    loop {
        let Some(&next) = downstream[cur].iter().find(|&&d| indegree[d] > 0) else {
            return path;
        };
        if seen[next] != usize::MAX {
            let mut cycle = path[seen[next]..].to_vec();
            cycle.push(next);
            return cycle;
        }
        seen[next] = path.len();
        path.push(next);
        cur = next;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(steps: &str) -> PipelineSpec {
        PipelineSpec::from_yaml(&format!(
            "apiVersion: datakiln.io/v1\nkind: Pipeline\nmetadata: {{ name: t }}\nsteps:\n{steps}"
        ))
        .unwrap()
    }

    #[test]
    fn orders_producers_first() {
        let s = spec(
            "  - { id: sink, type: sink.csv, input: b }\n  - { id: b, type: transform.filter, input: a }\n  - { id: a, type: source.csv }\n",
        );
        let g = validate_graph(&s).unwrap();
        let ids: Vec<_> = g.topo_order.iter().map(|&i| s.steps[i].id.as_str()).collect();
        assert_eq!(ids, ["a", "b", "sink"]);
        assert!(g.is_consumed(&PortRef::new("a", "out")));
    }

    #[test]
    fn reports_cycle_path() {
        let s = spec(
            "  - { id: a, type: transform.filter, input: c }\n  - { id: b, type: transform.filter, input: a }\n  - { id: c, type: transform.filter, input: b }\n",
        );
        let err = validate_graph(&s).unwrap_err().to_string();
        assert!(err.contains("cycle: a -> b -> c -> a"), "{err}");
    }

    #[test]
    fn reports_all_problems() {
        let s = spec(
            "  - { id: a, type: source.csv }\n  - { id: a, type: source.csv }\n  - { id: Bad, type: x, input: nope }\n",
        );
        let SpecError::Invalid(d) = validate_graph(&s).unwrap_err() else { panic!() };
        assert_eq!(d.len(), 3, "{d:?}");
    }
}
