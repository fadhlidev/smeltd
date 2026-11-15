//! Graph-shape rules, checked after ids and references are known to be valid:
//! - pipelines are acyclic (records can't flow in circles) and have no duplicate links,
//! - workflows have exactly one start task, and every task is reachable from it.
//!
//! Workflows may loop (e.g. retry edges), so cycles are allowed there.
//! Graph algorithms come from `petgraph`.

use std::collections::BTreeSet;

use petgraph::Direction;
use petgraph::algo::toposort;
use petgraph::graphmap::DiGraphMap;
use petgraph::visit::Dfs;
use smeltd_core::{Error, Result};

use crate::model::{Definition, Pipeline, Workflow};

/// Runs the graph rules for either kind.
///
/// # Errors
/// [`Error::InvalidDefinition`] describing the first broken rule.
pub(crate) fn check_graph(def: &Definition) -> Result<()> {
    match def {
        Definition::Pipeline(p) => check_pipeline(p),
        Definition::Workflow(w) => check_workflow(w),
    }
}

/// Shorthand for an [`Error::InvalidDefinition`].
fn invalid(msg: String) -> Error {
    Error::InvalidDefinition(msg)
}

/// Rejects duplicate links and cycles (self-loops included).
fn check_pipeline(p: &Pipeline) -> Result<()> {
    let mut seen = BTreeSet::new();
    for l in &p.links {
        if !seen.insert((&l.from, &l.to, &l.port, l.kind)) {
            return Err(invalid(format!(
                "duplicate link `{}` -> `{}`",
                l.from, l.to
            )));
        }
    }
    let mut graph = DiGraphMap::<&str, ()>::new();
    for n in &p.nodes {
        graph.add_node(n.id.as_str());
    }
    for l in &p.links {
        graph.add_edge(l.from.as_str(), l.to.as_str(), ());
    }
    toposort(&graph, None).map(drop).map_err(|cycle| {
        invalid(format!(
            "links form a cycle through node `{}`",
            cycle.node_id()
        ))
    })
}

/// Requires one start task (no incoming edge from another task), with every
/// task reachable from it. An empty workflow is left to the engine's "no steps" check.
fn check_workflow(w: &Workflow) -> Result<()> {
    if w.tasks.is_empty() {
        return Ok(());
    }
    let mut graph = DiGraphMap::<&str, ()>::new();
    for t in &w.tasks {
        graph.add_node(t.id.as_str());
    }
    for e in &w.edges {
        graph.add_edge(e.from.as_str(), e.to.as_str(), ());
    }
    // Declaration order, so messages list tasks the way the file does.
    let starts: Vec<&str> = w
        .tasks
        .iter()
        .map(|t| t.id.as_str())
        .filter(|id| {
            graph
                .neighbors_directed(id, Direction::Incoming)
                .all(|from| from == *id)
        })
        .collect();
    let start = match starts.as_slice() {
        [one] => *one,
        [] => {
            return Err(invalid(
                "no start task: every task has an incoming edge".into(),
            ));
        }
        many => {
            return Err(invalid(format!(
                "several start tasks: `{}`; connect them so only one has no incoming edge",
                many.join("`, `")
            )));
        }
    };
    let mut reached = BTreeSet::new();
    let mut dfs = Dfs::new(&graph, start);
    while let Some(id) = dfs.next(&graph) {
        reached.insert(id);
    }
    match w.tasks.iter().find(|t| !reached.contains(t.id.as_str())) {
        Some(t) => Err(invalid(format!(
            "task `{}` is unreachable from start task `{start}`",
            t.id
        ))),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::{PIPELINE, WORKFLOW};

    /// Parses and runs only the graph rules.
    fn graph_err(src: &str) -> Option<String> {
        let def: Definition = serde_norway::from_str(src).expect("fixture parses");
        check_graph(&def).err().map(|e| e.to_string())
    }

    /// Pipeline with nodes a..d and the given links.
    fn pipeline(links: &str) -> String {
        format!(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: [{{id: a, type: t}}, {{id: b, type: t}}, {{id: c, type: t}}, {{id: d, type: t}}]\nlinks: [{links}]\n"
        )
    }

    /// Workflow with tasks a..d and the given edges.
    fn workflow(edges: &str) -> String {
        format!(
            "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks: [{{id: a, type: t}}, {{id: b, type: t}}, {{id: c, type: t}}, {{id: d, type: t}}]\nedges: [{edges}]\n"
        )
    }

    /// Fixtures, fan-out/fan-in and unlinked nodes are all fine.
    #[test]
    fn accepts_valid_graphs() {
        assert_eq!(graph_err(PIPELINE), None);
        assert_eq!(graph_err(WORKFLOW), None);
        assert_eq!(
            graph_err(&pipeline(
                "{from: a, to: b}, {from: a, to: c}, {from: b, to: d}, {from: c, to: d}"
            )),
            None
        );
        assert_eq!(graph_err(&pipeline("")), None, "unlinked nodes");
    }

    /// Cycles and self-loops in pipelines are rejected and name a node on the cycle.
    #[test]
    fn rejects_pipeline_cycles() {
        let msg = graph_err(&pipeline(
            "{from: a, to: b}, {from: b, to: c}, {from: c, to: a}",
        ))
        .expect("cycle");
        assert!(msg.contains("cycle through node"), "{msg}");
        assert!(
            graph_err(&pipeline("{from: d, to: d}"))
                .expect("self")
                .contains("`d`")
        );
    }

    /// Same link twice is an error, but different ports or kinds are distinct links.
    #[test]
    fn rejects_duplicate_links_only() {
        let msg = graph_err(&pipeline("{from: a, to: b}, {from: a, to: b}")).expect("dup");
        assert!(msg.contains("duplicate link `a` -> `b`"), "{msg}");
        assert_eq!(
            graph_err(&pipeline(
                "{from: a, to: b, port: x}, {from: a, to: b, port: y}"
            )),
            None
        );
        assert_eq!(
            graph_err(&pipeline("{from: a, to: b}, {from: a, to: b, kind: error}")),
            None
        );
    }

    /// One start, everything reachable, loops allowed (including self-loops on the start).
    #[test]
    fn accepts_workflows_with_loops() {
        assert_eq!(
            graph_err(&workflow(
                "{from: a, to: b}, {from: b, to: c}, {from: c, to: b}, {from: b, to: d}"
            )),
            None
        );
        assert_eq!(
            graph_err(&workflow(
                "{from: a, to: a}, {from: a, to: b}, {from: a, to: c}, {from: a, to: d}"
            )),
            None
        );
        assert_eq!(
            graph_err("apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks: []\n"),
            None
        );
    }

    /// Several start tasks are listed in file order.
    #[test]
    fn rejects_several_starts() {
        let msg = graph_err(&workflow("{from: a, to: b}")).expect("starts");
        assert!(msg.contains("several start tasks: `a`, `c`, `d`"), "{msg}");
    }

    /// A workflow where everything has an incoming edge has no start.
    #[test]
    fn rejects_missing_start() {
        let msg = graph_err(&workflow(
            "{from: a, to: b}, {from: b, to: c}, {from: c, to: d}, {from: d, to: a}",
        ))
        .expect("no start");
        assert!(msg.contains("no start task"), "{msg}");
    }

    /// An island loop with no way in is unreachable even though there is one start.
    #[test]
    fn rejects_unreachable_tasks() {
        let msg = graph_err(&workflow(
            "{from: a, to: b}, {from: c, to: d}, {from: d, to: c}",
        ))
        .expect("island");
        assert!(
            msg.contains("task `c` is unreachable from start task `a`"),
            "{msg}"
        );
    }
}
