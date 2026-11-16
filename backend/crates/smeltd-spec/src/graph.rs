//! Graph-shape rules, checked after ids and references are known to be valid:
//! - pipelines are acyclic (records can't flow in circles) and have no duplicate links,
//! - workflows have exactly one start task, and every task is reachable from it.
//!
//! Workflows may loop (e.g. retry edges), so cycles are allowed there.
//! Graph algorithms come from `petgraph`.

use std::collections::{BTreeMap, BTreeSet};

use petgraph::Direction;
use petgraph::algo::toposort;
use petgraph::graphmap::DiGraphMap;
use petgraph::visit::Dfs;
use smeltd_core::{Diagnostic, KeyPath};

use crate::model::{Definition, Pipeline, Workflow};

/// Runs the graph rules for either kind and returns every problem found.
pub(crate) fn check_graph(def: &Definition) -> Vec<Diagnostic> {
    match def {
        Definition::Pipeline(p) => check_pipeline(p),
        Definition::Workflow(w) => check_workflow(w),
    }
}

/// Path of the `i`-th entry of a top-level list, e.g. `nodes[2]`.
fn item(list: &str, i: usize) -> KeyPath {
    KeyPath::root().key(list).index(i)
}

/// Rejects duplicate links and cycles (self-loops included).
fn check_pipeline(p: &Pipeline) -> Vec<Diagnostic> {
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    for (i, l) in p.links.iter().enumerate() {
        if !seen.insert((&l.from, &l.to, &l.port, &l.input, l.kind)) {
            out.push(
                Diagnostic::error(format!(
                    "The link from \"{}\" to \"{}\" is listed twice. Remove one of them.",
                    l.from, l.to
                ))
                .with_detail(format!("duplicate link `{}` -> `{}`", l.from, l.to))
                .at_path(item("links", i)),
            );
        }
    }
    let mut graph = DiGraphMap::<&str, ()>::new();
    for n in &p.nodes {
        graph.add_node(n.id.as_str());
    }
    for l in &p.links {
        graph.add_edge(l.from.as_str(), l.to.as_str(), ());
    }
    out.extend(unconnected(p, &graph));
    if let Err(cycle) = toposort(&graph, None) {
        let id = cycle.node_id();
        let at = p.nodes.iter().position(|n| n.id == id).unwrap_or_default();
        out.push(
            Diagnostic::error(format!(
                "Links go in a circle through \"{id}\". Records can't flow in a loop, so remove one of those links."
            ))
            .with_detail(format!("links form a cycle through node `{id}`"))
            .at_step(id)
            .at_path(item("nodes", at)),
        );
    }
    out
}

/// Warns about nodes with no link in or out. They still run, but on their own,
/// which in a pipeline of several nodes is usually a forgotten link.
fn unconnected(p: &Pipeline, graph: &DiGraphMap<&str, ()>) -> Vec<Diagnostic> {
    if p.nodes.len() < 2 {
        return Vec::new();
    }
    p.nodes
        .iter()
        .enumerate()
        .filter(|(_, n)| {
            graph
                .neighbors_directed(&n.id, Direction::Incoming)
                .next()
                .is_none()
                && graph
                    .neighbors_directed(&n.id, Direction::Outgoing)
                    .next()
                    .is_none()
        })
        .map(|(i, n)| {
            Diagnostic::warning(format!(
                "Node \"{}\" isn't linked to anything, so its records go nowhere.",
                n.id
            ))
            .with_detail(format!("node `{}` has no incoming or outgoing link", n.id))
            .at_step(&n.id)
            .at_path(item("nodes", i))
        })
        .collect()
}

/// Requires one start task (no incoming edge from another task), with every
/// task reachable from it. An empty workflow is left to the engine's "no steps" check.
fn check_workflow(w: &Workflow) -> Vec<Diagnostic> {
    if w.tasks.is_empty() {
        return Vec::new();
    }
    let index: BTreeMap<&str, usize> = w
        .tasks
        .iter()
        .enumerate()
        .map(|(i, t)| (t.id.as_str(), i))
        .collect();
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
            return vec![
                Diagnostic::error(
                    "Every task has an edge coming into it, so there is no task to start from. Remove the edge into the first task.",
                )
                .with_detail("no start task: every task has an incoming edge")
                .at_path(KeyPath::root().key("edges")),
            ];
        }
        [first, rest @ ..] => {
            let list = starts
                .iter()
                .map(|s| format!("\"{s}\""))
                .collect::<Vec<_>>();
            return vec![
                Diagnostic::error(format!(
                    "Only one task can start the workflow, but {} have no edge coming in. Connect {} after another task.",
                    list.join(", "),
                    if rest.len() == 1 { "the extra one" } else { "the extra ones" }
                ))
                .with_detail(format!(
                    "several start tasks: `{}`; first is `{first}`",
                    starts.join("`, `")
                ))
                .at_step(rest[0])
                .at_path(item("tasks", index[rest[0]])),
            ];
        }
    };
    let mut reached = BTreeSet::new();
    let mut dfs = Dfs::new(&graph, start);
    while let Some(id) = dfs.next(&graph) {
        reached.insert(id);
    }
    w.tasks
        .iter()
        .enumerate()
        .filter(|(_, t)| !reached.contains(t.id.as_str()))
        .map(|(i, t)| {
            Diagnostic::error(format!(
                "Task \"{}\" never runs: no path leads to it from the start task \"{start}\".",
                t.id
            ))
            .with_detail(format!(
                "task `{}` is unreachable from start task `{start}`",
                t.id
            ))
            .at_step(&t.id)
            .at_path(item("tasks", i))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::{PIPELINE, WORKFLOW};

    /// Parses and runs only the graph rules; returns `(summary, detail, path)` per error.
    fn graph_errs(src: &str) -> Vec<(String, String, String)> {
        problems(src, true)
    }

    /// `(summary, detail, path)` of every error, or of every warning.
    fn problems(src: &str, errors: bool) -> Vec<(String, String, String)> {
        let def = Definition::parse(src).expect("fixture parses");
        check_graph(&def)
            .into_iter()
            .filter(|d| d.is_error() == errors)
            .map(|d| {
                (
                    d.summary,
                    d.detail.unwrap_or_default(),
                    d.location.path.map(|p| p.to_string()).unwrap_or_default(),
                )
            })
            .collect()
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
        assert!(graph_errs(PIPELINE).is_empty());
        assert!(graph_errs(WORKFLOW).is_empty());
        assert!(
            graph_errs(&pipeline(
                "{from: a, to: b}, {from: a, to: c}, {from: b, to: d}, {from: c, to: d}"
            ))
            .is_empty()
        );
        assert!(graph_errs(&pipeline("")).is_empty(), "unlinked nodes");
    }

    /// Nodes with no link at all are a warning, unless the pipeline has only one node.
    #[test]
    fn warns_about_unlinked_nodes() {
        let ws = problems(&pipeline("{from: a, to: b}"), false);
        let paths: Vec<&str> = ws.iter().map(|w| w.2.as_str()).collect();
        assert_eq!(paths, ["nodes[2]", "nodes[3]"]);
        assert_eq!(
            ws[0].0,
            "Node \"c\" isn't linked to anything, so its records go nowhere."
        );
        assert!(ws[0].1.contains("no incoming or outgoing link"));
        assert!(problems(PIPELINE, false).is_empty());
        let one = "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: [{id: a, type: t}]\n";
        assert!(
            problems(one, false).is_empty(),
            "a lone node is a whole pipeline"
        );
        assert!(
            problems(&workflow(""), false).is_empty(),
            "workflows use reachability"
        );
    }

    /// Cycles and self-loops in pipelines are rejected and name a node on the cycle.
    #[test]
    fn rejects_pipeline_cycles() {
        let es = graph_errs(&pipeline(
            "{from: a, to: b}, {from: b, to: c}, {from: c, to: a}",
        ));
        assert!(
            es[0].0.starts_with("Links go in a circle through"),
            "{es:?}"
        );
        assert!(es[0].1.contains("cycle through node"));
        let es = graph_errs(&pipeline("{from: d, to: d}"));
        assert_eq!(es[0].2, "nodes[3]");
        assert!(es[0].0.contains("\"d\""));
    }

    /// Same link twice is an error, but different ports or kinds are distinct links.
    #[test]
    fn rejects_duplicate_links_only() {
        let es = graph_errs(&pipeline("{from: a, to: b}, {from: a, to: b}"));
        assert_eq!(
            es,
            [(
                "The link from \"a\" to \"b\" is listed twice. Remove one of them.".into(),
                "duplicate link `a` -> `b`".into(),
                "links[1]".into()
            )]
        );
        assert!(
            graph_errs(&pipeline(
                "{from: a, to: b, port: x}, {from: a, to: b, port: y}"
            ))
            .is_empty()
        );
        assert!(
            graph_errs(&pipeline("{from: a, to: b}, {from: a, to: b, kind: error}")).is_empty()
        );
        assert!(
            graph_errs(&pipeline("{from: a, to: b}, {from: a, to: b, input: info}")).is_empty()
        );
    }

    /// One start, everything reachable, loops allowed (including self-loops on the start).
    #[test]
    fn accepts_workflows_with_loops() {
        assert!(
            graph_errs(&workflow(
                "{from: a, to: b}, {from: b, to: c}, {from: c, to: b}, {from: b, to: d}"
            ))
            .is_empty()
        );
        assert!(
            graph_errs(&workflow(
                "{from: a, to: a}, {from: a, to: b}, {from: a, to: c}, {from: a, to: d}"
            ))
            .is_empty()
        );
        assert!(
            graph_errs("apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks: []\n").is_empty()
        );
    }

    /// Several start tasks are listed in file order; the first extra one is pointed at.
    #[test]
    fn rejects_several_starts() {
        let es = graph_errs(&workflow("{from: a, to: b}"));
        assert_eq!(es.len(), 1);
        assert!(
            es[0]
                .0
                .contains("\"a\", \"c\", \"d\" have no edge coming in"),
            "{es:?}"
        );
        assert!(es[0].0.ends_with("the extra ones after another task."));
        assert!(es[0].1.contains("several start tasks: `a`, `c`, `d`"));
        assert_eq!(es[0].2, "tasks[2]");
        let two = graph_errs(&workflow("{from: a, to: b}, {from: b, to: c}"));
        assert!(two[0].0.contains("Connect the extra one after"), "{two:?}");
    }

    /// A workflow where everything has an incoming edge has no start.
    #[test]
    fn rejects_missing_start() {
        let es = graph_errs(&workflow(
            "{from: a, to: b}, {from: b, to: c}, {from: c, to: d}, {from: d, to: a}",
        ));
        assert!(es[0].0.contains("no task to start from"), "{es:?}");
        assert_eq!(es[0].2, "edges");
    }

    /// Every task on an island loop is reported, not just the first.
    #[test]
    fn rejects_unreachable_tasks() {
        let es = graph_errs(&workflow(
            "{from: a, to: b}, {from: c, to: d}, {from: d, to: c}",
        ));
        assert_eq!(es.len(), 2, "{es:?}");
        assert_eq!(
            es[0].0,
            "Task \"c\" never runs: no path leads to it from the start task \"a\"."
        );
        assert_eq!(es[0].1, "task `c` is unreachable from start task `a`");
        assert_eq!(
            (es[0].2.as_str(), es[1].2.as_str()),
            ("tasks[2]", "tasks[3]")
        );
    }
}
