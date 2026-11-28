//! Structural validation that serde can't express: api version, parameter
//! declarations, task timeouts and retries, unique ids, connections that
//! point to real steps, then the graph shape ([`crate::graph`]).
//!
//! Every rule reports every problem it finds, so a user fixes a file in one
//! pass instead of one error per run. Each problem carries a key path; the
//! loader turns it into a line and column.
//!
//! Per-node checks (known types, config, ports) are out of scope here. They run
//! in the engine, where the node registry is available.

use std::collections::BTreeMap;

use smeltd_core::{Diagnostic, Diagnostics, KeyPath, Result};

use crate::API_VERSION;
use crate::graph::check_graph;
use crate::model::Definition;
use crate::params::check_params;
use crate::suggest;
use crate::timing::{check_run_timeout, check_timing};
use crate::vars::check_templates;

/// The words a kind uses for its parts, so messages read naturally for both.
struct Terms {
    /// List key of the steps (`nodes` / `tasks`).
    steps: &'static str,
    /// One step, capitalised (`Node` / `Task`).
    step: &'static str,
    /// List key of the connections (`links` / `edges`).
    conns: &'static str,
    /// One connection (`link` / `edge`).
    conn: &'static str,
}

/// Both kinds flattened into the same shape: api version, step ids, connections.
struct View<'a> {
    /// `apiVersion` value.
    api: &'a str,
    /// Step ids in file order.
    ids: Vec<&'a str>,
    /// `(from, to)` per connection, in file order.
    refs: Vec<(&'a str, &'a str)>,
    /// Wording for this kind.
    terms: Terms,
}

impl Definition {
    /// Runs every structural rule and returns all problems found (errors and
    /// warnings). Graph rules only run when ids and references are sound,
    /// because a dangling reference would make their results misleading.
    pub fn diagnose(&self) -> Diagnostics {
        let v = self.view();
        let mut out = Diagnostics::new();
        out.extend(check_api_version(v.api));
        out.extend(check_params(self.params()));
        out.extend(check_run_timeout(self));
        match self {
            Self::Pipeline(p) => out.extend(check_copies(p)),
            Self::Workflow(w) => out.extend(check_timing(w)),
        }
        out.extend(check_templates(self));
        let ids = unique_ids(&v);
        let refs = check_references(&v);
        let sound = ids.is_empty() && refs.is_empty();
        out.extend(ids);
        out.extend(refs);
        if sound {
            out.extend(check_graph(self));
        }
        out
    }

    /// Runs [`Definition::diagnose`] and fails if any problem is an error.
    ///
    /// # Errors
    /// [`smeltd_core::Error::InvalidDefinition`] carrying every problem found.
    pub fn validate(&self) -> Result<Diagnostics> {
        self.diagnose().into_result()
    }

    /// Flattens both kinds into a [`View`], so the rules below are written once.
    fn view(&self) -> View<'_> {
        match self {
            Self::Pipeline(p) => View {
                api: &p.api_version,
                ids: p.nodes.iter().map(|n| n.id.as_str()).collect(),
                refs: p
                    .links
                    .iter()
                    .map(|l| (l.from.as_str(), l.to.as_str()))
                    .collect(),
                terms: Terms {
                    steps: "nodes",
                    step: "Node",
                    conns: "links",
                    conn: "link",
                },
            },
            Self::Workflow(w) => View {
                api: &w.api_version,
                ids: w.tasks.iter().map(|t| t.id.as_str()).collect(),
                refs: w
                    .edges
                    .iter()
                    .map(|e| (e.from.as_str(), e.to.as_str()))
                    .collect(),
                terms: Terms {
                    steps: "tasks",
                    step: "Task",
                    conns: "edges",
                    conn: "edge",
                },
            },
        }
    }
}

/// Rejects any `apiVersion` other than [`API_VERSION`].
fn check_api_version(api: &str) -> Option<Diagnostic> {
    (api != API_VERSION).then(|| {
        Diagnostic::error(format!(
            "This file uses apiVersion \"{api}\", which this version of smeltd can't read or upgrade. Use \"{API_VERSION}\"."
        ))
        .with_detail(format!(
            "unsupported apiVersion `{api}`, expected `{API_VERSION}`"
        ))
        .at_path(KeyPath::root().key("apiVersion"))
    })
}

/// Rejects `copies: 0` (a node that never runs would silently drop its
/// input) and blank `partition_by` fields, and flags `partition_by` on a
/// node with one copy, where it does nothing.
fn check_copies(p: &crate::Pipeline) -> Vec<Diagnostic> {
    let mut out = Vec::new();
    for (i, n) in p.nodes.iter().enumerate() {
        let at = |key: &str| KeyPath::root().key("nodes").index(i).key(key);
        if n.copies == 0 {
            out.push(
                Diagnostic::error(format!("Node \"{}\" needs at least 1 copy to run.", n.id))
                    .with_detail(format!("nodes[{i}].copies is 0"))
                    .at_step(&n.id)
                    .at_path(at("copies")),
            );
        }
        for (j, f) in n.partition_by.iter().enumerate() {
            if f.trim().is_empty() {
                out.push(
                    Diagnostic::error(format!(
                        "Node \"{}\" has an empty field name in \"partition_by\".",
                        n.id
                    ))
                    .with_detail(format!("nodes[{i}].partition_by[{j}] is blank"))
                    .at_step(&n.id)
                    .at_path(at("partition_by").index(j)),
                );
            }
        }
        if n.copies == 1 && !n.partition_by.is_empty() {
            out.push(
                Diagnostic::warning(format!(
                    "Node \"{}\" runs as one copy, so \"partition_by\" does nothing. Set \"copies\" above 1 or remove it.",
                    n.id
                ))
                .with_detail(format!("nodes[{i}].copies is 1"))
                .at_step(&n.id)
                .at_path(at("partition_by")),
            );
        }
    }
    out
}

/// Reports every repeated step id, pointing at each repeat (not the first use).
fn unique_ids(v: &View<'_>) -> Vec<Diagnostic> {
    let mut first: BTreeMap<&str, usize> = BTreeMap::new();
    let mut out = Vec::new();
    for (i, id) in v.ids.iter().enumerate() {
        if let Some(&was) = first.get(id) {
            out.push(
                Diagnostic::error(format!(
                    "{} id \"{id}\" is used twice. Give each {} its own id.",
                    v.terms.step,
                    v.terms.step.to_lowercase()
                ))
                .with_detail(format!(
                    "duplicate id `{id}` at {steps}[{was}] and {steps}[{i}]",
                    steps = v.terms.steps
                ))
                .at_step(*id)
                .at_path(KeyPath::root().key(v.terms.steps).index(i).key("id")),
            );
        } else {
            first.insert(id, i);
        }
    }
    out
}

/// Reports every connection end that names an unknown step, suggesting the
/// closest existing id.
fn check_references(v: &View<'_>) -> Vec<Diagnostic> {
    let mut out = Vec::new();
    for (i, (from, to)) in v.refs.iter().enumerate() {
        for (end, id) in [("from", from), ("to", to)] {
            if v.ids.contains(id) {
                continue;
            }
            out.push(
                Diagnostic::error(format!(
                    "This {} points to \"{id}\", but there is no {} with that id.{}",
                    v.terms.conn,
                    v.terms.step.to_lowercase(),
                    suggest::hint(id, v.ids.iter().copied())
                ))
                .with_detail(format!("unknown id `{id}` in {}[{i}].{end}", v.terms.conns))
                .at_path(KeyPath::root().key(v.terms.conns).index(i).key(end)),
            );
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::{PIPELINE, WORKFLOW};

    /// Parses without validating, so each test can check one rule on its own.
    fn raw(src: &str) -> Definition {
        Definition::parse(src).expect("fixture parses")
    }

    /// `(summary, detail, path)` of every problem.
    fn problems(src: &str) -> Vec<(String, String, String)> {
        raw(src)
            .diagnose()
            .into_iter()
            .map(|d| {
                (
                    d.summary,
                    d.detail.unwrap_or_default(),
                    d.location.path.map(|p| p.to_string()).unwrap_or_default(),
                )
            })
            .collect()
    }

    /// Both fixtures are valid, and `validate` agrees with `diagnose`.
    #[test]
    fn valid_fixtures_pass() {
        assert!(raw(PIPELINE).validate().expect("pipeline").is_empty());
        assert!(raw(WORKFLOW).validate().expect("workflow").is_empty());
        let bad = raw(&PIPELINE.replace("to: log", "to: nope"));
        assert!(bad.validate().is_err());
    }

    /// A wrong apiVersion is rejected, and the message names both versions.
    #[test]
    fn rejects_wrong_api_version() {
        let ps = problems(&PIPELINE.replace("smeltd/v1", "smeltd/v2"));
        assert!(
            ps[0].0.contains("smeltd/v2") && ps[0].0.contains(API_VERSION),
            "{ps:?}"
        );
        assert_eq!(ps[0].2, "apiVersion");
    }

    /// Parameter rules run as part of validation, on both kinds.
    #[test]
    fn rejects_bad_params() {
        let bad = "params:\n  1X: y\n";
        for base in [PIPELINE, WORKFLOW] {
            let ps = problems(&format!("{base}{bad}"));
            assert_eq!(ps[0].2, "params.1X", "{ps:?}");
        }
    }

    /// `copies: 0` is an error pointing at the key.
    #[test]
    fn rejects_zero_copies() {
        let p = problems(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - { id: a, type: x, copies: 0 }\n",
        );
        assert_eq!(
            p,
            [(
                "Node \"a\" needs at least 1 copy to run.".to_owned(),
                "nodes[0].copies is 0".to_owned(),
                "nodes[0].copies".to_owned()
            )]
        );
    }

    /// A blank `partition_by` field is an error at its index; `partition_by`
    /// on one copy is a warning; on several copies with real fields it's fine.
    #[test]
    fn checks_partition_by() {
        let head = "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n";
        let p = problems(&format!(
            "{head}  - {{ id: a, type: x, copies: 2, partition_by: [k, ' '] }}\n"
        ));
        assert_eq!(
            p,
            [(
                "Node \"a\" has an empty field name in \"partition_by\".".to_owned(),
                "nodes[0].partition_by[1] is blank".to_owned(),
                "nodes[0].partition_by[1]".to_owned()
            )]
        );
        let d = raw(&format!(
            "{head}  - {{ id: a, type: x, partition_by: [k] }}\n"
        ))
        .diagnose();
        let w: Vec<_> = d.iter().collect();
        assert_eq!(w.len(), 1, "{w:?}");
        assert_eq!(w[0].severity, smeltd_core::Severity::Warning);
        assert_eq!(
            w[0].summary,
            "Node \"a\" runs as one copy, so \"partition_by\" does nothing. Set \"copies\" above 1 or remove it."
        );
        assert!(
            problems(&format!(
                "{head}  - {{ id: a, type: x, copies: 3, partition_by: [k] }}\n"
            ))
            .is_empty()
        );
    }

    /// Every duplicate id is reported at the repeat, with both positions in the detail.
    #[test]
    fn rejects_duplicate_ids() {
        let ps = problems(&PIPELINE.replace("id: log", "id: gen"));
        assert_eq!(
            ps[0],
            (
                "Node id \"gen\" is used twice. Give each node its own id.".into(),
                "duplicate id `gen` at nodes[0] and nodes[1]".into(),
                "nodes[1].id".into()
            )
        );
        let ps = problems(&WORKFLOW.replace("id: load", "id: start"));
        assert!(
            ps[0].0.starts_with("Task id \"start\" is used twice"),
            "{ps:?}"
        );
    }

    /// Unknown ids on either end are reported, each with a suggestion when close.
    #[test]
    fn rejects_dangling_connections() {
        let ps = problems(&PIPELINE.replace("to: log", "to: logg"));
        assert_eq!(
            ps[0],
            (
                "This link points to \"logg\", but there is no node with that id. Did you mean \"log\"?".into(),
                "unknown id `logg` in links[0].to".into(),
                "links[0].to".into()
            )
        );
        let both = problems(&PIPELINE.replace("from: gen, to: log", "from: ghost, to: zzz"));
        assert_eq!(both.len(), 2, "{both:?}");
        assert_eq!(both[0].2, "links[0].from");
        let ps = problems(&WORKFLOW.replace("to: load", "to: x"));
        assert!(
            ps[0]
                .0
                .starts_with("This edge points to \"x\", but there is no task"),
            "{ps:?}"
        );
    }

    /// Graph rules run only when ids and references are sound.
    #[test]
    fn runs_graph_rules_only_on_sound_graphs() {
        let src =
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: x\nnodes:\n  - { id: a, type: t }\n";
        assert!(raw(src).diagnose().is_empty(), "no links");
        let looped = format!("{src}links:\n  - {{ from: a, to: a }}\n");
        assert!(problems(&looped)[0].1.contains("cycle"));
        let dangling = format!("{src}links:\n  - {{ from: a, to: a }}\n  - {{ from: a, to: b }}\n");
        let ps = problems(&dangling);
        assert_eq!(ps.len(), 1, "graph rules skipped: {ps:?}");
    }

    /// Problems from several rules are all collected in one pass.
    #[test]
    fn collects_everything_at_once() {
        let src = PIPELINE
            .replace("smeltd/v1", "v0")
            .replace("id: log", "id: gen")
            .replace("to: log", "to: nope");
        assert_eq!(raw(&src).diagnose().error_count(), 3);
    }
}
