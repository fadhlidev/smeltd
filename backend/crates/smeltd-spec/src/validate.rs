//! Structural validation that serde can't express: api version, parameter
//! declarations, unique ids, connections that point to real steps, then the
//! graph shape ([`crate::graph`]).
//!
//! Per-node checks (known types, config, ports) are out of scope here. They run
//! in the engine, where the node registry is available.

use std::collections::BTreeSet;

use smeltd_core::{Error, Result};

use crate::API_VERSION;
use crate::graph::check_graph;
use crate::model::Definition;
use crate::params::check_params;

impl Definition {
    /// Checks structural rules and fails on the first violation.
    /// It reports only that one so the message stays short and actionable.
    ///
    /// # Errors
    /// [`Error::InvalidDefinition`] for an unsupported `apiVersion`, a bad
    /// parameter declaration, duplicate step ids, or a link/edge that references
    /// an unknown id, or a graph-shape violation (see [`crate::graph`]).
    pub fn validate(&self) -> Result<()> {
        let (api, ids, refs) = self.graph_view();
        check_api_version(api)?;
        check_params(self.params())?;
        let known = unique_ids(&ids)?;
        check_references(&known, &refs)?;
        check_graph(self)
    }

    /// Flattens both kinds into the same shape (api version, step ids, connections),
    /// so the rules below are written once.
    fn graph_view(&self) -> (&str, Vec<&str>, Vec<(&str, &str)>) {
        match self {
            Self::Pipeline(p) => (
                &p.api_version,
                p.nodes.iter().map(|n| n.id.as_str()).collect(),
                p.links
                    .iter()
                    .map(|l| (l.from.as_str(), l.to.as_str()))
                    .collect(),
            ),
            Self::Workflow(w) => (
                &w.api_version,
                w.tasks.iter().map(|t| t.id.as_str()).collect(),
                w.edges
                    .iter()
                    .map(|e| (e.from.as_str(), e.to.as_str()))
                    .collect(),
            ),
        }
    }
}

/// Rejects any `apiVersion` other than [`API_VERSION`].
fn check_api_version(api: &str) -> Result<()> {
    if api == API_VERSION {
        Ok(())
    } else {
        Err(Error::InvalidDefinition(format!(
            "unsupported apiVersion `{api}`, expected `{API_VERSION}`"
        )))
    }
}

/// Collects step ids into a set and fails on the first duplicate.
fn unique_ids<'a>(ids: &[&'a str]) -> Result<BTreeSet<&'a str>> {
    let mut seen = BTreeSet::new();
    for id in ids {
        if !seen.insert(*id) {
            return Err(Error::InvalidDefinition(format!("duplicate id `{id}`")));
        }
    }
    Ok(seen)
}

/// Ensures both ends of every connection exist in `known`.
fn check_references(known: &BTreeSet<&str>, refs: &[(&str, &str)]) -> Result<()> {
    for end in refs.iter().flat_map(|(from, to)| [from, to]) {
        if !known.contains(end) {
            return Err(Error::InvalidDefinition(format!(
                "unknown id `{end}` in connection"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::{PIPELINE, WORKFLOW};

    /// Parses without validating, so each test can check one rule on its own.
    fn raw(src: &str) -> Definition {
        serde_norway::from_str(src).expect("fixture parses")
    }

    /// Returns the `InvalidDefinition` message, or panics on any other outcome.
    fn invalid_msg(src: &str) -> String {
        match raw(src).validate() {
            Err(Error::InvalidDefinition(msg)) => msg,
            other => panic!("expected InvalidDefinition, got {other:?}"),
        }
    }

    /// Both fixtures are valid.
    #[test]
    fn valid_fixtures_pass() {
        raw(PIPELINE).validate().expect("pipeline");
        raw(WORKFLOW).validate().expect("workflow");
    }

    /// A wrong apiVersion is rejected, and the message names both versions.
    #[test]
    fn rejects_wrong_api_version() {
        let msg = invalid_msg(&PIPELINE.replace("smeltd/v1", "smeltd/v2"));
        assert!(
            msg.contains("smeltd/v2") && msg.contains(API_VERSION),
            "{msg}"
        );
    }

    /// Parameter rules run as part of validation, on both kinds.
    #[test]
    fn rejects_bad_params() {
        let bad = "params:\n  1X: y\n";
        assert!(invalid_msg(&format!("{PIPELINE}{bad}")).contains("param `1X`"));
        assert!(invalid_msg(&format!("{WORKFLOW}{bad}")).contains("param `1X`"));
    }

    /// Duplicate ids are rejected in pipelines and workflows alike.
    #[test]
    fn rejects_duplicate_ids() {
        assert!(
            invalid_msg(&PIPELINE.replace("id: log", "id: gen")).contains("duplicate id `gen`")
        );
        assert!(invalid_msg(&WORKFLOW.replace("id: load", "id: start")).contains("duplicate id"));
    }

    /// Unknown ids on either end of a connection are rejected.
    #[test]
    fn rejects_dangling_connections() {
        assert!(invalid_msg(&PIPELINE.replace("to: log", "to: nope")).contains("`nope`"));
        assert!(invalid_msg(&PIPELINE.replace("from: gen", "from: ghost")).contains("`ghost`"));
        assert!(invalid_msg(&WORKFLOW.replace("to: load", "to: x")).contains("`x`"));
    }

    /// Graph rules run last, after references are known to be valid.
    #[test]
    fn runs_graph_rules() {
        let src =
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: x\nnodes:\n  - { id: a, type: t }\n";
        raw(src).validate().expect("no links");
        let looped = format!("{src}links:\n  - {{ from: a, to: a }}\n");
        assert!(invalid_msg(&looped).contains("cycle"));
    }

    /// The helpers behave correctly on empty input.
    #[test]
    fn helpers_handle_empty_input() {
        assert!(unique_ids(&[]).expect("empty").is_empty());
        check_references(&BTreeSet::new(), &[]).expect("no refs");
        assert!(check_references(&BTreeSet::new(), &[("a", "b")]).is_err());
    }
}
