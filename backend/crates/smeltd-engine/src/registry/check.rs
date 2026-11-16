//! Whole-definition checks that need the registry: every step type is known,
//! every config parses, and every link uses a port its source node really has
//! and an input its target node really has.
//!
//! Structural and graph rules run first, in [`Definition::diagnose`]. Every
//! problem is collected, each with its full key path (`nodes[2].times`).

use smeltd_core::{Diagnostic, Diagnostics, KeyPath, Result};
use smeltd_spec::{Definition, LinkKind, Pipeline, source, suggest};

use super::Registry;
use crate::vars::awaits_value;

impl Registry {
    /// Every problem in `def`: structure and graph first, then step types,
    /// configs and ports. Step checks are skipped when the structure is broken,
    /// since ids and links can't be trusted then.
    pub fn diagnose(&self, def: &Definition) -> Diagnostics {
        let mut out = def.diagnose();
        if !out.has_errors() {
            out.extend(self.check_steps(def));
        }
        out
    }

    /// Step checks only: types, configs (including each node's build checks)
    /// and ports. For callers that already ran [`Definition::diagnose`].
    pub fn check_steps(&self, def: &Definition) -> Diagnostics {
        let mut out = Diagnostics::new();
        match def {
            Definition::Pipeline(p) => {
                for (i, n) in p.nodes.iter().enumerate() {
                    let at = KeyPath::root().key("nodes").index(i);
                    if let Err(d) = self.check_node_config(&n.id, &n.node_type, &n.config) {
                        // A key holding `${...}` is checked by the run, once
                        // its value is known.
                        if awaits_value(&n.config, &d) {
                            continue;
                        }
                        out.push(d.under(&at));
                    }
                }
                out.extend(self.check_ports(p));
                out.extend(self.check_inputs(p));
                out.extend(self.check_copies(p));
            }
            Definition::Workflow(w) => {
                for (i, t) in w.tasks.iter().enumerate() {
                    let at = KeyPath::root().key("tasks").index(i);
                    if let Err(d) = self.check_task_config(&t.id, &t.task_type, &t.config) {
                        if awaits_value(&t.config, &d) {
                            continue;
                        }
                        out.push(d.under(&at));
                    }
                }
            }
        }
        out
    }

    /// Every problem in a YAML document, each with a line and column when
    /// known: syntax, shape, structure, then step checks. This is what
    /// `smeltd validate`, `/validate` and every run use.
    pub fn check_source(&self, src: &str) -> (Option<Definition>, Diagnostics) {
        let (def, mut ds) = Definition::check_source(src);
        if let Some(def) = def.as_ref().filter(|_| !ds.has_errors()) {
            ds.extend(self.check_steps(def));
            source::fill_locations(src, &mut ds);
        }
        (def, ds)
    }

    /// Reads a document that must be runnable.
    ///
    /// # Errors
    /// [`smeltd_core::Error::InvalidDefinition`] with every problem found by
    /// [`Registry::check_source`] if any of them is an error.
    pub fn load(&self, src: &str) -> Result<Definition> {
        let (def, ds) = self.check_source(src);
        ds.into_result()?;
        def.ok_or_else(|| {
            Diagnostic::error("The file could not be read for an unknown reason.").into()
        })
    }

    /// Runs [`Registry::diagnose`] and fails if any problem is an error.
    ///
    /// # Errors
    /// [`smeltd_core::Error::InvalidDefinition`] carrying every problem found.
    pub fn check_definition(&self, def: &Definition) -> Result<Diagnostics> {
        self.diagnose(def).into_result()
    }

    /// Checks each link's `port` against its source node's outputs (which may
    /// depend on the node's config). Error links carry rejected records and
    /// never take a port. Links from unknown node types, or from nodes whose
    /// config doesn't read, are skipped: that problem is already reported.
    fn check_ports(&self, p: &Pipeline) -> Vec<Diagnostic> {
        let mut out = Vec::new();
        for (i, l) in p.links.iter().enumerate() {
            let Some(outputs) = p
                .nodes
                .iter()
                .find(|n| n.id == l.from)
                .and_then(|n| (self.nodes.get(n.node_type.as_str())?.outputs)(&n.config))
            else {
                continue;
            };
            let outputs: Vec<&str> = outputs.iter().map(String::as_str).collect();
            let at = KeyPath::root().key("links").index(i);
            let link = format!("link `{}` -> `{}`", l.from, l.to);
            let problem = match (l.kind, l.port.as_deref()) {
                (LinkKind::Error, Some(_)) => Some((
                    "An error link can't use a port. Remove \"port\".".to_owned(),
                    format!("{link}: error links take no port"),
                    at.clone().key("port"),
                )),
                (LinkKind::Main, None) if !outputs.is_empty() => Some((
                    format!(
                        "Node \"{}\" has several outputs. Pick one with \"port\": \"{}\".",
                        l.from,
                        outputs.join("\", \"")
                    ),
                    format!(
                        "{link}: missing port, expected one of `{}`",
                        outputs.join("`, `")
                    ),
                    at.clone(),
                )),
                (LinkKind::Main, Some(port)) if !outputs.contains(&port) => Some(unknown_end(
                    "output",
                    "port",
                    &l.from,
                    port,
                    &outputs,
                    &link,
                    at.clone(),
                )),
                _ => None,
            };
            if let Some((summary, detail, path)) = problem {
                out.push(Diagnostic::error(summary).with_detail(detail).at_path(path));
            }
        }
        out
    }

    /// Flags `copies` above 1 on node types that only work as one copy.
    fn check_copies(&self, p: &Pipeline) -> Vec<Diagnostic> {
        p.nodes
            .iter()
            .enumerate()
            .filter(|(_, n)| {
                n.copies > 1
                    && self
                        .nodes
                        .get(n.node_type.as_str())
                        .is_some_and(|e| e.single_copy)
            })
            .map(|(i, n)| {
                Diagnostic::error(format!(
                    "Node \"{}\" runs as a single copy. Remove \"copies\".",
                    n.id
                ))
                .with_detail(format!(
                    "`{}` nodes keep an order or read whole inputs, so copies would repeat or reorder records",
                    n.node_type
                ))
                .at_path(KeyPath::root().key("nodes").index(i).key("copies"))
            })
            .collect()
    }

    /// Checks each link's `input` against its target node's named inputs.
    /// Links into unknown node types are skipped (already reported).
    fn check_inputs(&self, p: &Pipeline) -> Vec<Diagnostic> {
        let mut out = Vec::new();
        for (i, l) in p.links.iter().enumerate() {
            let Some(input) = l.input.as_deref() else {
                continue;
            };
            let Some(entry) = p
                .nodes
                .iter()
                .find(|n| n.id == l.to)
                .and_then(|n| self.nodes.get(n.node_type.as_str()))
            else {
                continue;
            };
            if entry.inputs.contains(&input) {
                continue;
            }
            let at = KeyPath::root().key("links").index(i);
            let link = format!("link `{}` -> `{}`", l.from, l.to);
            let (summary, detail, path) =
                unknown_end("input", "input", &l.to, input, entry.inputs, &link, at);
            out.push(Diagnostic::error(summary).with_detail(detail).at_path(path));
        }
        out
    }
}

/// Problem for a link naming an `end` (`output` / `input`) that `node` doesn't
/// have: "remove the key" when the node has none, otherwise a hint or the list.
/// `key` is the link key at fault (`port` / `input`).
fn unknown_end(
    end: &str,
    key: &str,
    node: &str,
    name: &str,
    names: &[&str],
    link: &str,
    at: KeyPath,
) -> (String, String, KeyPath) {
    let at = at.key(key);
    if names.is_empty() {
        return (
            format!("Node \"{node}\" has a single {end}. Remove \"{key}\"."),
            format!("{link}: node `{node}` has no named {end}s"),
            at,
        );
    }
    let hint = suggest::hint(name, names.iter().copied());
    let hint = if hint.is_empty() {
        format!(" Use one of: \"{}\".", names.join("\", \""))
    } else {
        hint
    };
    (
        format!("Node \"{node}\" has no {end} \"{name}\".{hint}"),
        format!(
            "{link}: unknown {end} `{name}`, expected one of `{}`",
            names.join("`, `")
        ),
        at,
    )
}

#[cfg(test)]
mod tests {
    use super::super::test_steps::registry;
    use super::*;

    /// Pipeline with an `echo` source, a `branch` (ports yes/no) source, a `repeat` sink and the given links.
    fn pipeline(links: &str) -> String {
        format!(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - {{ id: e, type: echo }}\n  - {{ id: b, type: branch }}\n  - {{ id: r, type: repeat, times: 1 }}\nlinks: [{links}]\n"
        )
    }

    /// `(summary, path)` of every error the full check finds. Warnings (e.g.
    /// unlinked nodes in these small fixtures) are left out.
    fn check(src: &str) -> Vec<(String, String)> {
        let def = Definition::parse(src).expect("fixture parses");
        let mut r = registry();
        super::super::test_steps::register_extra(&mut r);
        r.diagnose(&def)
            .into_iter()
            .filter(Diagnostic::is_error)
            .map(|d| {
                (
                    d.summary,
                    d.location.path.map(|p| p.to_string()).unwrap_or_default(),
                )
            })
            .collect()
    }

    /// Correct ports, error links and plain links pass.
    #[test]
    fn accepts_valid_links() {
        let src = pipeline(
            "{from: e, to: r}, {from: b, to: r, port: yes}, {from: b, to: r, port: no}, {from: e, to: r, kind: error}",
        );
        assert_eq!(check(&src), []);
        let def = Definition::parse(&src).expect("parses");
        assert!(registry().check_definition(&def).expect("valid").is_empty());
    }

    /// Structural rules run first, and step checks are skipped when they fail.
    #[test]
    fn runs_structural_rules_first() {
        let src =
            pipeline("{from: e, to: r}, {from: r, to: e}").replace("type: echo", "type: nope");
        let ps = check(&src);
        assert_eq!(ps.len(), 1, "{ps:?}");
        let def = Definition::parse(&src).expect("parses");
        assert!(registry().check_definition(&def).is_err());
    }

    /// Unknown node types and bad configs are all reported, with full paths.
    #[test]
    fn checks_node_types_and_configs() {
        let src = pipeline("")
            .replace("type: echo", "type: nope")
            .replace("times: 1", "times: -1");
        let ps = check(&src);
        assert_eq!(
            ps[0],
            (
                "Node \"e\" has an unknown type \"nope\".".into(),
                "nodes[0].type".into()
            )
        );
        assert!(
            ps[1].0.starts_with("Node \"r\": \"times\" must be"),
            "{ps:?}"
        );
        assert_eq!(ps[1].1, "nodes[2].times");
    }

    /// Port rules: named-port nodes need a port, others can't take one, names must match.
    #[test]
    fn checks_ports() {
        let ps = check(&pipeline(
            "{from: b, to: r}, {from: b, to: r, port: maybe}, {from: b, to: r, port: yess}, {from: e, to: r, port: yes}, {from: b, to: r, port: yes, kind: error}",
        ));
        let want: [(&str, &str); 5] = [
            (
                "Node \"b\" has several outputs. Pick one with \"port\": \"yes\", \"no\".",
                "links[0]",
            ),
            (
                "Node \"b\" has no output \"maybe\". Use one of: \"yes\", \"no\".",
                "links[1].port",
            ),
            (
                "Node \"b\" has no output \"yess\". Did you mean \"yes\"?",
                "links[2].port",
            ),
            (
                "Node \"e\" has a single output. Remove \"port\".",
                "links[3].port",
            ),
            (
                "An error link can't use a port. Remove \"port\".",
                "links[4].port",
            ),
        ];
        let got: Vec<(&str, &str)> = ps.iter().map(|(a, b)| (a.as_str(), b.as_str())).collect();
        assert_eq!(got, want);
    }

    /// Ports can come from the node's config; a bad config skips the port check
    /// (the config problem is reported on its own).
    #[test]
    fn checks_ports_from_config() {
        let src = |links: &str| {
            pipeline(links).replace(
                "{ id: b, type: branch }",
                "{ id: b, type: route, ports: [big, small] }",
            )
        };
        assert_eq!(check(&src("{from: b, to: r, port: small}")), []);
        let ps = check(&src("{from: b, to: r, port: smal}"));
        assert_eq!(
            ps,
            [(
                "Node \"b\" has no output \"smal\". Did you mean \"small\"?".into(),
                "links[0].port".into()
            )]
        );
        let ps =
            check(&src("{from: b, to: r, port: x}").replace("ports: [big, small]", "ports: 3"));
        assert_eq!(ps.len(), 1, "{ps:?}");
        assert_eq!(ps[0].1, "nodes[1].ports");
    }

    /// `input` must name one of the target's named inputs.
    #[test]
    fn checks_inputs() {
        let src = |links: &str| {
            pipeline(links).replace(
                "{ id: r, type: repeat, times: 1 }",
                "{ id: r, type: lookup }",
            )
        };
        assert_eq!(
            check(&src(
                "{from: e, to: r}, {from: b, to: r, port: yes, input: lookup}"
            )),
            []
        );
        let ps = check(&src(
            "{from: e, to: r, input: lokup}, {from: e, to: b, input: lookup}",
        ));
        let got: Vec<(&str, &str)> = ps.iter().map(|(a, b)| (a.as_str(), b.as_str())).collect();
        assert_eq!(
            got,
            [
                (
                    "Node \"r\" has no input \"lokup\". Did you mean \"lookup\"?",
                    "links[0].input"
                ),
                (
                    "Node \"b\" has a single input. Remove \"input\".",
                    "links[1].input"
                ),
            ]
        );
    }

    /// Single-copy node types refuse `copies` above 1.
    #[test]
    fn checks_copies() {
        let src = |copies: u32| {
            format!(
                "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - {{ id: e, type: echo }}\n  - {{ id: a, type: append_streams, copies: {copies} }}\n  - {{ id: r, type: repeat, times: 1, copies: 4 }}\nlinks: [{{from: e, to: a, input: head}}, {{from: a, to: r}}]\n"
            )
        };
        let check = |s: &str| {
            let mut r = registry();
            r.register_node::<crate::nodes::append_streams::AppendStreams>();
            r.diagnose(&Definition::parse(s).expect("parses"))
                .into_iter()
                .filter(Diagnostic::is_error)
                .map(|d| {
                    (
                        d.summary,
                        d.location.path.map(|p| p.to_string()).unwrap_or_default(),
                    )
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(check(&src(1)), []);
        assert_eq!(
            check(&src(2)),
            [(
                "Node \"a\" runs as a single copy. Remove \"copies\".".into(),
                "nodes[1].copies".into()
            )]
        );
    }

    /// Workflow tasks are checked against the task namespace.
    #[test]
    fn checks_workflow_tasks() {
        let wf = "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks: [{ id: t, type: wait, seconds: 1 }]\n";
        assert_eq!(check(wf), []);
        let ps = check(&wf.replace("seconds", "secs"));
        assert!(
            ps[0].0.starts_with("Task \"t\": Unknown key \"secs\""),
            "{ps:?}"
        );
        assert_eq!(ps[0].1, "tasks[0].secs");
        let ps = check(&wf.replace("type: wait", "type: echo"));
        assert_eq!(
            ps[0],
            (
                "Task \"t\" has an unknown type \"echo\".".into(),
                "tasks[0].type".into()
            )
        );
    }
}
