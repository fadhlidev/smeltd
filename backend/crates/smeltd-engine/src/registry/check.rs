//! Whole-definition checks that need the registry: every step type is known,
//! every config parses, and every link uses a port its source node really has.
//!
//! Structural and graph rules run first, in [`Definition::diagnose`]. Every
//! problem is collected, each with its full key path (`nodes[2].times`).

use smeltd_core::{Diagnostic, Diagnostics, KeyPath, Result};
use smeltd_spec::{Definition, LinkKind, Pipeline, source, suggest};

use super::Registry;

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
                        out.push(d.under(&at));
                    }
                }
                out.extend(self.check_ports(p));
            }
            Definition::Workflow(w) => {
                for (i, t) in w.tasks.iter().enumerate() {
                    let at = KeyPath::root().key("tasks").index(i);
                    if let Err(d) = self.check_task_config(&t.id, &t.task_type, &t.config) {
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

    /// Checks each link's `port` against its source node's declared outputs.
    /// Error links carry rejected records and never take a port. Links from
    /// unknown node types are skipped: the type problem is already reported.
    fn check_ports(&self, p: &Pipeline) -> Vec<Diagnostic> {
        let mut out = Vec::new();
        for (i, l) in p.links.iter().enumerate() {
            let Some(entry) = p
                .nodes
                .iter()
                .find(|n| n.id == l.from)
                .and_then(|n| self.nodes.get(n.node_type.as_str()))
            else {
                continue;
            };
            let outputs = entry.outputs;
            let at = KeyPath::root().key("links").index(i);
            let link = format!("link `{}` -> `{}`", l.from, l.to);
            let list = outputs.join("\", \"");
            let problem = match (l.kind, l.port.as_deref()) {
                (LinkKind::Error, Some(_)) => Some((
                    "An error link can't use a port. Remove \"port\".".to_owned(),
                    format!("{link}: error links take no port"),
                    at.clone().key("port"),
                )),
                (LinkKind::Main, None) if !outputs.is_empty() => Some((
                    format!(
                        "Node \"{}\" has several outputs. Pick one with \"port\": \"{list}\".",
                        l.from
                    ),
                    format!(
                        "{link}: missing port, expected one of `{}`",
                        outputs.join("`, `")
                    ),
                    at.clone(),
                )),
                (LinkKind::Main, Some(port)) if !outputs.contains(&port) => {
                    Some(if outputs.is_empty() {
                        (
                            format!("Node \"{}\" has a single output. Remove \"port\".", l.from),
                            format!("{link}: node `{}` has no named ports", l.from),
                            at.clone().key("port"),
                        )
                    } else {
                        (
                            format!(
                                "Node \"{}\" has no output \"{port}\".{}",
                                l.from,
                                port_hint(port, outputs)
                            ),
                            format!(
                                "{link}: unknown port `{port}`, expected one of `{}`",
                                outputs.join("`, `")
                            ),
                            at.clone().key("port"),
                        )
                    })
                }
                _ => None,
            };
            if let Some((summary, detail, path)) = problem {
                out.push(Diagnostic::error(summary).with_detail(detail).at_path(path));
            }
        }
        out
    }
}

/// " Did you mean ..." for a near miss, otherwise the full list of ports.
fn port_hint(port: &str, outputs: &[&str]) -> String {
    let hint = suggest::hint(port, outputs.iter().copied());
    if hint.is_empty() {
        format!(" Use one of: \"{}\".", outputs.join("\", \""))
    } else {
        hint
    }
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
        registry()
            .diagnose(&def)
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
