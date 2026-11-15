//! Whole-definition checks that need the registry: every step type is known,
//! every config parses, and every link uses a port its source node really has.
//!
//! Structural and graph rules run first, in [`Definition::validate`].

use smeltd_core::{Error, Result};
use smeltd_spec::{Definition, LinkKind, Pipeline};

use super::Registry;

impl Registry {
    /// Validates `def` completely: structure and graph first, then step types,
    /// configs and ports. Stops at the first problem.
    ///
    /// # Errors
    /// [`Error::InvalidDefinition`] or [`Error::UnknownNodeType`].
    pub fn check_definition(&self, def: &Definition) -> Result<()> {
        def.validate()?;
        match def {
            Definition::Pipeline(p) => {
                for n in &p.nodes {
                    self.check_node_config(&n.id, &n.node_type, &n.config)?;
                }
                self.check_ports(p)
            }
            Definition::Workflow(w) => w
                .tasks
                .iter()
                .try_for_each(|t| self.check_task_config(&t.id, &t.task_type, &t.config)),
        }
    }

    /// Checks each link's `port` against its source node's declared outputs.
    /// Error links carry rejected records and never take a port.
    /// Assumes node types were already checked.
    fn check_ports(&self, p: &Pipeline) -> Result<()> {
        for l in &p.links {
            let Some(node) = p.nodes.iter().find(|n| n.id == l.from) else {
                continue; // unreachable after `validate`; dangling ids are reported there
            };
            let outputs = self
                .nodes
                .get(node.node_type.as_str())
                .map_or(&[][..], |e| e.outputs);
            let link = format!("link `{}` -> `{}`", l.from, l.to);
            match (l.kind, l.port.as_deref()) {
                (LinkKind::Error, Some(_)) => {
                    return Err(invalid(format!("{link}: error links take no port")));
                }
                (LinkKind::Error, None) => {}
                (LinkKind::Main, None) if !outputs.is_empty() => {
                    return Err(invalid(format!(
                        "{link}: pick a port, one of `{}`",
                        outputs.join("`, `")
                    )));
                }
                (LinkKind::Main, Some(port)) if !outputs.contains(&port) => {
                    return Err(invalid(if outputs.is_empty() {
                        format!("{link}: node `{}` has no named ports", l.from)
                    } else {
                        format!(
                            "{link}: unknown port `{port}`, expected one of `{}`",
                            outputs.join("`, `")
                        )
                    }));
                }
                (LinkKind::Main, _) => {}
            }
        }
        Ok(())
    }
}

/// Shorthand for an [`Error::InvalidDefinition`].
fn invalid(msg: String) -> Error {
    Error::InvalidDefinition(msg)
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

    /// Parses YAML and returns the full check's error message, if any.
    fn check(src: &str) -> Option<String> {
        let def: Definition = serde_norway::from_str(src).expect("fixture parses");
        registry()
            .check_definition(&def)
            .err()
            .map(|e| e.to_string())
    }

    /// Correct ports, error links and plain links pass.
    #[test]
    fn accepts_valid_links() {
        assert_eq!(
            check(&pipeline(
                "{from: e, to: r}, {from: b, to: r, port: yes}, {from: b, to: r, port: no}, {from: e, to: r, kind: error}"
            )),
            None
        );
    }

    /// Structural rules still run first.
    #[test]
    fn runs_structural_rules_first() {
        assert!(
            check(&pipeline("{from: e, to: r}, {from: r, to: e}"))
                .expect("cycle")
                .contains("cycle")
        );
    }

    /// Unknown node types and bad configs are reported.
    #[test]
    fn checks_node_types_and_configs() {
        let unknown = pipeline("").replace("type: echo", "type: nope");
        assert_eq!(check(&unknown).as_deref(), Some("unknown node type `nope`"));
        let bad = pipeline("").replace("times: 1", "times: -1");
        assert!(
            check(&bad)
                .expect("bad")
                .contains("node `r` (repeat): times")
        );
    }

    /// Port rules: named-port nodes need a port, others can't take one, names must match.
    #[test]
    fn checks_ports() {
        let msg = check(&pipeline("{from: b, to: r}")).expect("missing");
        assert!(
            msg.contains("link `b` -> `r`: pick a port, one of `yes`, `no`"),
            "{msg}"
        );
        let msg = check(&pipeline("{from: b, to: r, port: maybe}")).expect("unknown");
        assert!(
            msg.contains("unknown port `maybe`, expected one of `yes`, `no`"),
            "{msg}"
        );
        let msg = check(&pipeline("{from: e, to: r, port: yes}")).expect("unnamed");
        assert!(msg.contains("node `e` has no named ports"), "{msg}");
        let msg = check(&pipeline("{from: b, to: r, port: yes, kind: error}")).expect("error port");
        assert!(msg.contains("error links take no port"), "{msg}");
    }

    /// Workflow tasks are checked against the task namespace.
    #[test]
    fn checks_workflow_tasks() {
        let wf = "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks: [{ id: t, type: wait, seconds: 1 }]\n";
        assert_eq!(check(wf), None);
        assert!(
            check(&wf.replace("seconds", "secs"))
                .expect("bad")
                .contains("task `t` (wait)")
        );
        assert_eq!(
            check(&wf.replace("type: wait", "type: echo")).as_deref(),
            Some("unknown node type `echo`")
        );
    }
}
