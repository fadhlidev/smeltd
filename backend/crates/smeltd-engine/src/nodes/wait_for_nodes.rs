//! `wait_for_nodes`: holds its records until other nodes of the pipeline
//! have finished, then passes everything on in arrival order.
//!
//! ```yaml
//! - id: after_load
//!   type: wait_for_nodes
//!   nodes: [load_customers, load_orders]
//! ```
//!
//! Records that arrive before then wait in memory, or past `memory_mb` in
//! temporary files; later ones pass straight through. Waiting for a node
//! that gets records from this one is refused, since neither would end.

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::nodes::spool::{self, Spool};
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct WaitForNodes;

/// Config of [`WaitForNodes`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WaitForNodesConfig {
    /// Ids of the nodes to wait for.
    pub nodes: Vec<String>,
    /// Memory in MiB the node may hold before spilling to temporary files.
    #[serde(default = "spool::default_memory_mb")]
    pub memory_mb: u32,
    /// Folder for spill files, relative to the definition. Defaults to the
    /// system temporary folder.
    #[serde(default)]
    pub temp_folder: Option<String>,
}

impl NodeSpec for WaitForNodes {
    const TYPE: &'static str = "wait_for_nodes";
    const CATEGORY: Category = Category::Flow;
    const ICON: &'static str = "hourglass";
    type Config = WaitForNodesConfig;
    const DESCRIPTION: &'static str = "Holds its records until the listed nodes of this pipeline have finished, then passes everything on in order. Records past `memory_mb` wait in temporary files.";
    const EXAMPLE: &'static str = r#"- id: after_load
  type: wait_for_nodes
  nodes: [load_customers, load_orders]
"#;

    /// Checks the list and the memory limit; the ids are checked against
    /// the pipeline when it runs.
    fn build(c: WaitForNodesConfig) -> Result<Box<dyn Node>, Diagnostic> {
        if c.nodes.is_empty() {
            return Err(Diagnostic::error("Name at least one node to wait for.")
                .at_path(KeyPath::root().key("nodes")));
        }
        if let Some(i) = c.nodes.iter().position(|n| n.trim().is_empty()) {
            return Err(Diagnostic::error("A node id to wait for is empty.")
                .at_path(KeyPath::root().key("nodes").index(i)));
        }
        spool::check_memory(c.memory_mb)?;
        Ok(Box::new(Waiter(c)))
    }
}

/// Runnable [`WaitForNodes`].
struct Waiter(WaitForNodesConfig);

impl Node for Waiter {
    /// Holds input while the listed nodes run, then sends what it held and
    /// passes the rest straight on.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let finished = std::sync::Arc::clone(&io.env.finished);
            let at = finished
                .check(&io.step, &self.0.nodes)
                .map_err(|d| d.at_path(KeyPath::root().key("nodes")))?;
            let mut held = Spool::open(&io, self.0.memory_mb, self.0.temp_folder.as_deref())?;
            let wait = finished.wait(&at);
            tokio::pin!(wait);
            let mut ended = false;
            loop {
                tokio::select! {
                    // Finishing first keeps the hold short once it may end.
                    biased;
                    () = &mut wait => break,
                    b = io.input.recv(), if !ended => match b {
                        Some(b) => held.push(b).await?,
                        None => ended = true,
                    },
                }
            }
            if !held.drain(&mut io.output).await? {
                return Ok(());
            }
            while let Some(b) = io.input.recv().await {
                if !io.output.send(b).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use serde_json::json;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::nodes::testing::{collect, config};
    use crate::registry::{Registry, test_steps};
    use crate::{RunContext, RunReport, RunStatus, StepStatus};

    /// Runs the pipeline YAML (nodes, links) with the test steps.
    async fn run(nodes: &str, links: &str, cancel: &CancellationToken) -> RunReport {
        let mut r = Registry::builtin();
        test_steps::register(&mut r);
        test_steps::register_extra(&mut r);
        let def = smeltd_spec::Definition::parse(&format!(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: {nodes}\nlinks: {links}\n"
        ))
        .expect("parses");
        let ctx = RunContext::new()
            .with_process_env(std::iter::empty::<(String, String)>())
            .with_definition_dir(Path::new("."));
        crate::run_with(&r, &def, &ctx, cancel).await.expect("run")
    }

    /// The node holds its records until a slow writer elsewhere finished:
    /// a file written by one branch is complete when the other reads it.
    #[tokio::test]
    async fn waits_for_other_branch() {
        let dir = std::env::temp_dir().join(format!("smeltd-wfn-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("dir");
        let file = dir.join("out.csv");
        let r = run(
            &format!(
                "[{{ id: g, type: generate_records, limit: 50000, fields: [{{ name: id, type: integer, value: 1 }}] }},
                  {{ id: w, type: text_file_output, file: '{}' }},
                  {{ id: one, type: generate_records, limit: 1, fields: [{{ name: x, type: integer, value: 1 }}] }},
                  {{ id: hold, type: wait_for_nodes, nodes: [w] }},
                  {{ id: k, type: keep }}]",
                file.display()
            ),
            "[{ from: g, to: w }, { from: one, to: hold }, { from: hold, to: k }]",
            &CancellationToken::new(),
        )
        .await;
        assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
        assert_eq!(r.steps[3].records_out, 1);
        assert!(std::fs::metadata(&file).expect("written").len() > 0);
    }

    /// Waiting for a node downstream or an unknown one fails, naming it.
    #[tokio::test]
    async fn refuses_bad_ids() {
        for (wait, words) in [("k", "would never end"), ("x", "no node \"x\"")] {
            let r = run(
                &format!(
                    "[{{ id: g, type: generate_records, limit: 1, fields: [{{ name: id, type: integer, value: 1 }}] }},
                      {{ id: hold, type: wait_for_nodes, nodes: [{wait}] }},
                      {{ id: k, type: keep }}]"
                ),
                "[{ from: g, to: hold }, { from: hold, to: k }]",
                &CancellationToken::new(),
            )
            .await;
            assert_eq!(r.status, RunStatus::Failed, "{r:?}");
            let e = r.steps[1].error.as_ref().expect("error");
            assert!(e.summary.contains(words), "{e:?}");
        }
    }

    /// Cancelling stops a node still waiting.
    #[tokio::test]
    async fn cancel_stops_waiting() {
        let cancel = CancellationToken::new();
        let stop = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            stop.cancel();
        });
        let r = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            run(
                "[{ id: g, type: generate_records, limit: 1000000000000, fields: [{ name: id, type: integer, value: 1 }] },
                  { id: d, type: dummy },
                  { id: one, type: generate_records, limit: 1, fields: [{ name: x, type: integer, value: 1 }] },
                  { id: hold, type: wait_for_nodes, nodes: [d] }]",
                "[{ from: g, to: d }, { from: one, to: hold }]",
                &cancel,
            ),
        )
        .await
        .expect("stops quickly");
        assert_eq!(r.status, RunStatus::Cancelled, "{r:?}");
        assert_eq!(r.steps[3].status, StepStatus::Cancelled);
    }

    /// Run on its own there is nothing to wait for: records pass in order.
    #[tokio::test]
    async fn alone_passes_on() {
        let c: arrow_array::ArrayRef =
            std::sync::Arc::new(arrow_array::Int64Array::from(vec![1, 2]));
        let b = arrow_array::RecordBatch::try_from_iter([("id", c)]).expect("batch");
        let n = WaitForNodes::build(config(json!({ "nodes": ["a"] }))).expect("build");
        let out = collect(n, vec![b.clone(), b.clone()]).await.expect("run");
        assert_eq!(out, [b.clone(), b]);
    }

    /// Config: empty list, blank id, zero memory, unknown keys.
    #[test]
    fn config_checks() {
        let err = |v| WaitForNodes::build(config(v)).err().map(|d| d.summary);
        assert_eq!(
            err(json!({ "nodes": [] })).as_deref(),
            Some("Name at least one node to wait for.")
        );
        assert_eq!(
            err(json!({ "nodes": [" "] })).as_deref(),
            Some("A node id to wait for is empty.")
        );
        assert!(err(json!({ "nodes": ["a"], "memory_mb": 0 })).is_some());
        assert!(err(json!({ "nodes": ["a"] })).is_none());
        assert!(
            serde_json::from_value::<WaitForNodesConfig>(json!({ "nodes": ["a"], "x": 1 }))
                .is_err()
        );
    }
}
