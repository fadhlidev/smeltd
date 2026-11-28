//! `blocking`: holds every record until its input has ended, then sends
//! them on in arrival order, or only the last one with `last_only`.
//!
//! ```yaml
//! - id: hold
//!   type: blocking
//!   last_only: false     # optional; true sends only the last record
//!   memory_mb: 256       # optional, before spilling to temporary files
//! ```
//!
//! Nodes after it start only once everything before it is done, e.g. to
//! read a file only after it was fully written. Held records past
//! `memory_mb` go to temporary files, so any input size fits.

use arrow_array::RecordBatch;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use crate::nodes::spool::{self, Spool};
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct Blocking;

/// Config of [`Blocking`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BlockingConfig {
    /// Send only the last record instead of all of them.
    #[serde(default)]
    pub last_only: bool,
    /// Memory in MiB the node may hold before spilling to temporary files.
    #[serde(default = "spool::default_memory_mb")]
    pub memory_mb: u32,
    /// Folder for spill files, relative to the definition. Defaults to the
    /// system temporary folder.
    #[serde(default)]
    pub temp_folder: Option<String>,
}

impl NodeSpec for Blocking {
    const TYPE: &'static str = "blocking";
    const CATEGORY: Category = Category::Flow;
    const ICON: &'static str = "brick-wall";
    type Config = BlockingConfig;
    const DESCRIPTION: &'static str = "Holds every record until its input has ended, then sends them on in order, or only the last one with `last_only`. Nodes after it start once everything before it is done. Records past `memory_mb` wait in temporary files.";
    const EXAMPLE: &'static str = r#"- id: hold
  type: blocking
  last_only: false   # true: send only the last record
"#;
    // Copies would each hold their share: "last" would not be the last.
    const SINGLE_COPY: bool = true;

    /// Checks the memory limit.
    fn build(c: BlockingConfig) -> Result<Box<dyn Node>, Diagnostic> {
        spool::check_memory(c.memory_mb)?;
        Ok(Box::new(Holder(c)))
    }
}

/// Runnable [`Blocking`].
struct Holder(BlockingConfig);

impl Node for Holder {
    /// Holds the input (or just its last record) and sends it once the
    /// input ends.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            if self.0.last_only {
                let mut last: Option<RecordBatch> = None;
                while let Some(b) = io.input.recv().await {
                    if let Some(n) = b.num_rows().checked_sub(1) {
                        // A one-record slice shares the batch's buffers.
                        last = Some(b.slice(n, 1));
                    }
                }
                if let Some(b) = last {
                    io.output.send(b).await;
                }
                return Ok(());
            }
            let mut held = Spool::open(&io, self.0.memory_mb, self.0.temp_folder.as_deref())?;
            while let Some(b) = io.input.recv().await {
                held.push(b).await?;
            }
            held.drain(&mut io.output).await?;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};
    use crate::pipeline::run_detached;

    /// `n` records with `id` from `first`.
    fn ids(first: i64, n: i64) -> RecordBatch {
        let c: ArrayRef = Arc::new(Int64Array::from_iter_values(first..first + n));
        RecordBatch::try_from_iter([("id", c)]).expect("batch")
    }

    /// Builds the node from `v`.
    fn node(v: serde_json::Value) -> Box<dyn Node> {
        Blocking::build(config(v)).expect("build")
    }

    /// Every record comes out in order, also when spilled to disk.
    #[tokio::test]
    async fn passes_all() {
        let input = vec![ids(0, 3), ids(3, 0), ids(3, 2)];
        let out = collect(node(json!({})), input.clone()).await.expect("run");
        assert_eq!(out, [ids(0, 3), ids(3, 2)]);
        // 40 batches of 80 kB: past 1 MiB the rest spills.
        let big: Vec<_> = (0..40).map(|i| ids(i * 10_000, 10_000)).collect();
        let out = collect(node(json!({ "memory_mb": 1 })), big.clone())
            .await
            .expect("run");
        assert_eq!(out, big);
    }

    /// `last_only` sends the last record, skipping empty batches after it.
    #[tokio::test]
    async fn last_only() {
        let n = node(json!({ "last_only": true }));
        let out = collect(n, vec![ids(0, 3), ids(3, 2), ids(5, 0)]).await;
        assert_eq!(out.expect("run"), [ids(4, 1)]);
        let n = node(json!({ "last_only": true }));
        let d = run_detached(n, Some(vec![ids(0, 0)]), &[])
            .await
            .expect("run");
        assert!(d.batches.is_empty());
    }

    /// No input, nothing out.
    #[tokio::test]
    async fn empty() {
        let d = run_detached(node(json!({})), Some(Vec::new()), &[]).await;
        assert!(d.expect("run").batches.is_empty());
    }

    /// Config: defaults, zero memory and unknown keys.
    #[test]
    fn config_checks() {
        let c: BlockingConfig = config(json!({}));
        assert!(!c.last_only);
        assert_eq!(c.memory_mb, 256);
        let zero = Blocking::build(config(json!({ "memory_mb": 0 }))).err();
        assert_eq!(
            zero.expect("refused").summary,
            "The memory limit must be at least 1 MiB."
        );
        assert!(serde_json::from_value::<BlockingConfig>(json!({ "x": 1 })).is_err());
    }

    /// A missing temp folder fails the run.
    #[tokio::test]
    async fn bad_temp_folder() {
        let n = node(json!({ "temp_folder": "/no/such/smeltd/folder" }));
        let e = run_detached(n, Some(vec![ids(0, 1)]), &[])
            .await
            .expect_err("fails");
        assert!(e.summary.contains("Create it"), "{e:?}");
    }
}
