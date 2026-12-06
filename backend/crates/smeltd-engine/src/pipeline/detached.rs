//! Runs one node on its own, outside a pipeline: batches go in from memory
//! and whatever it sends comes back. For benchmarks, data previews and tests
//! of a single node; a pipeline run goes through [`super::execute`] instead.

use std::sync::Arc;

use arrow_array::RecordBatch;
use smeltd_core::Diagnostic;
use smeltd_spec::Movement;

use super::io::{InfoInputs, Input, NodeIo, Output, Stats};
use super::node::Node;
use crate::result::{ResultIo, TaskResult};

/// What a detached node did.
#[derive(Debug, Default)]
pub struct Detached {
    /// Batches it sent, on the single output and on every listed port, in
    /// the order it sent them.
    pub batches: Vec<RecordBatch>,
    /// Batches it rejected, error fields added; only filled by
    /// [`run_detached_rejecting`], which links an error output.
    pub rejected: Vec<RecordBatch>,
    /// Records it received.
    pub records_in: u64,
    /// Records it sent (rejected records not included).
    pub records_out: u64,
    /// Records it rejected down the error link.
    pub records_error: u64,
}

impl Detached {
    /// Records across [`Detached::batches`].
    pub fn rows(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }
}

/// Runs `node` to the end. `input` is what arrives on its main input, or
/// `None` to run it as a source. Its single output and every port in `ports`
/// are linked and collected; other ports are left unlinked, as in a pipeline
/// that doesn't use them. Variables are those of a fresh run.
///
/// # Errors
/// The node's own failure, e.g. a rejected record (no error link here).
pub async fn run_detached(
    node: Box<dyn Node>,
    input: Option<Vec<RecordBatch>>,
    ports: &[&str],
) -> Result<Detached, Diagnostic> {
    run_detached_info(node, input, Vec::new(), ports).await
}

/// [`run_detached`] with batches on named info inputs as well (`info`, by
/// input name), for nodes such as joins that read several inputs.
///
/// # Errors
/// The node's own failure.
pub async fn run_detached_info(
    node: Box<dyn Node>,
    input: Option<Vec<RecordBatch>>,
    info: Vec<(&str, Vec<RecordBatch>)>,
    ports: &[&str],
) -> Result<Detached, Diagnostic> {
    detached(node, input, Vec::new(), info, Arc::default(), ports, false).await
}

/// [`run_detached`] for nodes with [`NodeSpec::SEPARATE_INPUTS`](crate::registry::NodeSpec::SEPARATE_INPUTS),
/// feeding each `(label, batches)` pair as its own stream in [`NodeIo::streams`].
///
/// # Errors
/// The node's own failure.
pub async fn run_detached_streams(
    node: Box<dyn Node>,
    streams: Vec<(&str, Vec<RecordBatch>)>,
    ports: &[&str],
) -> Result<Detached, Diagnostic> {
    detached(
        node,
        None,
        streams,
        Vec::new(),
        Arc::default(),
        ports,
        false,
    )
    .await
}

/// [`run_detached_info`] with an error link: rejected records come back in
/// [`Detached::rejected`] instead of failing the node, as in a pipeline
/// whose node has an error link.
///
/// # Errors
/// The node's own failure.
pub async fn run_detached_rejecting(
    node: Box<dyn Node>,
    input: Option<Vec<RecordBatch>>,
    info: Vec<(&str, Vec<RecordBatch>)>,
    ports: &[&str],
) -> Result<Detached, Diagnostic> {
    detached(node, input, Vec::new(), info, Arc::default(), ports, true).await
}

/// [`run_detached`] of a source as the next task of a workflow: `previous`
/// are the records the task before handed on, read by `from_result`.
///
/// # Errors
/// The node's own failure.
pub async fn run_detached_after(
    node: Box<dyn Node>,
    previous: Vec<RecordBatch>,
    ports: &[&str],
) -> Result<Detached, Diagnostic> {
    let previous = TaskResult {
        records: previous,
        ..TaskResult::default()
    };
    Ok(run_detached_in_task(node, None, previous, ports).await?.0)
}

/// [`run_detached`] as part of a workflow task: `previous` is what the task
/// before handed on (records and files). Also returns what the node added
/// to this task's result, with only `records` and `files` filled.
///
/// # Errors
/// The node's own failure.
pub async fn run_detached_in_task(
    node: Box<dyn Node>,
    input: Option<Vec<RecordBatch>>,
    previous: TaskResult,
    ports: &[&str],
) -> Result<(Detached, TaskResult), Diagnostic> {
    let result = Arc::new(ResultIo::new(Arc::new(previous)));
    let done = detached(
        node,
        input,
        Vec::new(),
        Vec::new(),
        Arc::clone(&result),
        ports,
        false,
    )
    .await?;
    let (records, files) = result.take();
    let added = TaskResult {
        records,
        files,
        ..TaskResult::default()
    };
    Ok((done, added))
}

/// Wires `node` to in-memory inputs and collecting outputs, with `result`
/// as the workflow result side, and runs it to the end. With `errors`, an
/// error link collects what the node rejects.
async fn detached(
    node: Box<dyn Node>,
    input: Option<Vec<RecordBatch>>,
    streams: Vec<(&str, Vec<RecordBatch>)>,
    info: Vec<(&str, Vec<RecordBatch>)>,
    result: Arc<ResultIo>,
    ports: &[&str],
    errors: bool,
) -> Result<Detached, Diagnostic> {
    let stats = Arc::new(Stats::default());
    let rx = input.map(filled);
    let streams = streams
        .into_iter()
        .map(|(name, batches)| {
            (
                name.into(),
                Input::new(Some(filled(batches)), stats.clone()),
            )
        })
        .collect();
    let info = info
        .into_iter()
        .map(|(name, batches)| {
            (
                name.into(),
                Input::new(Some(filled(batches)), stats.clone()),
            )
        })
        .collect();
    let (tx, out) = async_channel::unbounded();
    let mut output = Output::new(Movement::Copy, stats.clone());
    output.connect_all(None, vec![tx.clone()]);
    for port in ports {
        output.connect_all(Some(port), vec![tx.clone()]);
    }
    drop(tx);
    let (err_tx, err_out) = async_channel::unbounded();
    if errors {
        output.connect_error(vec![err_tx]);
    } else {
        drop(err_tx);
    }
    let io = NodeIo {
        step: "detached".into(),
        input: Input::new(rx, stats.clone()),
        streams,
        info: InfoInputs::new(info, stats.clone()),
        output,
        result,
        vars: Arc::default(),
        env: Arc::default(),
    };
    node.run(io).await?;
    let mut batches = Vec::with_capacity(out.len());
    while let Ok(b) = out.try_recv() {
        batches.push(b);
    }
    let mut rejected = Vec::new();
    while let Ok(b) = err_out.try_recv() {
        rejected.push(b);
    }
    Ok(Detached {
        batches,
        rejected,
        records_in: stats.records_in(),
        records_out: stats.records_out(),
        records_error: stats.records_error(),
    })
}

/// A closed channel holding `batches`: unbounded and filled up front, so
/// the node never waits on its input.
fn filled(batches: Vec<RecordBatch>) -> async_channel::Receiver<RecordBatch> {
    let (tx, rx) = async_channel::unbounded();
    for b in batches {
        tx.try_send(b).expect("unbounded and open");
    }
    rx
}

#[cfg(test)]
mod tests {
    use arrow_array::Int64Array;
    use serde_json::json;

    use super::*;
    use crate::Registry;
    use crate::registry::ConfigMap;

    /// Batch of one integer field `n` holding `values`.
    fn batch(values: &[i64]) -> RecordBatch {
        let n = Arc::new(Int64Array::from(values.to_vec())) as _;
        RecordBatch::try_from_iter([("n", n)]).expect("batch")
    }

    /// Builds a built-in node from a JSON object config.
    fn node(ty: &str, config: serde_json::Value) -> Box<dyn Node> {
        let config: ConfigMap = serde_json::from_value(config).expect("object");
        Registry::builtin()
            .build_node("n", ty, &config)
            .expect("build")
    }

    /// A pass-through node gives back what went in, counted.
    #[tokio::test]
    async fn passes_batches_through() {
        let d = run_detached(
            node("dummy", json!({})),
            Some(vec![batch(&[1, 2]), batch(&[3])]),
            &[],
        )
        .await
        .expect("runs");
        assert_eq!((d.rows(), d.records_in, d.records_out), (3, 3, 3));
    }

    /// Listed ports are collected; unlisted ones drop their records.
    #[tokio::test]
    async fn collects_listed_ports_only() {
        let filter = || {
            node(
                "filter_records",
                json!({ "condition": { "field": "n", "op": "gt", "value": 1 } }),
            )
        };
        let input = || Some(vec![batch(&[1, 2, 3])]);
        let both = run_detached(filter(), input(), &["true", "false"])
            .await
            .expect("runs");
        assert_eq!((both.rows(), both.records_out), (3, 3));
        let yes = run_detached(filter(), input(), &["true"])
            .await
            .expect("runs");
        assert_eq!(yes.rows(), 2);
        let none = run_detached(filter(), input(), &[]).await.expect("runs");
        assert_eq!(none.rows(), 0);
    }

    /// Without input the node runs as a source.
    #[tokio::test]
    async fn runs_sources() {
        let d = run_detached(node("generate_records", json!({ "limit": 5 })), None, &[])
            .await
            .expect("runs");
        assert_eq!((d.rows(), d.records_in, d.records_out), (5, 0, 5));
    }

    /// A node failure comes back as the error.
    #[tokio::test]
    async fn returns_node_failures() {
        let d = run_detached(
            node("abort_pipeline", json!({ "message": "stop" })),
            Some(vec![batch(&[1])]),
            &[],
        )
        .await
        .expect_err("aborts");
        assert!(d.summary.contains("stop"), "{}", d.summary);
    }

    /// With an error link, rejected records come back counted instead of
    /// failing the node; without one the same input fails it.
    #[tokio::test]
    async fn collects_rejected_records() {
        let typed = || {
            node(
                "select_values",
                json!({ "fields": [{ "name": "s", "type": "integer" }] }),
            )
        };
        let s: arrow_array::ArrayRef =
            Arc::new(arrow_array::StringArray::from(vec!["1", "x", "3"]));
        let input = || {
            Some(vec![
                RecordBatch::try_from_iter([("s", s.clone())]).expect("batch"),
            ])
        };
        let d = run_detached_rejecting(typed(), input(), Vec::new(), &[])
            .await
            .expect("runs");
        assert_eq!((d.rows(), d.records_out, d.records_error), (2, 2, 1));
        let bad: usize = d.rejected.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(bad, 1);
        let plain = run_detached_info(typed(), input(), Vec::new(), &[]).await;
        assert!(
            plain.is_err(),
            "no error link: the rejection fails the node"
        );
    }

    /// The previous task's records reach a node that reads them.
    #[tokio::test]
    async fn hands_on_previous_records() {
        let d = run_detached_after(
            node("from_result", json!({})),
            vec![batch(&[1, 2]), batch(&[3])],
            &[],
        )
        .await
        .expect("runs");
        assert_eq!((d.rows(), d.records_in, d.records_out), (3, 0, 3));
    }

    /// No previous records: a result reader sends nothing.
    #[tokio::test]
    async fn empty_previous_result() {
        let d = run_detached_after(node("from_result", json!({})), Vec::new(), &[])
            .await
            .expect("runs");
        assert_eq!(d.rows(), 0);
    }

    /// In a task the node sees the previous files and what it adds comes
    /// back; records it keeps are returned too.
    #[tokio::test]
    async fn returns_what_the_task_added() {
        let previous = TaskResult {
            files: vec!["/a".into(), "/b".into()],
            ..TaskResult::default()
        };
        let (d, added) = run_detached_in_task(
            node("get_files_from_result", json!({})),
            None,
            previous,
            &[],
        )
        .await
        .expect("runs");
        assert_eq!(d.rows(), 2);
        assert!(added.files.is_empty() && added.records.is_empty());
        let (d, added) = run_detached_in_task(
            node("to_result", json!({})),
            Some(vec![batch(&[1, 2])]),
            TaskResult::default(),
            &[],
        )
        .await
        .expect("runs");
        assert_eq!((d.rows(), added.records.len()), (2, 1));
    }
}
