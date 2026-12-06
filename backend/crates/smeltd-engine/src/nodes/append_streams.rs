//! `append_streams`: sends every record of the `head` input, then every record
//! of the `tail` input, so the order is fixed no matter which side is faster.
//!
//! Links pick a side with `input: head` or `input: tail`. Both sides are read
//! at once and `tail` batches are held until `head` ends: waiting on `head`
//! alone would deadlock when one node feeds both sides and the `tail` link
//! fills up. Both sides must carry the same fields (names and types).

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use crate::pipeline::{Input, Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct AppendStreams;

/// Config of [`AppendStreams`]: no keys; the order comes from the link inputs.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AppendStreamsConfig {}

/// Input whose records come first.
const HEAD: &str = "head";
/// Input whose records come second.
const TAIL: &str = "tail";

impl NodeSpec for AppendStreams {
    const TYPE: &'static str = "append_streams";
    const CATEGORY: Category = Category::Flow;
    const ICON: &'static str = "merge";
    type Config = AppendStreamsConfig;
    const DESCRIPTION: &'static str = "Sends every record of the `head` input, then every record of the `tail` input, so the order is fixed no matter which side is faster.";
    const EXAMPLE: &'static str = r#"- id: all
  type: append_streams           # links in pick `input: head` or `input: tail`
"#;
    const INPUTS: &'static [&'static str] = &[HEAD, TAIL];
    // Every copy would get both whole inputs and send them all again.
    const SINGLE_COPY: bool = true;

    /// Nothing to check.
    fn build(_: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Appender))
    }
}

/// Runnable [`AppendStreams`].
struct Appender;

impl Node for Appender {
    /// Forwards `head` as it arrives while holding `tail`, then sends `tail`.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut head = io.info.take(HEAD);
            let mut tail = io.info.take(TAIL);
            let mut schema = Schemas::default();
            let mut held = Vec::new();
            let (mut head_open, mut tail_open) = (true, true);
            while head_open {
                tokio::select! {
                    b = head.recv() => match b {
                        Some(b) => {
                            schema.check(&b, HEAD)?;
                            if !io.output.send(b).await {
                                return Ok(());
                            }
                        }
                        None => head_open = false,
                    },
                    b = tail.recv(), if tail_open => match b {
                        Some(b) => {
                            schema.check(&b, TAIL)?;
                            held.push(b);
                        }
                        None => tail_open = false,
                    },
                }
            }
            for b in held {
                if !io.output.send(b).await {
                    return Ok(());
                }
            }
            drain(&mut tail, &mut schema, &mut io).await?;
            unlinked(&mut io.input).await
        })
    }
}

/// Sends what is left of `tail`.
async fn drain(tail: &mut Input, schema: &mut Schemas, io: &mut NodeIo) -> Result<(), Diagnostic> {
    while let Some(b) = tail.recv().await {
        schema.check(&b, TAIL)?;
        if !io.output.send(b).await {
            break;
        }
    }
    Ok(())
}

/// Fails if a link fed the main input: its records would have no place in
/// the order, and dropping them silently would lose data.
async fn unlinked(main: &mut Input) -> Result<(), Diagnostic> {
    match main.recv().await {
        None => Ok(()),
        Some(_) => Err(Diagnostic::error(
            "Records reached this node on a link without \"input\". Set \"input: head\" or \"input: tail\" on every link into it.",
        )),
    }
}

/// Fields of the first batch seen, which every later batch must match.
#[derive(Default)]
struct Schemas {
    /// First schema and the input it came from.
    first: Option<(SchemaRef, &'static str)>,
}

impl Schemas {
    /// Checks `b` (from `input`) has the same fields as the first batch.
    fn check(&mut self, b: &RecordBatch, input: &'static str) -> Result<(), Diagnostic> {
        let Some((first, from)) = &self.first else {
            self.first = Some((b.schema(), input));
            return Ok(());
        };
        if same_fields(first, b.schema_ref()) {
            return Ok(());
        }
        Err(Diagnostic::error(format!(
            "The \"{input}\" records have different fields than the \"{from}\" records. Both sides must have the same fields."
        ))
        .with_detail(format!("{from}: {}; {input}: {}", describe(first), describe(b.schema_ref()))))
    }
}

/// Same names and types, in order. Field metadata and nullability may differ.
fn same_fields(a: &SchemaRef, b: &SchemaRef) -> bool {
    a.fields().len() == b.fields().len()
        && a.fields()
            .iter()
            .zip(b.fields())
            .all(|(x, y)| x.name() == y.name() && x.data_type() == y.data_type())
}

/// `name type, ...` for messages.
fn describe(s: &SchemaRef) -> String {
    s.fields()
        .iter()
        .map(|f| format!("{} {}", f.name(), f.data_type()))
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, StringArray};
    use async_channel::Sender;
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::config;
    use crate::pipeline::{InfoInputs, Output, Stats};

    /// Batch of numbers `from..to` in field `n`.
    fn nums(from: i64, to: i64) -> RecordBatch {
        let col: ArrayRef = Arc::new(Int64Array::from_iter_values(from..to));
        RecordBatch::try_from_iter([("n", col)]).expect("batch")
    }

    /// Wires the node: senders for head, tail and main, receiver of its output.
    fn wired() -> (
        NodeIo,
        [Sender<RecordBatch>; 3],
        async_channel::Receiver<RecordBatch>,
    ) {
        let stats = Arc::new(Stats::default());
        let (h, hr) = async_channel::bounded(1);
        let (t, tr) = async_channel::bounded(1);
        let (m, mr) = async_channel::bounded(1);
        let (o, or) = async_channel::unbounded();
        let mut output = Output::new(smeltd_spec::Movement::Copy, stats.clone());
        output.connect(None, o);
        let io = NodeIo {
            step: "a".into(),
            input: Input::new(Some(mr), stats.clone()),
            streams: Vec::new(),
            info: InfoInputs::new(
                vec![
                    (HEAD.into(), Input::new(Some(hr), stats.clone())),
                    (TAIL.into(), Input::new(Some(tr), stats.clone())),
                ],
                stats,
            ),
            output,
            result: Arc::default(),
            vars: Arc::default(),
            env: Arc::default(),
        };
        (io, [h, t, m], or)
    }

    /// Runs the node while `feed` sends batches, returning its result and the
    /// `n` values it sent, in order.
    async fn run<F, Fut>(feed: F) -> (Result<(), Diagnostic>, Vec<i64>)
    where
        F: FnOnce([Sender<RecordBatch>; 3]) -> Fut,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let (io, txs, out) = wired();
        let node = AppendStreams::build(config(json!({}))).expect("build");
        let task = tokio::spawn(feed(txs));
        let result = node.run(io).await;
        task.await.expect("feeder");
        let mut got = Vec::new();
        while let Ok(b) = out.try_recv() {
            let n = b
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("n");
            got.extend(n.values().iter());
        }
        (result, got)
    }

    /// Head comes first even when tail arrives first and fills its link.
    #[tokio::test]
    async fn head_then_tail() {
        let (result, got) = run(|[h, t, m]| async move {
            drop(m);
            for i in 0..3 {
                t.send(nums(10 + i, 11 + i)).await.expect("tail");
            }
            drop(t);
            h.send(nums(0, 2)).await.expect("head");
            drop(h);
        })
        .await;
        result.expect("run");
        assert_eq!(got, [0, 1, 10, 11, 12]);
    }

    /// One side empty or unlinked: the other side passes through.
    #[tokio::test]
    async fn one_side_only() {
        let (result, got) = run(|[h, t, m]| async move {
            drop((h, m));
            t.send(nums(5, 7)).await.expect("tail");
        })
        .await;
        result.expect("run");
        assert_eq!(got, [5, 6]);
        let (result, got) = run(|[h, t, m]| async move {
            drop((t, m));
            h.send(nums(1, 2)).await.expect("head");
        })
        .await;
        result.expect("run");
        assert_eq!(got, [1]);
    }

    /// Different fields on the two sides fail with both listed.
    #[tokio::test]
    async fn rejects_different_fields() {
        let (result, _) = run(|[h, t, m]| async move {
            drop(m);
            h.send(nums(0, 1)).await.expect("head");
            drop(h);
            let s: ArrayRef = Arc::new(StringArray::from(vec!["x"]));
            let _ = t
                .send(RecordBatch::try_from_iter([("n", s)]).expect("batch"))
                .await;
        })
        .await;
        // Which side is read first is up to the scheduler; both are named.
        let d = result.expect_err("mismatch");
        assert!(
            d.summary.ends_with("Both sides must have the same fields."),
            "{d:?}"
        );
        let detail = d.detail.unwrap_or_default();
        assert!(
            detail.contains("head: n Int64") && detail.contains("tail: n Utf8"),
            "{detail}"
        );
    }

    /// Records on the main input fail the node instead of vanishing.
    #[tokio::test]
    async fn rejects_main_input_records() {
        let (result, _) = run(|[h, t, m]| async move {
            drop((h, t));
            m.send(nums(0, 1)).await.expect("main");
        })
        .await;
        assert!(result.expect_err("main").summary.contains("input: head"));
    }

    /// Stops once nobody downstream listens, on either side.
    #[tokio::test]
    async fn stops_when_downstream_is_gone() {
        for side in [0, 1] {
            let (io, [h, t, m], out) = wired();
            drop((out, m));
            let txs = [h, t];
            txs[side].send(nums(0, 1)).await.expect("send");
            drop(txs);
            let node = AppendStreams::build(config(json!({}))).expect("build");
            node.run(io).await.expect("run");
        }
    }

    /// Field metadata and nullability don't count as different fields.
    #[test]
    fn compares_names_and_types() {
        let a = nums(0, 1).schema();
        let b = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "n",
            arrow_schema::DataType::Int64,
            false,
        )]));
        assert!(same_fields(&a, &b));
        let c = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "m",
            arrow_schema::DataType::Int64,
            true,
        )]));
        assert!(!same_fields(&a, &c));
        assert!(!same_fields(&a, &Arc::new(arrow_schema::Schema::empty())));
    }
}
