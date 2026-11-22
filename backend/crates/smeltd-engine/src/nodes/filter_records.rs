//! `filter_records`: sends each record to port `true` when the condition
//! holds and to port `false` otherwise. A comparison with an empty field is
//! not true, so such records go to `false` (test them with `is_null`).
//!
//! ```yaml
//! - id: adults
//!   type: filter_records
//!   condition:
//!     all:
//!       - { field: age, op: ge, value: 18 }
//!       - { field: country, op: in, value: [ID, SG] }
//! ```

use arrow_arith::boolean::not;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::route::{Bound, is_end, send_rows};
use crate::condition::Condition;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Port of records where the condition holds.
pub const TRUE: &str = "true";
/// Port of the other records.
pub const FALSE: &str = "false";

/// Node type marker.
pub struct FilterRecords;

/// Config of [`FilterRecords`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FilterRecordsConfig {
    /// Test each record must pass to go to port `true`.
    pub condition: Condition,
}

impl NodeSpec for FilterRecords {
    const TYPE: &'static str = "filter_records";
    const CATEGORY: Category = Category::Flow;
    const ICON: &'static str = "funnel";
    const OUTPUTS: &'static [&'static str] = &[TRUE, FALSE];
    type Config = FilterRecordsConfig;
    const DESCRIPTION: &'static str = "Sends each record to port `true` when the condition holds and to port `false` otherwise. A comparison with an empty field is not true, so such records go to `false` (test them with `is_null`).";
    const EXAMPLE: &'static str = r#"- id: adults
  type: filter_records
  condition:
    all:
      - { field: age, op: ge, value: 18 }
      - { field: country, op: in, value: [ID, SG] }
"#;

    /// Compiles the condition, so shape and regex problems show while validating.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let at = KeyPath::root().key("condition");
        let rule = config.condition.compile().map_err(|d| d.under(&at))?;
        Ok(Box::new(Filter(Bound::new(rule, at))))
    }
}

/// Runnable [`FilterRecords`].
struct Filter(Bound);

impl Node for Filter {
    /// Splits each batch by the condition mask; stops early once no linked
    /// port has anyone listening (an end node reads everything).
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        let Filter(mut bound) = *self;
        Box::pin(async move {
            let end = is_end(&io.output, [TRUE, FALSE].into_iter());
            while let Some(batch) = io.input.recv().await {
                let yes = bound.mask(&batch)?;
                let open_yes = send_rows(&mut io.output, TRUE, &batch, &yes).await?;
                let no = not(&yes).map_err(|e| {
                    Diagnostic::error("Records could not be routed.").with_detail(e.to_string())
                })?;
                let open_no = send_rows(&mut io.output, FALSE, &batch, &no).await?;
                if !open_yes && !open_no && !end {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, RecordBatch, cast::AsArray, types::Int64Type};
    use serde_json::json;
    use smeltd_spec::Movement;

    use super::*;
    use crate::nodes::testing::{config, io};
    use crate::pipeline::Output;

    /// Batch with the given (nullable) `n` values.
    fn batch(v: &[Option<i64>]) -> RecordBatch {
        let col: ArrayRef = Arc::new(Int64Array::from(v.to_vec()));
        RecordBatch::try_from_iter([("n", col)]).expect("batch")
    }

    /// `n` values of all batches.
    fn values(batches: &[RecordBatch]) -> Vec<Option<i64>> {
        batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_primitive::<Int64Type>()
                    .iter()
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// Runs the filter on `input` and returns what each port got.
    async fn split(
        c: serde_json::Value,
        input: Vec<RecordBatch>,
    ) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>), Diagnostic> {
        let node = FilterRecords::build(config(json!({ "condition": c }))).expect("build");
        let (tx, rx) = async_channel::bounded(input.len().max(1));
        for b in input {
            tx.try_send(b).expect("fits");
        }
        drop(tx);
        let (mut nio, _) = io(Some(rx));
        let mut out = Output::new(Movement::Copy, Arc::default());
        let (ty, ry) = async_channel::bounded(64);
        let (tn, rn) = async_channel::bounded(64);
        out.connect(Some(TRUE), ty);
        out.connect(Some(FALSE), tn);
        nio.output = out;
        node.run(nio).await?;
        let drain = |r: async_channel::Receiver<RecordBatch>| {
            std::iter::from_fn(move || r.try_recv().ok()).collect()
        };
        Ok((drain(ry), drain(rn)))
    }

    /// Every record lands on exactly one port, nulls on `false`.
    #[tokio::test]
    async fn splits_records() {
        let (yes, no) = split(
            json!({ "field": "n", "op": "gt", "value": 1 }),
            vec![
                batch(&[Some(1), Some(2), None]),
                batch(&[Some(5)]),
                batch(&[]),
            ],
        )
        .await
        .expect("runs");
        assert_eq!(values(&yes), [Some(2), Some(5)]);
        assert_eq!(values(&no), [Some(1), None]);
        assert_eq!(no.len(), 1, "an all-true batch sends nothing to false");
    }

    /// A field missing at run time fails with the config path.
    #[tokio::test]
    async fn missing_field_fails() {
        let d = split(
            json!({ "field": "x", "op": "is_null" }),
            vec![batch(&[Some(1)])],
        )
        .await
        .expect_err("no field x");
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("condition.field")
        );
    }

    /// Stops reading once nobody listens on either port.
    #[tokio::test]
    async fn stops_when_nobody_listens() {
        let node = FilterRecords::build(config(json!({
            "condition": { "field": "n", "op": "is_not_null" }
        })))
        .expect("build");
        let (tx, rx) = async_channel::bounded(4);
        tx.try_send(batch(&[Some(1)])).expect("fits");
        tx.try_send(batch(&[Some(2)])).expect("fits");
        let (mut nio, _) = io(Some(rx.clone()));
        let mut out = Output::new(Movement::Copy, Arc::default());
        let (ty, ry) = async_channel::bounded(4);
        out.connect(Some(TRUE), ty);
        drop(ry);
        nio.output = out;
        node.run(nio).await.expect("ends quietly");
        assert_eq!(rx.len(), 1, "second batch left unread");
    }

    /// Without links it is an end node: it reads everything.
    #[tokio::test]
    async fn end_node_reads_all() {
        let node = FilterRecords::build(config(json!({
            "condition": { "field": "n", "op": "is_null" }
        })))
        .expect("build");
        let (tx, rx) = async_channel::bounded(4);
        tx.try_send(batch(&[Some(1)])).expect("fits");
        tx.try_send(batch(&[None])).expect("fits");
        drop(tx);
        let (mut nio, _) = io(Some(rx.clone()));
        nio.output = Output::new(Movement::Copy, Arc::default());
        node.run(nio).await.expect("runs");
        assert!(rx.is_empty());
    }

    /// Compile problems point into `condition`.
    #[test]
    fn bad_condition_fails_build() {
        let d = FilterRecords::build(config(json!({ "condition": { "any": [] } })))
            .err()
            .expect("empty any");
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("condition.any")
        );
    }
}
