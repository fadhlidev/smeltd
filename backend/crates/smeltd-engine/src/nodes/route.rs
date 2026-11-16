//! Routing helpers shared by nodes that send each record to one port
//! (`filter_records`, `switch`): rebinding a condition when the fields
//! change, and sending the rows picked by a mask.

use arrow_array::{BooleanArray, RecordBatch};
use arrow_select::filter::filter_record_batch;
use smeltd_core::{Diagnostic, KeyPath};

use crate::condition::{Matcher, Rule};
use crate::pipeline::Output;

/// Places a problem found while binding in the node config.
type Place = Box<dyn Fn(Diagnostic) -> Diagnostic + Send>;

/// A compiled rule plus its matcher for the current fields.
pub(crate) struct Bound {
    /// Rule as compiled from the config.
    rule: Rule,
    /// Moves binding problems to where the rule sits in the node config.
    place: Place,
    /// Matcher for the last fields seen. Rebuilt only when they change.
    matcher: Option<Matcher>,
}

impl Bound {
    /// Rule found at `at` in the node config, not yet bound to any fields.
    pub(crate) fn new(rule: Rule, at: KeyPath) -> Self {
        Self::placed(rule, Box::new(move |d| d.under(&at)))
    }

    /// Rule generated from other config keys; `place` maps its problems back
    /// to the keys the user wrote.
    pub(crate) fn placed(rule: Rule, place: Place) -> Self {
        Self {
            rule,
            place,
            matcher: None,
        }
    }

    /// Rows of `batch` where the rule holds. Binds on the first batch and
    /// again only when the fields change, so normally this is the kernels only.
    ///
    /// # Errors
    /// A field the rule names is missing or has an unfitting type.
    pub(crate) fn mask(&mut self, batch: &RecordBatch) -> Result<BooleanArray, Diagnostic> {
        let schema = batch.schema_ref();
        if !self.matcher.as_ref().is_some_and(|m| m.fits(schema)) {
            let m = self.rule.bind(schema).map_err(&self.place)?;
            self.matcher = Some(m);
        }
        self.matcher.as_ref().expect("bound just above").mask(batch)
    }
}

/// Sends the rows of `batch` picked by `mask` (no nulls) to `port`. Skips the
/// copy when nothing is linked there, no row is picked, or all are. Returns
/// `true` while someone on the port may still want records: `false` when the
/// port has no links or its links stopped listening.
///
/// # Errors
/// A mask of another length than the batch (a bug), or an Arrow failure.
pub(crate) async fn send_rows(
    out: &mut Output,
    port: &str,
    batch: &RecordBatch,
    mask: &BooleanArray,
) -> Result<bool, Diagnostic> {
    if !out.is_linked(port) {
        return Ok(false);
    }
    if mask.len() != batch.num_rows() {
        return Err(
            Diagnostic::error("Records could not be routed.").with_detail(format!(
                "mask of {} rows for a batch of {}",
                mask.len(),
                batch.num_rows()
            )),
        );
    }
    let picked = mask.true_count();
    if picked == 0 {
        return Ok(true);
    }
    let rows = if picked == batch.num_rows() {
        batch.clone()
    } else {
        filter_record_batch(batch, mask).map_err(|e| {
            Diagnostic::error("Records could not be routed.").with_detail(e.to_string())
        })?
    };
    Ok(out.send_to(port, rows).await)
}

/// True when no port in `ports` has a link: the node is an end node and
/// reads all its input, like nodes with a single output do.
pub(crate) fn is_end<'a>(out: &Output, mut ports: impl Iterator<Item = &'a str>) -> bool {
    !ports.any(|p| out.is_linked(p))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array};
    use smeltd_spec::Movement;

    use super::*;
    use crate::condition::Condition;
    use crate::pipeline::Stats;

    /// Batch `n = 0..len`.
    fn nums(len: i64) -> RecordBatch {
        let col: ArrayRef = Arc::new(Int64Array::from_iter_values(0..len));
        RecordBatch::try_from_iter([("n", col)]).expect("batch")
    }

    /// Unlinked ports, empty and full masks send nothing or the batch as is.
    #[tokio::test]
    async fn sends_only_what_is_needed() {
        let mut out = Output::new(Movement::Copy, Arc::new(Stats::default()));
        let (tx, rx) = async_channel::bounded(4);
        out.connect(Some("true"), tx);
        let b = nums(3);
        let none = BooleanArray::from(vec![false; 3]);
        let all = BooleanArray::from(vec![true; 3]);
        let some = BooleanArray::from(vec![true, false, true]);
        assert!(
            !send_rows(&mut out, "false", &b, &all)
                .await
                .expect("unlinked")
        );
        assert!(send_rows(&mut out, "true", &b, &none).await.expect("none"));
        assert!(rx.is_empty());
        assert!(send_rows(&mut out, "true", &b, &all).await.expect("all"));
        assert_eq!(rx.recv().await.expect("all").num_rows(), 3);
        assert!(send_rows(&mut out, "true", &b, &some).await.expect("some"));
        assert_eq!(rx.recv().await.expect("some").num_rows(), 2);
        let short = BooleanArray::from(vec![true, false]);
        let d = send_rows(&mut out, "true", &b, &short)
            .await
            .expect_err("bad mask");
        assert_eq!(d.summary, "Records could not be routed.");
        drop(rx);
        assert!(!send_rows(&mut out, "true", &b, &all).await.expect("closed"));
        assert!(!is_end(&out, ["false", "true"].into_iter()));
        assert!(is_end(&out, ["false"].into_iter()));
    }

    /// Binds once per set of fields; errors point into the node config.
    #[test]
    fn binds_per_fields() {
        let c: Condition =
            serde_json::from_value(serde_json::json!({ "field": "n", "op": "gt", "value": 0 }))
                .expect("shape");
        let mut bound = Bound::new(
            c.compile().expect("compiles"),
            KeyPath::root().key("condition"),
        );
        let mask = bound.mask(&nums(2)).expect("mask");
        assert_eq!(mask, BooleanArray::from(vec![false, true]));
        assert_eq!(bound.mask(&nums(3)).expect("mask").true_count(), 2);
        let col: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let other = RecordBatch::try_from_iter([("m", col)]).expect("batch");
        let d = bound.mask(&other).expect_err("no field n");
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("condition.field")
        );
    }
}
