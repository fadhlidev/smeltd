//! `switch`: sends each record to the port of the first case whose values
//! include the record's `field`, and to port `default` when none does (an
//! empty field never matches). Values are read in the field's type, like
//! condition values.
//!
//! ```yaml
//! - id: by_country
//!   type: switch
//!   field: country
//!   cases:
//!     - { port: asia, values: [ID, SG, JP] }
//!     - { port: europe, values: [NL, DE] }
//! links:
//!   - { from: by_country, port: asia, to: asia_sink }
//!   - { from: by_country, port: default, to: other_sink }
//! ```

use arrow_arith::boolean::{and, and_not};
use arrow_array::BooleanArray;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, PathSegment};

use super::route::{Bound, is_end, send_rows};
use crate::condition::{Condition, Op};
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types::Format;

/// Port of records no case matched.
pub const DEFAULT: &str = "default";

/// Node type marker.
pub struct Switch;

/// Config of [`Switch`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SwitchConfig {
    /// Field whose value picks the case.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub field: String,
    /// Cases, checked in order; the first match wins.
    pub cases: Vec<Case>,
    /// How text values are read, e.g. `mask: "%d/%m/%Y"` for dates.
    #[serde(default)]
    pub format: Format,
}

/// One case of [`SwitchConfig`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Case {
    /// Output port the matching records go to.
    pub port: String,
    /// Values that select this case.
    pub values: Vec<serde_json::Value>,
}

impl NodeSpec for Switch {
    const TYPE: &'static str = "switch";
    const CATEGORY: Category = Category::Flow;
    const ICON: &'static str = "split";
    type Config = SwitchConfig;
    const DESCRIPTION: &'static str = "Sends each record to the port of the first case whose values include the record's `field`, and to port `default` when none does (an empty field never matches). Values are read in the field's type, like condition values.";
    const EXAMPLE: &'static str = r#"- id: by_country
  type: switch
  field: country
  cases:
    - { port: asia, values: [ID, SG, JP] }
    - { port: europe, values: [NL, DE] }
"#;

    /// One port per case, then `default`.
    fn outputs(config: &Self::Config) -> Vec<String> {
        config
            .cases
            .iter()
            .map(|c| c.port.clone())
            .chain([DEFAULT.to_owned()])
            .collect()
    }

    /// Checks names and compiles every case, so problems show while validating.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.field.trim().is_empty() {
            return Err(Diagnostic::error("\"field\" needs a field name.")
                .at_path(KeyPath::root().key("field")));
        }
        if config.cases.is_empty() {
            return Err(Diagnostic::error(
                "\"cases\" needs at least one case, e.g. { port: a, values: [x] }.",
            )
            .at_path(KeyPath::root().key("cases")));
        }
        let mut cases = Vec::with_capacity(config.cases.len());
        for (i, case) in config.cases.into_iter().enumerate() {
            let at = KeyPath::root().key("cases").index(i);
            check_port(&case.port, &cases, &at)?;
            cases.push(compile(&config.field, case, &config.format, at)?);
        }
        Ok(Box::new(Switcher(cases)))
    }
}

/// Rejects an empty, reserved or repeated port name of the case at `at`.
fn check_port(port: &str, seen: &[(String, Bound)], at: &KeyPath) -> Result<(), Diagnostic> {
    let at = at.clone().key("port");
    if port.trim().is_empty() {
        return Err(Diagnostic::error("\"port\" needs a port name.").at_path(at));
    }
    if port == DEFAULT {
        return Err(Diagnostic::error(
            "\"default\" is the port of records no case matches. Pick another name.",
        )
        .at_path(at));
    }
    if seen.iter().any(|(p, _)| p == port) {
        return Err(Diagnostic::error(format!(
            "Port \"{port}\" is used by an earlier case. Put all its values in that case."
        ))
        .at_path(at));
    }
    Ok(())
}

/// Compiles one case as the condition `field in values`. Problems point at
/// `values` of the case.
fn compile(
    field: &str,
    case: Case,
    format: &Format,
    at: KeyPath,
) -> Result<(String, Bound), Diagnostic> {
    if case.values.is_empty() {
        return Err(
            Diagnostic::error("\"values\" needs at least one value.").at_path(at.key("values"))
        );
    }
    let cond = Condition {
        field: Some(field.to_owned()),
        op: Some(Op::In),
        value: Some(serde_json::Value::Array(case.values)),
        format: format.clone(),
        ..Condition::default()
    };
    let rule = cond.compile().map_err(|d| relocate(d, &at))?;
    let place = Box::new(move |d| relocate(d, &at));
    Ok((case.port, Bound::placed(rule, place)))
}

/// Moves a problem found in the generated condition to where the user wrote
/// it: the condition's `value` is the case's `values`, its `field` is the
/// node's `field`, anything else stays on the case.
fn relocate(mut d: Diagnostic, case: &KeyPath) -> Diagnostic {
    let path = d.location.path.take().unwrap_or_else(KeyPath::root);
    let segs = path.segments();
    let (base, rest) = match segs.first() {
        Some(PathSegment::Key(k)) if k == "value" => (case.clone().key("values"), &segs[1..]),
        Some(PathSegment::Key(k)) if k == "field" => (KeyPath::root().key("field"), &segs[1..]),
        _ => (case.clone(), segs),
    };
    let rest: KeyPath = rest.iter().cloned().collect();
    d.at_path(base.join(&rest))
}

/// Runnable [`Switch`]: `(port, case)` in order.
struct Switcher(Vec<(String, Bound)>);

/// Error for a failed boolean kernel (mask lengths are always equal, so a bug).
fn kernel(e: arrow_schema::ArrowError) -> Diagnostic {
    Diagnostic::error("Records could not be routed.").with_detail(e.to_string())
}

impl Node for Switcher {
    /// Per batch: each case takes its matches among the rows still left,
    /// `default` gets the rest. Stops once no port has anyone listening.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        let Switcher(mut cases) = *self;
        Box::pin(async move {
            let ports = cases.iter().map(|(p, _)| p.as_str());
            let end = is_end(&io.output, ports.chain([DEFAULT]));
            while let Some(batch) = io.input.recv().await {
                let mut left = BooleanArray::from(vec![true; batch.num_rows()]);
                let mut open = false;
                for (port, case) in &mut cases {
                    let hit = and(&case.mask(&batch)?, &left).map_err(kernel)?;
                    open |= send_rows(&mut io.output, port, &batch, &hit).await?;
                    left = and_not(&left, &hit).map_err(kernel)?;
                }
                open |= send_rows(&mut io.output, DEFAULT, &batch, &left).await?;
                if !open && !end {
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

    use arrow_array::{ArrayRef, RecordBatch, StringArray, cast::AsArray};
    use serde_json::json;
    use smeltd_spec::Movement;

    use super::*;
    use crate::nodes::testing::{config, io};
    use crate::pipeline::Output;

    /// Batch of `c` (country) values.
    fn batch(v: &[Option<&str>]) -> RecordBatch {
        let col: ArrayRef = Arc::new(StringArray::from(v.to_vec()));
        RecordBatch::try_from_iter([("c", col)]).expect("batch")
    }

    /// Builds from JSON, returning the problem path on failure.
    fn build(v: serde_json::Value) -> Result<Box<dyn Node>, (String, String)> {
        Switch::build(config(v)).map_err(|d| {
            let p = d.location.path.map(|p| p.to_string()).unwrap_or_default();
            (d.summary, p)
        })
    }

    /// Two cases on `c`.
    fn cfg() -> serde_json::Value {
        json!({
            "field": "c",
            "cases": [
                { "port": "asia", "values": ["ID", "SG"] },
                { "port": "eu", "values": ["NL", "ID"] }
            ]
        })
    }

    /// Runs on `input` with links on `ports`; returns `c` values per port.
    async fn route(
        ports: &[&str],
        input: Vec<RecordBatch>,
    ) -> Result<Vec<Vec<Option<String>>>, Diagnostic> {
        let node = build(cfg()).expect("build");
        let (tx, rx) = async_channel::bounded(input.len().max(1));
        for b in input {
            tx.try_send(b).expect("fits");
        }
        drop(tx);
        let (mut nio, _) = io(Some(rx));
        let mut out = Output::new(Movement::Copy, Arc::default());
        let mut rxs = Vec::new();
        for p in ports {
            let (t, r) = async_channel::bounded(64);
            out.connect(Some(p), t);
            rxs.push(r);
        }
        nio.output = out;
        node.run(nio).await?;
        Ok(rxs
            .into_iter()
            .map(|r| {
                std::iter::from_fn(|| r.try_recv().ok())
                    .flat_map(|b| {
                        b.column(0)
                            .as_string::<i32>()
                            .iter()
                            .map(|s| s.map(str::to_owned))
                            .collect::<Vec<_>>()
                    })
                    .collect()
            })
            .collect())
    }

    /// First match wins; no match and empty go to `default`.
    #[tokio::test]
    async fn routes_first_match() {
        let got = route(
            &["asia", "eu", DEFAULT],
            vec![batch(&[
                Some("ID"),
                Some("NL"),
                None,
                Some("US"),
                Some("SG"),
            ])],
        )
        .await
        .expect("runs");
        let s = |v: &[Option<&str>]| v.iter().map(|x| x.map(str::to_owned)).collect::<Vec<_>>();
        assert_eq!(got[0], s(&[Some("ID"), Some("SG")]));
        assert_eq!(got[1], s(&[Some("NL")]));
        assert_eq!(got[2], s(&[None, Some("US")]));
    }

    /// Without links it is an end node and reads everything.
    #[tokio::test]
    async fn end_node_reads_all() {
        let got = route(&[], vec![batch(&[Some("ID")]), batch(&[Some("US")])]).await;
        assert!(got.expect("runs").is_empty());
    }

    /// Stops reading once nothing listens on any port.
    #[tokio::test]
    async fn stops_when_nobody_listens() {
        let node = build(cfg()).expect("build");
        let (tx, rx) = async_channel::bounded(4);
        tx.try_send(batch(&[Some("ID")])).expect("fits");
        tx.try_send(batch(&[Some("ID")])).expect("fits");
        let (mut nio, _) = io(Some(rx.clone()));
        let mut out = Output::new(Movement::Copy, Arc::default());
        let (t, r) = async_channel::bounded(4);
        out.connect(Some("asia"), t);
        drop(r);
        nio.output = out;
        node.run(nio).await.expect("ends quietly");
        assert_eq!(rx.len(), 1);
    }

    /// A missing field fails at run time, pointing at the node's field.
    #[tokio::test]
    async fn missing_field_fails() {
        let col: ArrayRef = Arc::new(StringArray::from(vec!["x"]));
        let b = RecordBatch::try_from_iter([("other", col)]).expect("batch");
        let d = route(&[DEFAULT], vec![b]).await.expect_err("no field c");
        assert!(d.summary.contains("no field \"c\""), "{}", d.summary);
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("field")
        );
    }

    /// Ports: one per case plus `default`.
    #[test]
    fn ports() {
        assert_eq!(Switch::outputs(&config(cfg())), ["asia", "eu", DEFAULT]);
    }

    /// Config problems found while building, with paths.
    #[test]
    fn build_errors() {
        let case =
            |port: &str, values: serde_json::Value| json!({ "port": port, "values": values });
        let cases = [
            (
                json!({ "field": " ", "cases": [] }),
                "\"field\" needs a field name.",
                "field",
            ),
            (
                json!({ "field": "c", "cases": [] }),
                "\"cases\" needs at least one case, e.g. { port: a, values: [x] }.",
                "cases",
            ),
            (
                json!({ "field": "c", "cases": [case("", json!([1]))] }),
                "\"port\" needs a port name.",
                "cases[0].port",
            ),
            (
                json!({ "field": "c", "cases": [case("default", json!([1]))] }),
                "\"default\" is the port of records no case matches. Pick another name.",
                "cases[0].port",
            ),
            (
                json!({ "field": "c", "cases": [case("a", json!([1])), case("a", json!([2]))] }),
                "Port \"a\" is used by an earlier case. Put all its values in that case.",
                "cases[1].port",
            ),
            (
                json!({ "field": "c", "cases": [case("a", json!([]))] }),
                "\"values\" needs at least one value.",
                "cases[0].values",
            ),
            (
                json!({ "field": "c", "cases": [case("a", json!(["x", null]))] }),
                "A comparison with an empty value is never true. Use op: is_null instead.",
                "cases[0].values[1]",
            ),
        ];
        for (c, summary, path) in cases {
            let got = build(c.clone()).err().expect("fails");
            assert_eq!(got, (summary.to_owned(), path.to_owned()), "{c}");
        }
    }

    /// `field` goes to the node's field; other problems stay on the case.
    #[test]
    fn relocates_other_paths() {
        let d = relocate(
            Diagnostic::error("x").at_path(KeyPath::root().key("field")),
            &KeyPath::root().key("cases").index(2),
        );
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("field")
        );
        let d = relocate(
            Diagnostic::error("x").at_path(KeyPath::root().key("op")),
            &KeyPath::root().key("cases").index(2),
        );
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("cases[2].op")
        );
        let d = relocate(
            Diagnostic::error("x"),
            &KeyPath::root().key("cases").index(0),
        );
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("cases[0]")
        );
    }
}
