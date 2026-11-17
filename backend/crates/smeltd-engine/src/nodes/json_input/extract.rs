//! Pulls values out of one JSON document with the configured paths and
//! appends them as text, ready for typing.

use std::fmt::Write;

use arrow_array::builder::StringBuilder;
use serde_json::Value;
use serde_json_path::JsonPath;
use smeltd_core::Diagnostic;

/// Text columns being filled, one builder per path.
pub(super) struct Columns(pub(super) Vec<StringBuilder>);

impl Columns {
    /// Empty builders for `n` paths.
    pub(super) fn new(n: usize) -> Self {
        Self((0..n).map(|_| StringBuilder::new()).collect())
    }

    /// Appends one record of nulls.
    pub(super) fn append_nulls(&mut self) {
        for b in &mut self.0 {
            b.append_null();
        }
    }
}

/// Runs every path over `doc` and appends the records found to
/// `columns`. Path `i` must find as many values as the longest one,
/// exactly one (repeated on every record) or none (null on every record).
/// Returns the records appended.
///
/// # Errors
/// Two paths finding different numbers of values, so records would not
/// line up; nothing is appended then. `names` names the fields for it.
pub(super) fn extract(
    doc: &Value,
    paths: &[JsonPath],
    names: &[String],
    columns: &mut Columns,
) -> Result<usize, Diagnostic> {
    let found: Vec<Vec<&Value>> = paths.iter().map(|p| p.query(doc).all()).collect();
    let rows = found.iter().map(Vec::len).max().unwrap_or(0);
    for (values, name) in found.iter().zip(names) {
        let n = values.len();
        if n > 1 && n != rows {
            let longest = found.iter().position(|v| v.len() == rows).unwrap_or(0);
            return Err(Diagnostic::error(format!(
                "\"{name}\" found {n} values but \"{}\" found {rows}, so the records don't line up.",
                names[longest]
            ))
            .with_detail(
                "each path must find as many values as the others, a single value (repeated) or none",
            ));
        }
    }
    for (values, b) in found.iter().zip(columns.0.iter_mut()) {
        for r in 0..rows {
            let v = match values.len() {
                0 => None,
                1 => Some(values[0]),
                _ => Some(values[r]),
            };
            append(b, v);
        }
    }
    Ok(rows)
}

/// Appends `v` as text: strings as they are, other scalars as written in
/// JSON, objects and arrays as compact JSON, null and missing as null.
fn append(b: &mut StringBuilder, v: Option<&Value>) {
    match v {
        None | Some(Value::Null) => b.append_null(),
        Some(Value::String(s)) => b.append_value(s),
        Some(other) => {
            // Written straight into the builder: no String per value.
            let _ = write!(b, "{other}");
            b.append_value("");
        }
    }
}

/// Parses `text` as JSON. `what` names the document for the message.
///
/// # Errors
/// Text that isn't JSON, with line and column.
pub(super) fn parse(text: &[u8], what: &str) -> Result<Value, Diagnostic> {
    serde_json::from_slice(text).map_err(|e| {
        Diagnostic::error(format!("{what} isn't valid JSON.")).with_detail(format!(
            "line {}, column {}: {e}",
            e.line(),
            e.column()
        ))
    })
}

#[cfg(test)]
mod tests {
    use arrow_array::Array;
    use serde_json::json;

    use super::*;

    /// Runs `paths` over `doc` and returns the text columns.
    fn run(doc: &Value, paths: &[&str]) -> Result<Vec<Vec<Option<String>>>, Diagnostic> {
        let compiled: Vec<JsonPath> = paths
            .iter()
            .map(|p| JsonPath::parse(p).expect("path"))
            .collect();
        let names: Vec<String> = paths.iter().map(|p| (*p).to_owned()).collect();
        let mut cols = Columns::new(paths.len());
        extract(doc, &compiled, &names, &mut cols)?;
        Ok(cols
            .0
            .iter_mut()
            .map(|b| {
                let a = b.finish();
                (0..a.len())
                    .map(|i| a.is_valid(i).then(|| a.value(i).to_owned()))
                    .collect()
            })
            .collect())
    }

    /// Many values make records; one repeats; none is null; scalars and
    /// structures become text.
    #[test]
    fn lines_values_up() {
        let doc = json!({ "shop": "s", "items": [
            { "id": 1, "ok": true, "tags": ["a", "b"], "n": null },
            { "id": 2.5, "ok": false, "tags": [], "n": { "x": 1 } }
        ] });
        let cols = run(
            &doc,
            &[
                "$.items[*].id",
                "$.shop",
                "$.missing",
                "$.items[*].ok",
                "$.items[*].tags",
                "$.items[*].n",
            ],
        )
        .expect("lines up");
        let s = |v: &str| Some(v.to_owned());
        assert_eq!(cols[0], [s("1"), s("2.5")]);
        assert_eq!(cols[1], [s("s"), s("s")]);
        assert_eq!(cols[2], [None, None]);
        assert_eq!(cols[3], [s("true"), s("false")]);
        assert_eq!(cols[4], [s("[\"a\",\"b\"]"), s("[]")]);
        assert_eq!(cols[5], [None, s("{\"x\":1}")]);
    }

    /// Nothing found anywhere gives no records.
    #[test]
    fn nothing_found() {
        let cols = run(&json!({}), &["$.a", "$.b[*]"]).expect("empty");
        assert!(cols.iter().all(Vec::is_empty));
    }

    /// Two and three values can't line up; nothing is appended.
    #[test]
    fn uneven_counts_fail() {
        let doc = json!({ "a": [1, 2], "b": [1, 2, 3] });
        let d = run(&doc, &["$.a[*]", "$.b[*]"]).expect_err("uneven");
        assert_eq!(
            d.summary,
            "\"$.a[*]\" found 2 values but \"$.b[*]\" found 3, so the records don't line up."
        );
    }

    /// Null records for documents finding nothing.
    #[test]
    fn appends_nulls() {
        let mut cols = Columns::new(2);
        cols.append_nulls();
        assert!(cols.0.iter_mut().all(|b| b.finish().null_count() == 1));
    }

    /// Bad JSON names the document, line and column.
    #[test]
    fn parse_errors() {
        assert_eq!(parse(b"{\"a\": 1}", "x").expect("json"), json!({ "a": 1 }));
        let d = parse(b"{\n  \"a\": }", "\"in.json\"").expect_err("bad");
        assert_eq!(d.summary, "\"in.json\" isn't valid JSON.");
        assert!(
            d.detail
                .as_deref()
                .is_some_and(|t| t.starts_with("line 2, column")),
            "{d:?}"
        );
    }
}
