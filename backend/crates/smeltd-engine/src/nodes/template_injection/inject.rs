//! Fills step configs of a template pipeline with values from records: the
//! `inject:` entries of `template_injection`.
//!
//! Records here are metadata (a handful of field lists, file names, limits),
//! not a data stream, so reading them value by value is fine.

use std::collections::BTreeMap;

use arrow_array::RecordBatch;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use smeltd_core::{Diagnostic, KeyPath};
use smeltd_spec::Pipeline;

/// One `inject:` entry: where a value goes and which records it comes from.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Inject {
    /// Id of the node in the template whose config gets the value.
    pub node: String,
    /// Config key that gets the value; dots reach into nested settings
    /// (`condition.value`).
    pub key: String,
    /// The value of this field in the first record.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub field: Option<String>,
    /// A list with this field's value from every record.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub list: Option<String>,
    /// A list with one entry per record: each setting named here takes the
    /// value of the field it maps to. Null values are left out, so the
    /// setting's default applies.
    #[serde(default)]
    pub each: Option<BTreeMap<String, String>>,
}

/// Keys of a node that are not config: they belong in the template itself.
const NOT_CONFIG: [&str; 5] = ["id", "type", "copies", "movement", "partition_by"];

/// Checks every entry: node and key named, the key a config key, exactly
/// one of `field`, `list` and `each`, and every field named.
///
/// # Errors
/// The first problem, at `inject[i].<key>`.
pub fn check(entries: &[Inject]) -> Result<(), Diagnostic> {
    for (i, e) in entries.iter().enumerate() {
        let at = KeyPath::root().key("inject").index(i);
        if e.node.trim().is_empty() {
            return Err(
                Diagnostic::error("Say which node of the template to fill in.")
                    .at_path(at.key("node")),
            );
        }
        if e.key.split('.').any(|k| k.trim().is_empty()) {
            return Err(Diagnostic::error(
                "Say which setting to fill in, like \"limit\" or \"condition.value\".",
            )
            .at_path(at.key("key")));
        }
        if NOT_CONFIG.contains(&e.key.as_str()) {
            return Err(Diagnostic::error(format!(
                "\"{}\" can't be filled in. Write it in the template.",
                e.key
            ))
            .at_path(at.key("key")));
        }
        let given = [e.field.is_some(), e.list.is_some(), e.each.is_some()];
        if given.iter().filter(|g| **g).count() != 1 {
            return Err(
                Diagnostic::error("Give exactly one of \"field\", \"list\" or \"each\".")
                    .at_path(at),
            );
        }
        let names = e
            .field
            .iter()
            .chain(&e.list)
            .chain(e.each.iter().flatten().map(|(_, f)| f));
        if names.into_iter().any(|f| f.trim().is_empty()) {
            return Err(Diagnostic::error("Say which field holds the value.").at_path(at));
        }
        if e.each.as_ref().is_some_and(BTreeMap::is_empty) {
            return Err(
                Diagnostic::error("Name at least one setting under \"each\".")
                    .at_path(at.key("each")),
            );
        }
    }
    Ok(())
}

/// Fills the configs of `p` from `records`, entry by entry. With no record
/// at all nothing changes: the template runs as written.
///
/// # Errors
/// A node the template lacks, or a field the records lack, at the entry.
pub fn apply(
    p: &mut Pipeline,
    entries: &[Inject],
    records: &[RecordBatch],
) -> Result<(), Diagnostic> {
    let records: Vec<&RecordBatch> = records.iter().filter(|b| b.num_rows() > 0).collect();
    if records.is_empty() {
        return Ok(());
    }
    for (i, e) in entries.iter().enumerate() {
        let at = KeyPath::root().key("inject").index(i);
        let Some(node) = p.nodes.iter_mut().find(|n| n.id == e.node) else {
            return Err(
                Diagnostic::error(format!("The template has no node \"{}\".", e.node))
                    .at_path(at.key("node")),
            );
        };
        let mut v = value(e, &records, &at)?;
        escape(&mut v);
        put(&mut node.config, &e.key, v);
    }
    Ok(())
}

/// The value entry `e` gives, from the non-empty `records`.
///
/// # Errors
/// A field the records lack.
fn value(e: &Inject, records: &[&RecordBatch], at: &KeyPath) -> Result<Value, Diagnostic> {
    if let Some(f) = &e.field {
        let column = find(records[0], f, &at.clone().key("field"))?;
        return crate::types::json_value(column, 0);
    }
    if let Some(f) = &e.list {
        let mut out = Vec::new();
        for b in records {
            let column = find(b, f, &at.clone().key("list"))?;
            for row in 0..b.num_rows() {
                out.push(crate::types::json_value(column, row)?);
            }
        }
        return Ok(Value::Array(out));
    }
    let each = e.each.as_ref().map(|m| m.iter()).into_iter().flatten();
    let pairs: Vec<(&String, &String)> = each.collect();
    let mut out = Vec::new();
    for b in records {
        let columns = pairs
            .iter()
            .map(|(k, f)| Ok((*k, find(b, f, &at.clone().key("each").key(*k))?)))
            .collect::<Result<Vec<_>, Diagnostic>>()?;
        for row in 0..b.num_rows() {
            let mut entry = serde_json::Map::new();
            for (k, column) in &columns {
                let v = crate::types::json_value(*column, row)?;
                if !v.is_null() {
                    entry.insert((*k).clone(), v);
                }
            }
            out.push(Value::Object(entry));
        }
    }
    Ok(Value::Array(out))
}

/// Field `name` of `b`.
///
/// # Errors
/// `b` has no such field, at `at`.
fn find<'a>(
    b: &'a RecordBatch,
    name: &str,
    at: &KeyPath,
) -> Result<&'a dyn arrow_array::Array, Diagnostic> {
    b.column_by_name(name).map(AsRef::as_ref).ok_or_else(|| {
        Diagnostic::error(format!("There is no field \"{name}\".")).at_path(at.clone())
    })
}

/// Turns every `${` in the text of `v` into `$${`, so values taken from
/// records stay literal text: a record must never reach a variable or a
/// secret of the run.
fn escape(v: &mut Value) {
    match v {
        Value::String(s) if s.contains("${") => *s = s.replace("${", "$${"),
        Value::Array(xs) => xs.iter_mut().for_each(escape),
        Value::Object(m) => m.values_mut().for_each(escape),
        _ => {}
    }
}

/// Sets dotted `key` of `config` to `v`, making nested settings on the way
/// and replacing any non-object in the way.
fn put(config: &mut BTreeMap<String, Value>, key: &str, v: Value) {
    let mut parts = key.split('.');
    // `check` refused empty keys, so there is a first part.
    let first = parts.next().unwrap_or_default();
    let rest: Vec<&str> = parts.collect();
    let Some((last, middle)) = rest.split_last() else {
        config.insert(first.to_owned(), v);
        return;
    };
    let mut at = config
        .entry(first.to_owned())
        .or_insert_with(|| Value::Object(serde_json::Map::new()));
    for k in middle {
        at = object(at)
            .entry((*k).to_owned())
            .or_insert_with(|| Value::Object(serde_json::Map::new()));
    }
    object(at).insert((*last).to_owned(), v);
}

/// `v` as an object, replacing whatever else it held.
fn object(v: &mut Value) -> &mut serde_json::Map<String, Value> {
    if !v.is_object() {
        *v = Value::Object(serde_json::Map::new());
    }
    match v {
        Value::Object(m) => m,
        // Made an object just above.
        _ => unreachable!(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, StringArray};
    use serde_json::json;
    use smeltd_spec::Definition;

    use super::*;

    /// Entries from JSON.
    fn entries(v: Value) -> Vec<Inject> {
        serde_json::from_value(v).expect("entries")
    }

    /// A template of two nodes, `a` with `limit: 1`.
    fn template() -> Pipeline {
        let y = "apiVersion: smeltd/v1\nkind: Pipeline\nname: t\nnodes:\n  - { id: a, type: x, limit: 1 }\n  - { id: b, type: y, condition: 3 }\n";
        match Definition::parse(y).expect("parses") {
            Definition::Pipeline(p) => p,
            Definition::Workflow(_) => unreachable!(),
        }
    }

    /// Records `name`, `n` (null in the second).
    fn records() -> Vec<RecordBatch> {
        let name: ArrayRef = Arc::new(StringArray::from(vec!["x", "${secret:K}"]));
        let n: ArrayRef = Arc::new(Int64Array::from(vec![Some(5), None]));
        let b = RecordBatch::try_from_iter([("name", name), ("n", n)]).expect("batch");
        vec![b.slice(0, 0), b.slice(0, 1), b.slice(1, 1)]
    }

    /// Field, list and each entries land where they say; nested keys are
    /// made, non-objects in the way replaced; `${` stays literal.
    #[test]
    fn fills_configs() {
        let mut p = template();
        let e = entries(json!([
            { "node": "a", "key": "limit", "field": "n" },
            { "node": "a", "key": "names", "list": "name" },
            { "node": "b", "key": "fields", "each": { "name": "name", "value": "n" } },
            { "node": "b", "key": "condition.value", "field": "name" },
            { "node": "b", "key": "deep.er.most", "field": "n" },
        ]));
        check(&e).expect("valid");
        apply(&mut p, &e, &records()).expect("apply");
        let a = &p.nodes[0].config;
        assert_eq!(a["limit"], json!(5));
        assert_eq!(a["names"], json!(["x", "$${secret:K}"]));
        let b = &p.nodes[1].config;
        assert_eq!(
            b["fields"],
            json!([{ "name": "x", "value": 5 }, { "name": "$${secret:K}" }])
        );
        assert_eq!(b["condition"], json!({ "value": "x" }));
        assert_eq!(b["deep"], json!({ "er": { "most": 5 } }));
    }

    /// No records: the template stays as written.
    #[test]
    fn no_records_change_nothing() {
        let mut p = template();
        let e = entries(json!([{ "node": "nope", "key": "limit", "field": "n" }]));
        apply(&mut p, &e, &records()[..1]).expect("nothing to do");
        assert_eq!(p.nodes[0].config["limit"], json!(1));
    }

    /// Unknown nodes and fields are named at their entry.
    #[test]
    fn apply_failures() {
        let fail = |v: Value| {
            let e = apply(&mut template(), &entries(v), &records()).expect_err("fails");
            (e.summary, e.location.path.expect("path").to_string())
        };
        assert_eq!(
            fail(json!([{ "node": "z", "key": "k", "field": "n" }])),
            (
                "The template has no node \"z\".".to_owned(),
                "inject[0].node".to_owned()
            )
        );
        assert_eq!(
            fail(json!([{ "node": "a", "key": "k", "field": "q" }])),
            (
                "There is no field \"q\".".to_owned(),
                "inject[0].field".to_owned()
            )
        );
        assert_eq!(
            fail(json!([{ "node": "a", "key": "k", "list": "q" }])).1,
            "inject[0].list"
        );
        assert_eq!(
            fail(json!([{ "node": "a", "key": "k", "each": { "s": "q" } }])).1,
            "inject[0].each.s"
        );
    }

    /// Every shape problem is refused where it is written.
    #[test]
    fn check_failures() {
        let fail = |v: Value| check(&entries(v)).expect_err("bad").summary;
        assert_eq!(
            fail(json!([{ "node": " ", "key": "k", "field": "f" }])),
            "Say which node of the template to fill in."
        );
        assert!(
            fail(json!([{ "node": "a", "key": "a..b", "field": "f" }]))
                .starts_with("Say which setting")
        );
        assert_eq!(
            fail(json!([{ "node": "a", "key": "copies", "field": "f" }])),
            "\"copies\" can't be filled in. Write it in the template."
        );
        let one = "Give exactly one of \"field\", \"list\" or \"each\".";
        assert_eq!(fail(json!([{ "node": "a", "key": "k" }])), one);
        assert_eq!(
            fail(json!([{ "node": "a", "key": "k", "field": "f", "list": "g" }])),
            one
        );
        assert_eq!(
            fail(json!([{ "node": "a", "key": "k", "each": { "s": "" } }])),
            "Say which field holds the value."
        );
        assert_eq!(
            fail(json!([{ "node": "a", "key": "k", "each": {} }])),
            "Name at least one setting under \"each\"."
        );
        check(&[]).expect("nothing to fill in is fine");
    }

    /// `put` replaces plain values in the way with objects.
    #[test]
    fn put_replaces_non_objects() {
        let mut c = BTreeMap::from([("a".to_owned(), json!(1))]);
        put(&mut c, "a.b", json!(2));
        assert_eq!(c["a"], json!({ "b": 2 }));
        put(&mut c, "a", json!(3));
        assert_eq!(c["a"], json!(3));
    }
}
