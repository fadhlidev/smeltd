//! Converters of the nodes that combine two streams by key fields:
//! `merge_join` and `stream_lookup`.

use serde_json::{Map, Value};

use crate::convert::Ctx;
use crate::xml;

/// `merge_join`: keys of each side in order, the join type, and the side
/// each named step feeds.
pub fn merge_join(c: &mut Ctx<'_, '_>) {
    let keys = |list: &str| -> Vec<String> {
        xml::child(c.node, list)
            .map(|l| {
                xml::children(l, "key")
                    .filter_map(|k| k.text().map(str::trim).filter(|t| !t.is_empty()))
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default()
    };
    let left = keys("keys_1");
    let right = keys("keys_2");
    if left.is_empty() || left.len() != right.len() {
        return c.give_up("its two sides don't name the same number of key fields.");
    }
    let (Some(first), Some(second)) = (c.trimmed("step1"), c.trimmed("step2")) else {
        return c.give_up("it doesn't name both steps it joins.");
    };
    if first == second {
        return c.give_up("both sides read the same step.");
    }
    let raw = c.trimmed("join_type").unwrap_or("INNER");
    let join = match raw.to_ascii_uppercase().as_str() {
        "INNER" => None,
        "LEFT OUTER" => Some("left"),
        "RIGHT OUTER" => Some("right"),
        "FULL OUTER" => Some("full"),
        _ => return c.give_up(&format!("it uses join type \"{raw}\".")),
    };
    let (first, second) = (first.to_owned(), second.to_owned());
    c.inputs.insert(first, "left".into());
    c.inputs.insert(second, "right".into());
    c.set("left_keys", left);
    c.set("right_keys", right);
    if let Some(j) = join {
        c.set("join", j);
    }
    c.changed(
        "keys_1",
        "both inputs must be sorted with null keys last, and a right field named like a left one needs right_prefix",
        None,
    );
}

/// `stream_lookup`: key pairs, the values added, and the step that feeds
/// the lookup records. Default values for unmatched records have no
/// counterpart: such records get nulls.
pub fn stream_lookup(c: &mut Ctx<'_, '_>) {
    let Some(from) = c.trimmed("from").map(str::to_owned) else {
        return c.give_up("it doesn't name the step its lookup records come from.");
    };
    let mut keys = Vec::new();
    let mut values = Vec::new();
    let mut defaults = Vec::new();
    if let Some(lookup) = xml::child(c.node, "lookup") {
        for k in xml::children(lookup, "key") {
            let Some(name) = xml::trimmed(k, "name") else {
                continue;
            };
            let mut m = Map::new();
            m.insert("name".into(), name.into());
            match xml::trimmed(k, "field") {
                Some(f) if f != name => {
                    m.insert("lookup".into(), f.into());
                }
                _ => {}
            }
            keys.push(Value::Object(m));
        }
        for v in xml::children(lookup, "value") {
            let Some(field) = xml::trimmed(v, "name") else {
                continue;
            };
            let mut m = Map::new();
            m.insert("field".into(), field.into());
            let name = match xml::trimmed(v, "rename") {
                Some(r) if r != field => {
                    m.insert("name".into(), r.into());
                    r
                }
                _ => field,
            };
            if xml::text(v, "default").is_some() {
                defaults.push(name.to_owned());
            }
            values.push(Value::Object(m));
        }
    }
    if keys.is_empty() {
        return c.give_up("it names no key fields.");
    }
    if values.is_empty() {
        return c.give_up("it adds no fields.");
    }
    c.inputs.insert(from, "lookup".into());
    c.set("keys", keys);
    c.set("values", values);
    if !defaults.is_empty() {
        c.changed(
            "default",
            &format!(
                "unmatched records get null in {}, not the default",
                defaults.join(", ")
            ),
            None,
        );
    }
    c.changed(
        "lookup",
        "when lookup records share a key the first one wins, not the last",
        None,
    );
}

#[cfg(test)]
#[path = "join_tests.rs"]
mod tests;
