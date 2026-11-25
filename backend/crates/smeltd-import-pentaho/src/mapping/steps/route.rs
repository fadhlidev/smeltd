//! Converters of the nodes that route records: `filter_records`, `switch`,
//! `abort_pipeline` and `append_streams`. They also name the port or input
//! each link uses, from the target and source steps in their settings.

use serde_json::{Value, json};

use super::condition::{self, Cond};
use crate::convert::Ctx;
use crate::{fields, ids, xml};

/// `filter_records`: the condition, and ports `true` / `false` for the
/// steps named as targets. Without targets the source passes only matching
/// records on, which is port `true` on every link.
pub fn filter_records(c: &mut Ctx<'_, '_>) {
    let cond = xml::path_child(c.node, &["compare", "condition"]);
    let converted = match cond {
        Some(n) => condition::convert(n),
        None => Ok(Cond::False),
    };
    match converted {
        Ok(Cond::Expr(v)) => c.set("condition", v),
        Ok(Cond::True) => return c.give_up("its condition always holds."),
        Ok(Cond::False) => return c.give_up("its condition is empty or never holds."),
        Err(why) => return c.give_up(&format!("its condition can't be converted: {why}")),
    }
    let t = c.trimmed("send_true_to");
    let f = c.trimmed("send_false_to");
    if t.is_some() && t == f {
        return c.give_up("it sends both outcomes to the same step.");
    }
    if t.is_none() && f.is_none() {
        c.default_port = Some("true".into());
    }
    for (step, port) in [(t, "true"), (f, "false")] {
        if let Some(step) = step {
            c.ports.insert(step.to_owned(), port.to_owned());
        }
    }
}

/// `switch`: the field, the cases (one port per target step, values of
/// cases sent to the same step merged) and the `default` port.
pub fn switch(c: &mut Ctx<'_, '_>) {
    let Some(field) = c.trimmed("fieldname") else {
        return c.give_up("it names no field to switch on.");
    };
    if c.flag("use_contains") {
        return c.give_up("it matches on \"contains\", and cases match whole values only.");
    }
    c.set("field", field);
    let default = c.trimmed("default_target_step");
    let mut cases: Vec<(String, Vec<Value>)> = Vec::new();
    let mut targets: Vec<(String, String)> = Vec::new();
    let mut empty = false;
    if let Some(list) = xml::child(c.node, "cases") {
        for case in xml::children(list, "case") {
            // Cases sent to the default target need no port of their own.
            let Some(step) = xml::trimmed(case, "target_step").filter(|s| Some(*s) != default)
            else {
                continue;
            };
            let Some(value) = xml::text(case, "value") else {
                empty = true;
                continue;
            };
            let port = match targets.iter().find(|(s, _)| s == step) {
                Some((_, p)) => p.clone(),
                None => {
                    let p = port_name(step, &targets);
                    targets.push((step.to_owned(), p.clone()));
                    p
                }
            };
            match cases.iter_mut().find(|(p, _)| *p == port) {
                Some((_, values)) => values.push(value.into()),
                None => cases.push((port, vec![value.into()])),
            }
        }
    }
    if empty {
        c.changed(
            "cases",
            "a case with an empty value can't match, so its records go to the default target",
            None,
        );
    }
    if cases.is_empty() {
        return c.give_up("it has no case with a value and a target step.");
    }
    let cases: Vec<Value> = cases
        .into_iter()
        .map(|(port, values)| json!({ "port": port, "values": values }))
        .collect();
    c.set("cases", cases);
    let mut notes = Vec::new();
    let mask = c.text("case_value_format");
    let fmt = fields::format(
        mask,
        c.text("case_value_decimal"),
        c.text("case_value_group"),
        &mut notes,
    );
    for n in notes {
        c.changed("case_value_format", &n, None);
    }
    if let Some(fmt) = fmt {
        c.set("format", fmt);
    }
    for (step, port) in targets {
        c.ports.insert(step, port);
    }
    if let Some(d) = default {
        c.ports.insert(d.to_owned(), "default".into());
    }
    c.default_port = Some("default".into());
}

/// A port name for the target step `step`, unique among `taken` and never
/// the reserved `default`.
fn port_name(step: &str, taken: &[(String, String)]) -> String {
    let base = ids::slug(step);
    let base = if base == "default" {
        "default_case".to_owned()
    } else {
        base
    };
    let mut name = base.clone();
    let mut n = 2;
    while taken.iter().any(|(_, p)| *p == name) {
        name = format!("{base}_{n}");
        n += 1;
    }
    name
}

/// `abort_pipeline`: the record threshold and the message.
pub fn abort_pipeline(c: &mut Ctx<'_, '_>) {
    if let Some(n) = c.whole("row_threshold") {
        c.set("threshold", n);
    }
    c.copy_text("message", "message");
    if c.trimmed("abort_option") == Some("SAFE_STOP") {
        c.changed(
            "abort_option",
            "the run fails at once instead of stopping after the records in flight",
            Some("SAFE_STOP"),
        );
    }
    if c.flag("always_log_rows") {
        c.dropped("always_log_rows", "records are not written to the log.");
    }
}

/// `append_streams`: links from the head and tail steps take inputs `head`
/// and `tail`.
pub fn append_streams(c: &mut Ctx<'_, '_>) {
    let head = c.trimmed("head_name");
    let tail = c.trimmed("tail_name");
    match (head, tail) {
        (Some(h), Some(t)) if h != t => {
            c.inputs.insert(h.to_owned(), "head".into());
            c.inputs.insert(t.to_owned(), "tail".into());
        }
        _ => c.give_up("it doesn't name two different head and tail steps."),
    }
}

#[cfg(test)]
#[path = "route_tests.rs"]
mod tests;
