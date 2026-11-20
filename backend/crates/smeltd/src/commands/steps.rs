//! `smeltd list nodes|tasks` and `smeltd describe <type>`: what this build
//! can run, straight from the engine registry, so the help can't drift from
//! the code.

use std::io::Write;

use serde_json::Value;
use smeltd_engine::Registry;
use smeltd_engine::registry::{StepInfo, StepKind};

use super::summary::{table, text};
use crate::exit::{Exit, Failure};

/// Prints every type of `kind` with its one-line summary, or as JSON.
///
/// # Errors
/// Only if writing to `out` fails.
pub(super) fn list(kind: StepKind, json: bool, out: &mut impl Write) -> anyhow::Result<()> {
    let all = Registry::builtin().describe_all(kind);
    if json {
        let rows: Vec<_> = all
            .iter()
            .map(|s| serde_json::json!({ "type": s.type_id, "summary": s.summary() }))
            .collect();
        writeln!(out, "{}", serde_json::to_string_pretty(&rows)?)?;
        return Ok(());
    }
    let mut t = table(&["TYPE", "SUMMARY"], &[]);
    for s in &all {
        t.add_row(vec![s.type_id, s.summary()]);
    }
    writeln!(out, "{}", text(&t))?;
    Ok(())
}

/// Prints what `type_id` does, its settings and an example. Without `kind`
/// both nodes and tasks are searched and every match is shown.
///
/// # Errors
/// Unknown type (exit 2, with a "did you mean" hint).
pub(super) fn describe(
    type_id: &str,
    kind: Option<StepKind>,
    json: bool,
    out: &mut impl Write,
) -> anyhow::Result<()> {
    let registry = Registry::builtin();
    let kinds = kind.map_or(vec![StepKind::Node, StepKind::Task], |k| vec![k]);
    let found: Vec<_> = kinds
        .iter()
        .filter_map(|&k| registry.describe(k, type_id))
        .collect();
    if found.is_empty() {
        let known: Vec<_> = kinds
            .iter()
            .flat_map(|&k| registry.describe_all(k))
            .map(|s| s.type_id)
            .collect();
        let what = match kind {
            Some(k) => format!("{} type", k.as_str()),
            None => "node or task type".to_owned(),
        };
        let msg = format!(
            "There is no {what} \"{type_id}\".{} Run `smeltd list nodes` or `smeltd list tasks` to see them all.",
            smeltd_spec::suggest::hint(type_id, known.iter().copied())
        );
        return Err(Failure::error(Exit::Invalid, msg));
    }
    if json {
        let v = if found.len() == 1 {
            serde_json::to_value(&found[0])?
        } else {
            serde_json::to_value(&found)?
        };
        writeln!(out, "{}", serde_json::to_string_pretty(&v)?)?;
        return Ok(());
    }
    let pages: Vec<_> = found.iter().map(page).collect();
    writeln!(out, "{}", pages.join("\n\n"))?;
    Ok(())
}

/// The text page of one type: title, description, ports, settings, example.
fn page(s: &StepInfo) -> String {
    let mut parts = vec![format!("{} ({})", s.type_id, s.kind.as_str())];
    if !s.description.is_empty() {
        parts.push(s.description.to_owned());
    }
    if !s.inputs.is_empty() {
        parts.push(format!("Info inputs: {}", s.inputs.join(", ")));
    }
    if !s.outputs.is_empty() {
        parts.push(format!("Outputs: {}", s.outputs.join(", ")));
    }
    if s.single_copy {
        parts.push("Runs as a single copy (`copies` must stay 1).".to_owned());
    }
    let settings = settings(&s.config_schema);
    parts.push(if settings.is_empty() {
        "Settings: none".to_owned()
    } else {
        format!("Settings:\n{settings}")
    });
    if !s.example.is_empty() {
        let indented: Vec<_> = s
            .example
            .trim_end()
            .lines()
            .map(|l| format!("  {l}").trim_end().to_owned())
            .collect();
        parts.push(format!("Example:\n{}", indented.join("\n")));
    }
    parts.join("\n\n")
}

/// Table of the config keys in `schema`: name, type, whether required and
/// the first line of the key's doc. Empty when the config has no keys.
fn settings(schema: &Value) -> String {
    let Some(props) = schema.get("properties").and_then(Value::as_object) else {
        return String::new();
    };
    let required: Vec<&str> = schema
        .get("required")
        .and_then(Value::as_array)
        .map(|r| r.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let mut t = table(&["NAME", "TYPE", "REQUIRED", "DESCRIPTION"], &[]);
    for (name, p) in props {
        let doc = p
            .get("description")
            .and_then(Value::as_str)
            .and_then(|d| d.lines().next())
            .unwrap_or("");
        let req = if required.contains(&name.as_str()) {
            "yes"
        } else {
            ""
        };
        t.add_row(vec![
            name.clone(),
            type_of(p),
            req.to_owned(),
            doc.to_owned(),
        ]);
    }
    text(&t)
        .lines()
        .map(|l| format!("  {l}"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Short type name of a JSON Schema property: its `type` (nullable types
/// drop `null`), the name of a referenced definition, or the choices of an
/// `anyOf`/`oneOf`.
fn type_of(p: &Value) -> String {
    match p.get("type") {
        Some(Value::String(t)) if t == "array" => p
            .get("items")
            .map_or("list".into(), |i| format!("list of {}", type_of(i))),
        Some(Value::String(t)) => t.clone(),
        Some(Value::Array(ts)) => {
            let names: Vec<_> = ts
                .iter()
                .filter_map(Value::as_str)
                .filter(|t| *t != "null")
                .collect();
            names.join(" | ")
        }
        _ => {
            if let Some(r) = p.get("$ref").and_then(Value::as_str) {
                return r.rsplit('/').next().unwrap_or(r).to_owned();
            }
            if p.get("enum").is_some() || p.get("const").is_some() {
                return "string".into();
            }
            let choices = p
                .get("anyOf")
                .or_else(|| p.get("oneOf"))
                .and_then(Value::as_array);
            choices.map_or_else(
                || "any".into(),
                |cs| {
                    let mut names: Vec<_> = cs
                        .iter()
                        .filter(|c| c.get("type").and_then(Value::as_str) != Some("null"))
                        .map(type_of)
                        .collect();
                    names.dedup();
                    names.join(" | ")
                },
            )
        }
    }
}

#[cfg(test)]
mod tests;
