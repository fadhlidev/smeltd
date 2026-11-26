//! Converters of the workflow tasks that check something and succeed or
//! fail on it, plus `sql`: `file_exists`, `files_exist`, `table_exists`,
//! `evaluate_records_number_in_a_table`, `check_connections` and
//! `simple_evaluation`.

use serde_json::{Map, Value, json};

use super::database::{connection, reference, sql};
use crate::convert::Ctx;
use crate::{fields, vars, xml};

/// `file_exists`: the file to look for.
pub fn file_exists(c: &mut Ctx<'_, '_>) {
    let Some(file) = c.trimmed("filename") else {
        return c.give_up("it names no file.");
    };
    c.set("file", vars::rewrite(file));
}

/// `files_exist`: every file to look for.
pub fn files_exist(c: &mut Ctx<'_, '_>) {
    let files: Vec<String> = xml::child(c.node, "fields")
        .into_iter()
        .flat_map(|f| xml::children(f, "field"))
        .filter_map(|f| xml::trimmed(f, "name"))
        .map(vars::rewrite)
        .collect();
    if files.is_empty() {
        return c.give_up("it names no files.");
    }
    c.set("files", files);
}

/// `table_exists`: connection, schema and table.
pub fn table_exists(c: &mut Ctx<'_, '_>) {
    if connection(c).is_err() {
        return;
    }
    let Some(table) = c.trimmed("tablename") else {
        return c.give_up("it names no table.");
    };
    if let Some(s) = c.trimmed("schemaname") {
        c.set("schema", vars::rewrite(s));
    }
    c.set("table", vars::rewrite(table));
}

/// `evaluate_records_number_in_a_table`: the table or query and the test
/// on its row count (`rows`) against the source limit.
pub fn evaluate_records_number(c: &mut Ctx<'_, '_>) {
    if connection(c).is_err() {
        return;
    }
    if c.flag("is_custom_sql") {
        let Some(q) = sql(c, "custom_sql", c.flag("is_usevars")) else {
            return c.give_up("it has no SQL.");
        };
        c.set("sql", q);
    } else {
        let Some(table) = c.trimmed("tablename") else {
            return c.give_up("it names no table.");
        };
        if let Some(s) = c.trimmed("schemaname") {
            c.set("schema", vars::rewrite(s));
        }
        c.set("table", vars::rewrite(table));
    }
    let raw = c.trimmed("limit").unwrap_or("0");
    let limit = if let Ok(n) = raw.parse::<i64>() {
        Value::from(n)
    } else if raw.contains("${") || raw.contains("%%") {
        Value::from(vars::rewrite(raw))
    } else {
        return c.give_up(&format!("its limit \"{raw}\" is not a whole number."));
    };
    // Unknown names count as "equal", like the source reads them.
    let op = match c.trimmed("success_condition").unwrap_or_default() {
        "rows_count_different" => "ne",
        "rows_count_smaller" => "lt",
        "rows_count_smaller_equal" => "le",
        "rows_count_greater" => "gt",
        "rows_count_greater_equal" => "ge",
        _ => "eq",
    };
    if !(op == "gt" && limit == 0) {
        c.set(
            "condition",
            json!({ "field": "rows", "op": op, "value": limit }),
        );
    }
    drop_result_rows(c);
}

/// Reports the settings that pass rows on in the task result.
fn drop_result_rows(c: &mut Ctx<'_, '_>) {
    for t in ["add_rows_result", "clear_result_rows"] {
        if c.flag(t) {
            c.dropped(t, "the task hands on the result it was given.");
        }
    }
}

/// `check_connections`: every connection to try. Waiting between tries
/// has no counterpart.
pub fn check_connections(c: &mut Ctx<'_, '_>) {
    let mut out = Vec::new();
    if let Some(list) = xml::child(c.node, "connections") {
        for conn in xml::children(list, "connection") {
            let Some(name) = xml::trimmed(conn, "name") else {
                continue;
            };
            let (file, _) = reference(c, name);
            if !out.contains(&file) {
                out.push(file);
            }
            if xml::trimmed(conn, "waitfor").is_some_and(|w| w != "0") {
                c.dropped(
                    "waitfor",
                    &format!("connection \"{name}\" is tried once; add a retry to the task."),
                );
            }
        }
    }
    if out.is_empty() {
        return c.give_up("it checks no connections.");
    }
    c.set("connections", out);
}

/// `sql`: the script text or file and its connection. Statements always
/// run one after another in one transaction.
pub fn sql_task(c: &mut Ctx<'_, '_>) {
    if connection(c).is_err() {
        return;
    }
    if c.yes("sqlfromfile") {
        let Some(file) = c.trimmed("sqlfilename") else {
            return c.give_up("it names no SQL file.");
        };
        c.set("file", vars::rewrite(file));
    } else {
        let Some(q) = sql(c, "sql", c.yes("useVariableSubstitution")) else {
            return c.give_up("it has no SQL.");
        };
        c.set("sql", q);
    }
    if c.yes("sendOneStatement") {
        c.changed(
            "sendOneStatement",
            "the script is split on \";\" and run as one transaction",
            None,
        );
    }
}

/// `simple_evaluation`: the checked value as a typed field named `value`
/// and the source test on it.
pub fn simple_evaluation(c: &mut Ctx<'_, '_>) {
    if c.trimmed("valuetype") == Some("field") {
        return c.give_up("it checks a field of the previous result.");
    }
    let Some(raw) = c.trimmed("variablename") else {
        return c.give_up("it names no variable.");
    };
    let Some(variable) = variable_name(raw) else {
        return c.give_up(&format!("\"{raw}\" is not one variable."));
    };
    let mut var = Map::new();
    var.insert("name".into(), "value".into());
    var.insert("variable".into(), variable.into());
    if c.flag("successwhenvarset") {
        c.set("variables", vec![Value::Object(var)]);
        c.set(
            "condition",
            json!({ "field": "value", "op": "is_not_null" }),
        );
        return;
    }
    let ty = match c.trimmed("fieldtype").unwrap_or("string") {
        "number" => "number",
        "datetime" => "timestamp",
        "boolean" => "boolean",
        _ => "string",
    };
    if ty != "string" {
        var.insert("type".into(), ty.into());
    }
    let mut format = None;
    if ty == "timestamp"
        && let Some(mask) = c.trimmed("mask")
    {
        let mut notes = Vec::new();
        format = fields::format(Some(mask), None, None, &mut notes);
        for n in notes {
            c.changed("mask", &n, None);
        }
    }
    if let Some(f) = &format {
        var.insert("format".into(), f.clone());
    }
    let compare = c
        .text("comparevalue")
        .map(vars::rewrite)
        .unwrap_or_default();
    let condition = match ty {
        "string" => text_test(c, &compare),
        "boolean" => Ok(boolean_test(c)),
        _ => number_test(c, &compare, ty),
    };
    match condition {
        Ok(mut cond) => {
            if let Some(f) = format {
                with_format(&mut cond, &f);
            }
            c.set("variables", vec![Value::Object(var)]);
            c.set("condition", cond);
        }
        Err(why) => c.give_up(&why),
    }
}

/// The variable name inside `raw`, written bare or as one reference.
fn variable_name(raw: &str) -> Option<String> {
    let out = vars::rewrite(raw);
    if out.contains(['$', '{', '}']) {
        let name = out.strip_prefix("${")?.strip_suffix('}')?;
        return (!name.is_empty() && !name.contains(['$', '{', '}'])).then(|| name.to_owned());
    }
    Some(vars::clean_name(raw))
}

/// Adds `format` to every comparison in `cond`, so the compared text is
/// read with the same mask as the variable.
fn with_format(cond: &mut Value, format: &Value) {
    match cond {
        Value::Object(m) if m.contains_key("field") => {
            m.insert("format".into(), format.clone());
        }
        Value::Object(m) => m.values_mut().for_each(|v| with_format(v, format)),
        Value::Array(a) => a.iter_mut().for_each(|v| with_format(v, format)),
        _ => {}
    }
}

/// One comparison of `value`.
fn leaf(op: &str, value: Value) -> Value {
    json!({ "field": "value", "op": op, "value": value })
}

/// Values of a comma-separated list, trimmed like the source does.
fn list(compare: &str) -> Vec<String> {
    compare.split(',').map(|p| p.trim().to_owned()).collect()
}

/// The test of a text value.
fn text_test(c: &Ctx<'_, '_>, compare: &str) -> Result<Value, String> {
    let v = || Value::from(compare);
    Ok(match c.trimmed("successcondition").unwrap_or("equal") {
        "different" => leaf("ne", v()),
        "contains" => leaf("contains", v()),
        "notcontains" => json!({ "not": leaf("contains", v()) }),
        "startswith" => leaf("starts_with", v()),
        "notstatwith" => json!({ "not": leaf("starts_with", v()) }),
        "endswith" => leaf("ends_with", v()),
        "notendwith" => json!({ "not": leaf("ends_with", v()) }),
        "regexp" => leaf("matches", format!("^(?:{compare})$").into()),
        "inlist" => leaf("in", list(compare).into()),
        "notinlist" => json!({ "not": leaf("in", list(compare).into()) }),
        "equal" => leaf("eq", v()),
        other => return Err(format!("the test \"{other}\" has no counterpart.")),
    })
}

/// The test of a yes/no value.
fn boolean_test(c: &Ctx<'_, '_>) -> Value {
    let want = c.trimmed("successbooleancondition") != Some("false");
    leaf("eq", want.into())
}

/// The test of a number or date value (`ty` `number` or `timestamp`).
fn number_test(c: &Ctx<'_, '_>, compare: &str, ty: &str) -> Result<Value, String> {
    let typed = |t: &str| -> Value {
        if ty == "number"
            && let Ok(n) = t.trim().parse::<f64>()
            && n.is_finite()
        {
            return n.into();
        }
        t.trim().into()
    };
    let op = match c.trimmed("successnumbercondition").unwrap_or("equal") {
        "equal" => "eq",
        "different" => "ne",
        "smaller" => "lt",
        "smallequal" => "le",
        "greater" => "gt",
        "greaterequal" => "ge",
        "between" => {
            let min = c.text("minvalue").map(vars::rewrite).unwrap_or_default();
            let max = c.text("maxvalue").map(vars::rewrite).unwrap_or_default();
            if min.trim().is_empty() || max.trim().is_empty() {
                return Err("its range has no lower or upper end.".to_owned());
            }
            return Ok(json!({ "all": [leaf("ge", typed(&min)), leaf("le", typed(&max))] }));
        }
        "inlist" => {
            let l: Vec<Value> = list(compare).iter().map(|p| typed(p)).collect();
            return Ok(leaf("in", l.into()));
        }
        "notinlist" => {
            let l: Vec<Value> = list(compare).iter().map(|p| typed(p)).collect();
            return Ok(json!({ "not": leaf("in", l.into()) }));
        }
        other => return Err(format!("the test \"{other}\" has no counterpart.")),
    };
    if compare.trim().is_empty() {
        return Err("it compares with an empty value.".to_owned());
    }
    Ok(leaf(op, typed(compare)))
}

#[cfg(test)]
#[path = "checks_tests.rs"]
mod tests;
