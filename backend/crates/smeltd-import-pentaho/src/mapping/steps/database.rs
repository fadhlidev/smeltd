//! Converters of the database nodes: `table_input`, `table_output`,
//! `database_lookup`, `update`, `upsert`, `delete` and
//! `execute_sql_script`. Each references its connection file by name;
//! the files themselves come from [`crate::connections`].

use roxmltree::Node;
use serde_json::{Map, Value};

use crate::connections;
use crate::convert::{Ctx, Finding};
use crate::report::{Code, Level};
use crate::{vars, xml};

/// Sets `connection` to the file name of the step's connection and returns
/// the Smeltd database type when the connection converts. Gives up (and
/// returns `Err`) when the step names no connection.
pub(super) fn connection(c: &mut Ctx<'_, '_>) -> Result<Option<&'static str>, ()> {
    let Some(name) = c.trimmed("connection") else {
        c.give_up("it names no database connection.");
        return Err(());
    };
    let (file, driver) = reference(c, name);
    c.set("connection", file);
    Ok(driver)
}

/// File name of the connection `name` and its Smeltd database type when it
/// converts. A connection the document doesn't declare is reported.
pub(super) fn reference(c: &mut Ctx<'_, '_>, name: &str) -> (String, Option<&'static str>) {
    let file = connections::file_name(name);
    let declared = connections::declared(c.node, name);
    if declared.is_none() {
        c.findings.push(Finding {
            level: Level::Warning,
            code: Code::UnresolvedReference,
            message: format!(
                "Connection \"{name}\" is not declared in this file; write connections/{file}.yaml."
            ),
            detail: None,
        });
    }
    let driver = declared
        .and_then(|d| xml::trimmed(d, "type"))
        .and_then(connections::driver);
    (file, driver)
}

/// The SQL text of `name`: references rewritten when the source fills in
/// variables (`replace`), else every `${` kept as literal text.
pub(super) fn sql(c: &Ctx<'_, '_>, name: &str, replace: bool) -> Option<String> {
    let raw = c.text(name).filter(|s| !s.trim().is_empty())?;
    Some(if replace {
        vars::rewrite(raw)
    } else {
        // `$${` keeps a `${` as text instead of a variable reference.
        raw.replace("${", "$${")
    })
}

/// Sets `schema` and `table` from `parent` (the step or its `<lookup>`).
/// Gives up (and returns `false`) without a table.
fn table(c: &mut Ctx<'_, '_>, parent: Option<Node<'_, '_>>) -> bool {
    let Some(table) = parent.and_then(|p| xml::trimmed(p, "table")) else {
        c.give_up("it names no table.");
        return false;
    };
    if let Some(s) = parent.and_then(|p| xml::trimmed(p, "schema")) {
        c.set("schema", vars::rewrite(s));
    }
    c.set("table", vars::rewrite(table));
    true
}

/// A `{ name, column }` entry, `column` left out when it is the name.
fn field_column(name: &str, column: &str) -> Value {
    let mut m = Map::new();
    m.insert("name".into(), name.into());
    if column != name {
        m.insert("column".into(), column.into());
    }
    Value::Object(m)
}

/// The key list of `<lookup>`: `{ name, column }` per `<key>`. Gives up
/// (and returns `None`) on no key or a comparison other than equality.
fn keys(c: &mut Ctx<'_, '_>, lookup: Option<Node<'_, '_>>) -> Option<(Vec<Value>, Vec<String>)> {
    let mut out = Vec::new();
    let mut columns = Vec::new();
    for k in lookup.into_iter().flat_map(|l| xml::children(l, "key")) {
        let (Some(name), Some(column)) = (xml::trimmed(k, "name"), xml::trimmed(k, "field")) else {
            continue;
        };
        let cond = xml::trimmed(k, "condition").unwrap_or("=");
        if cond != "=" {
            c.give_up(&format!(
                "key \"{name}\" is compared with \"{cond}\"; only equal keys are supported."
            ));
            return None;
        }
        out.push(field_column(name, column));
        columns.push(column.to_owned());
    }
    if out.is_empty() {
        c.give_up("it names no key fields.");
        return None;
    }
    Some((out, columns))
}

/// `table_input`: the connection and the query. A query filled from
/// incoming records gives up; a row limit is left out.
pub fn table_input(c: &mut Ctx<'_, '_>) {
    if connection(c).is_err() {
        return;
    }
    if c.trimmed("lookup").is_some() || c.flag("execute_each_row") {
        return c.give_up("its query is filled from incoming records.");
    }
    let Some(sql) = sql(c, "sql", c.flag("variables_active")) else {
        return c.give_up("it has no query.");
    };
    c.set("sql", sql);
    if c.trimmed("limit").is_some_and(|l| l != "0") {
        c.dropped(
            "limit",
            "every record the query returns is read; add a LIMIT to the query.",
        );
    }
}

/// `table_output`: the connection, the table, truncation and the field to
/// column list. A table named by a field gives up.
pub fn table_output(c: &mut Ctx<'_, '_>) {
    if connection(c).is_err() {
        return;
    }
    if c.flag("tablename_in_field") {
        return c.give_up("the table name comes from a field of each record.");
    }
    if !table(c, Some(c.node)) {
        return;
    }
    if c.flag("truncate") {
        c.set("truncate", true);
    }
    if c.flag("specify_fields") {
        let list: Vec<Value> = xml::child(c.node, "fields")
            .into_iter()
            .flat_map(|f| xml::children(f, "field"))
            .filter_map(|f| {
                let column = xml::trimmed(f, "column_name")?;
                let name = xml::trimmed(f, "stream_name").unwrap_or(column);
                Some(field_column(name, column))
            })
            .collect();
        if !list.is_empty() {
            c.set("fields", list);
        }
    }
    if c.flag("return_keys") {
        c.dropped(
            "return_keys",
            "generated keys are not added to the records.",
        );
    }
    if c.flag("ignore_errors") {
        c.dropped(
            "ignore_errors",
            "a record that can't be written goes down the error link or fails the run.",
        );
    }
}

/// `database_lookup`: the table, key pairs, the columns added and what
/// happens to records with no or several matching rows.
pub fn database_lookup(c: &mut Ctx<'_, '_>) {
    if connection(c).is_err() {
        return;
    }
    let lookup = xml::child(c.node, "lookup");
    if !table(c, lookup) {
        return;
    }
    let Some((keys, _)) = keys(c, lookup) else {
        return;
    };
    let mut values = Vec::new();
    let mut defaults = Vec::new();
    for v in lookup.into_iter().flat_map(|l| xml::children(l, "value")) {
        let Some(column) = xml::trimmed(v, "name") else {
            continue;
        };
        let mut m = Map::new();
        m.insert("column".into(), column.into());
        let name = match xml::trimmed(v, "rename") {
            Some(r) if r != column => {
                m.insert("name".into(), r.into());
                r
            }
            _ => column,
        };
        if xml::trimmed(v, "default").is_some() {
            defaults.push(name.to_owned());
        }
        values.push(Value::Object(m));
    }
    if values.is_empty() {
        return c.give_up("it adds no fields.");
    }
    c.set("keys", keys);
    c.set("values", values);
    let lookup_flag = |n: &str| lookup.is_some_and(|l| xml::flag(l, n));
    if lookup_flag("eat_row_on_failure") {
        c.set("missing", "drop");
    }
    if lookup_flag("fail_on_multiple") {
        c.set("multiple", "fail");
    }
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
    if lookup.and_then(|l| xml::trimmed(l, "orderby")).is_some() {
        c.changed(
            "orderby",
            "when several rows match, the one with the lowest values is taken",
            None,
        );
    }
}

/// `{ name, column }` of the `<value>` elements of `<lookup>`, leaving out
/// columns the keys already write. `wanted` picks the values kept.
fn value_fields(
    lookup: Option<Node<'_, '_>>,
    key_columns: &[String],
    wanted: fn(Node<'_, '_>) -> bool,
) -> Vec<Value> {
    lookup
        .into_iter()
        .flat_map(|l| xml::children(l, "value"))
        .filter(|v| wanted(*v))
        .filter_map(|v| {
            let column = xml::trimmed(v, "name")?;
            let name = xml::trimmed(v, "rename").unwrap_or(column);
            (!key_columns.iter().any(|k| k == column)).then(|| field_column(name, column))
        })
        .collect()
}

/// Every value counts.
fn any_value(_: Node<'_, '_>) -> bool {
    true
}

/// Connection, table and keys of a keyed writer; `None` after giving up.
fn keyed<'a, 'i>(c: &mut Ctx<'a, 'i>) -> Option<(Option<Node<'a, 'i>>, Vec<Value>, Vec<String>)> {
    connection(c).ok()?;
    let lookup = xml::child(c.node, "lookup");
    if !table(c, lookup) {
        return None;
    }
    let (keys, columns) = keys(c, lookup)?;
    Some((lookup, keys, columns))
}

/// `update`: table, keys and the columns set. A key matching no row fails
/// the run unless the source ignored it.
pub fn update(c: &mut Ctx<'_, '_>) {
    let Some((lookup, keys, columns)) = keyed(c) else {
        return;
    };
    let fields = value_fields(lookup, &columns, any_value);
    if fields.is_empty() {
        return c.give_up("it updates no column.");
    }
    c.set("keys", keys);
    c.set("fields", fields);
    if !c.flag("error_ignored") && !c.flag("skip_lookup") {
        c.set("missing", "fail");
    }
    if c.trimmed("ignore_flag_field").is_some() {
        c.dropped(
            "ignore_flag_field",
            "records are applied without an updated flag.",
        );
    }
}

/// `upsert`: table, keys and the columns written. Columns the source only
/// inserted are updated too.
pub fn upsert(c: &mut Ctx<'_, '_>) {
    let Some((lookup, keys, columns)) = keyed(c) else {
        return;
    };
    let fields = value_fields(lookup, &columns, any_value);
    if fields.is_empty() {
        return c.give_up("it writes only key columns.");
    }
    let updated = value_fields(lookup, &columns, |v| xml::flag(v, "update"));
    c.set("keys", keys);
    if c.flag("update_bypassed") {
        c.set("update", false);
    } else if updated.len() < fields.len() {
        c.changed(
            "update",
            "matched rows get every written column, also those the source only inserted",
            None,
        );
    }
    c.set("fields", fields);
}

/// `delete`: table and keys.
pub fn delete(c: &mut Ctx<'_, '_>) {
    let Some((_, keys, _)) = keyed(c) else {
        return;
    };
    c.set("keys", keys);
}

/// `execute_sql_script`: the script, once or per record, with bound
/// fields. `?` marks become the database's own marks; pasting field
/// values into the text gives up.
pub fn execute_sql_script(c: &mut Ctx<'_, '_>) {
    let Ok(driver) = connection(c) else {
        return;
    };
    let Some(mut sql) = sql(c, "sql", c.flag("replace_variables")) else {
        return c.give_up("it has no SQL.");
    };
    let each = c.flag("execute_each_row");
    let args: Vec<&str> = xml::child(c.node, "arguments")
        .into_iter()
        .flat_map(|a| xml::children(a, "argument"))
        .filter_map(|a| xml::trimmed(a, "name"))
        .collect();
    if each && !args.is_empty() {
        if !c.flag("set_params") {
            return c.give_up("it pastes field values into the SQL text.");
        }
        match driver {
            Some("postgres") => sql = marks(&sql, |n| format!("${n}")),
            Some("sqlserver") => sql = marks(&sql, |n| format!("@P{n}")),
            Some(_) => {}
            None => c.changed(
                "sql",
                "the parameter marks are kept as \"?\"; change them if the database uses others",
                None,
            ),
        }
        let params: Vec<Value> = args
            .iter()
            .map(|a| {
                let mut m = Map::new();
                m.insert("name".into(), (*a).into());
                Value::Object(m)
            })
            .collect();
        c.set("params", params);
    }
    c.set("sql", sql);
    if each {
        c.set("each_record", true);
    }
    for f in ["insert_field", "update_field", "delete_field", "read_field"] {
        if c.trimmed(f).is_some() {
            c.dropped(f, "statement counts are not added to the records.");
        }
    }
}

/// `sql` with each `?` outside quotes and comments replaced by
/// `mark(n)`, numbered from 1.
fn marks(sql: &str, mark: impl Fn(usize) -> String) -> String {
    let mut out = String::with_capacity(sql.len() + 8);
    let mut n = 0;
    let mut chars = sql.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '\'' | '"' => {
                out.push(ch);
                for c in chars.by_ref() {
                    out.push(c);
                    if c == ch {
                        break;
                    }
                }
            }
            '-' if chars.peek() == Some(&'-') => {
                out.push(ch);
                for c in chars.by_ref() {
                    out.push(c);
                    if c == '\n' {
                        break;
                    }
                }
            }
            '?' => {
                n += 1;
                out.push_str(&mark(n));
            }
            _ => out.push(ch),
        }
    }
    out
}

#[cfg(test)]
#[path = "database_tests.rs"]
mod tests;
