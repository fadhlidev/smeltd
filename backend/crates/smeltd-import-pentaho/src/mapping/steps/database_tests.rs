//! Unit tests of the database node converters.

use serde_json::json;

use super::*;

/// What a converter left in its context: config, finding messages and
/// the reason it gave up. `body` sits in a step inside a pipeline that
/// declares a PostgreSQL connection `pg`, a SQL Server one `ms`, a MySQL
/// one `my` and an unknown one `ora`.
fn run(f: fn(&mut Ctx<'_, '_>), body: &str) -> (Value, Vec<String>, Option<String>) {
    let text = format!(
        "<transformation>\
         <connection><name>pg</name><type>POSTGRESQL</type></connection>\
         <connection><name>ms</name><type>MSSQLNATIVE</type></connection>\
         <connection><name>my</name><type>MYSQL</type></connection>\
         <connection><name>ora</name><type>ORACLE</type></connection>\
         <step>{body}</step></transformation>"
    );
    let doc = crate::xml::parse("t", &text).expect("xml");
    let step = xml::child(doc.root_element(), "step").expect("step");
    let mut c = Ctx::new(step);
    f(&mut c);
    (
        serde_json::to_value(&c.config).expect("json"),
        c.findings.into_iter().map(|f| f.message).collect(),
        c.abandoned,
    )
}

/// Asserts that `f` gives up on `body` with a reason containing `why`.
fn gives_up(f: fn(&mut Ctx<'_, '_>), body: &str, why: &str) {
    let (_, _, gone) = run(f, body);
    let gone = gone.unwrap_or_else(|| panic!("no give-up for {body}"));
    assert!(gone.contains(why), "{why}: {gone}");
}

/// Every converter needs a connection.
#[test]
fn needs_connection() {
    for f in [
        table_input,
        table_output,
        database_lookup,
        update,
        upsert,
        delete,
        execute_sql_script,
    ] {
        gives_up(f, "<sql>x</sql>", "no database connection");
    }
}

/// Table input: query kept literal unless variables are filled in.
#[test]
fn table_input_query() {
    let (cfg, found, gone) = run(
        table_input,
        "<connection>Shop.DB</connection><sql>SELECT '${x}'</sql><limit>10</limit>",
    );
    assert_eq!(gone, None);
    assert_eq!(
        cfg,
        json!({ "connection": "shop_db", "sql": "SELECT '$${x}'" })
    );
    assert_eq!(found.len(), 2, "{found:?}");
    let (cfg, found, _) = run(
        table_input,
        "<connection>pg</connection><sql>SELECT ${T}</sql><limit>0</limit><variables_active>Y</variables_active>",
    );
    assert_eq!(cfg["sql"], "SELECT ${T}");
    assert!(found.is_empty());
    gives_up(
        table_input,
        "<connection>pg</connection><sql>x</sql><lookup>s</lookup>",
        "filled from incoming",
    );
    gives_up(
        table_input,
        "<connection>pg</connection><sql>x</sql><execute_each_row>Y</execute_each_row>",
        "filled from incoming",
    );
    gives_up(
        table_input,
        "<connection>pg</connection><sql> </sql>",
        "no query",
    );
}

/// Table output: table, schema, truncation, field list and dropped flags.
#[test]
fn table_output_settings() {
    let (cfg, found, gone) = run(
        table_output,
        "<connection>pg</connection><schema>s</schema><table>${T}</table><truncate>Y</truncate>\
         <specify_fields>Y</specify_fields><fields>\
         <field><column_name>amount</column_name><stream_name>total</stream_name></field>\
         <field><column_name>id</column_name><stream_name>id</stream_name></field>\
         <field><column_name>c</column_name></field><field/></fields>\
         <return_keys>Y</return_keys><ignore_errors>Y</ignore_errors>",
    );
    assert_eq!(gone, None);
    assert_eq!(
        cfg,
        json!({
            "connection": "pg", "schema": "s", "table": "${T}", "truncate": true,
            "fields": [{ "name": "total", "column": "amount" }, { "name": "id" }, { "name": "c" }],
        })
    );
    assert_eq!(found.len(), 2);
    let (cfg, _, _) = run(
        table_output,
        "<connection>pg</connection><table>t</table><specify_fields>Y</specify_fields><fields/>",
    );
    assert_eq!(cfg, json!({ "connection": "pg", "table": "t" }));
    gives_up(
        table_output,
        "<connection>pg</connection><tablename_in_field>Y</tablename_in_field>",
        "comes from a field",
    );
    gives_up(table_output, "<connection>pg</connection>", "no table");
}

/// Shared lookup block of the keyed tests.
const LOOKUP: &str = "<lookup><schema>s</schema><table>t</table>\
     <key><name>cid</name><field>id</field><condition>=</condition></key>\
     <key><field>x</field></key>\
     <value><name>id</name><rename>cid</rename><update>N</update></value>\
     <value><name>nm</name><rename>name</rename><update>Y</update></value>\
     <value><name>seg</name><update>N</update></value><value/></lookup>";

/// Database lookup: keys, values, missing and multiple rows.
#[test]
fn lookup_settings() {
    let body = "<connection>pg</connection><lookup><table>t</table><orderby>a</orderby>\
         <fail_on_multiple>Y</fail_on_multiple><eat_row_on_failure>Y</eat_row_on_failure>\
         <key><name>cid</name><field>id</field><condition>=</condition></key>\
         <value><name>nm</name><rename>name</rename><default>x</default></value>\
         <value><name>seg</name><rename>seg</rename></value><value/></lookup>";
    let (cfg, found, gone) = run(database_lookup, body);
    assert_eq!(gone, None);
    assert_eq!(
        cfg,
        json!({
            "connection": "pg", "table": "t",
            "keys": [{ "name": "cid", "column": "id" }],
            "values": [{ "column": "nm", "name": "name" }, { "column": "seg" }],
            "missing": "drop", "multiple": "fail",
        })
    );
    assert_eq!(found.len(), 2, "{found:?}");
    gives_up(
        database_lookup,
        "<connection>pg</connection><lookup><table>t</table>\
         <key><name>a</name><field>a</field></key></lookup>",
        "adds no fields",
    );
    gives_up(
        database_lookup,
        "<connection>pg</connection><lookup><table>t</table>\
         <key><name>a</name><field>a</field><condition>&lt;</condition></key></lookup>",
        "compared with \"<\"",
    );
    gives_up(
        database_lookup,
        "<connection>pg</connection><lookup><table>t</table></lookup>",
        "no key fields",
    );
    gives_up(database_lookup, "<connection>pg</connection>", "no table");
}

/// Update: key columns left out of the fields; missing keys fail unless
/// ignored.
#[test]
fn update_settings() {
    let (cfg, found, gone) = run(
        update,
        &format!("<connection>pg</connection>{LOOKUP}<ignore_flag_field>f</ignore_flag_field>"),
    );
    assert_eq!(gone, None);
    assert_eq!(
        cfg,
        json!({
            "connection": "pg", "schema": "s", "table": "t",
            "keys": [{ "name": "cid", "column": "id" }],
            "fields": [{ "name": "name", "column": "nm" }, { "name": "seg" }],
            "missing": "fail",
        })
    );
    assert_eq!(found.len(), 1);
    let (cfg, _, _) = run(
        update,
        &format!("<connection>pg</connection>{LOOKUP}<error_ignored>Y</error_ignored>"),
    );
    assert!(cfg.get("missing").is_none());
    gives_up(
        update,
        "<connection>pg</connection><lookup><table>t</table>\
         <key><name>a</name><field>a</field></key><value><name>a</name></value></lookup>",
        "updates no column",
    );
}

/// Upsert: insert-only columns reported, bypassed updates kept.
#[test]
fn upsert_settings() {
    let (cfg, found, gone) = run(upsert, &format!("<connection>pg</connection>{LOOKUP}"));
    assert_eq!(gone, None);
    assert_eq!(
        cfg,
        json!({
            "connection": "pg", "schema": "s", "table": "t",
            "keys": [{ "name": "cid", "column": "id" }],
            "fields": [{ "name": "name", "column": "nm" }, { "name": "seg" }],
        })
    );
    assert_eq!(found.len(), 1);
    let (cfg, found, _) = run(
        upsert,
        &format!("<connection>pg</connection>{LOOKUP}<update_bypassed>Y</update_bypassed>"),
    );
    assert_eq!(cfg["update"], false);
    assert!(found.is_empty());
    gives_up(
        upsert,
        "<connection>pg</connection><lookup><table>t</table>\
         <key><name>a</name><field>a</field></key></lookup>",
        "only key columns",
    );
}

/// Delete: table and keys only.
#[test]
fn delete_settings() {
    let (cfg, found, gone) = run(delete, &format!("<connection>pg</connection>{LOOKUP}"));
    assert_eq!(gone, None);
    assert_eq!(
        cfg,
        json!({
            "connection": "pg", "schema": "s", "table": "t",
            "keys": [{ "name": "cid", "column": "id" }],
        })
    );
    assert!(found.is_empty());
}

/// SQL scripts: once, per record with marks per database, pasted values.
#[test]
fn sql_script() {
    let (cfg, found, gone) = run(
        execute_sql_script,
        "<connection>pg</connection><sql>DELETE FROM t</sql><read_field>r</read_field>",
    );
    assert_eq!(gone, None);
    assert_eq!(cfg, json!({ "connection": "pg", "sql": "DELETE FROM t" }));
    assert_eq!(found.len(), 1);
    let each = |conn: &str| {
        run(
            execute_sql_script,
            &format!(
                "<connection>{conn}</connection><execute_each_row>Y</execute_each_row>\
                 <set_params>Y</set_params><replace_variables>Y</replace_variables>\
                 <sql>UPDATE t SET a = ? WHERE b = ? AND c = '?' -- ?\n AND d = ${{V}}</sql>\
                 <arguments><argument><name>x</name></argument><argument><name>y</name></argument></arguments>"
            ),
        )
    };
    let (cfg, found, _) = each("pg");
    assert_eq!(
        cfg,
        json!({
            "connection": "pg", "each_record": true,
            "params": [{ "name": "x" }, { "name": "y" }],
            "sql": "UPDATE t SET a = $1 WHERE b = $2 AND c = '?' -- ?\n AND d = ${V}",
        })
    );
    assert!(found.is_empty());
    let (cfg, _, _) = each("ms");
    assert_eq!(
        cfg["sql"],
        "UPDATE t SET a = @P1 WHERE b = @P2 AND c = '?' -- ?\n AND d = ${V}"
    );
    let (cfg, found, _) = each("my");
    assert!(
        cfg["sql"]
            .as_str()
            .is_some_and(|s| s.starts_with("UPDATE t SET a = ? WHERE"))
    );
    assert!(found.is_empty());
    let (_, found, _) = each("ora");
    assert_eq!(found.len(), 1);
    let (cfg, _, _) = run(
        execute_sql_script,
        "<connection>pg</connection><execute_each_row>Y</execute_each_row><sql>x</sql>",
    );
    assert_eq!(
        cfg,
        json!({ "connection": "pg", "sql": "x", "each_record": true })
    );
    gives_up(
        execute_sql_script,
        "<connection>pg</connection><execute_each_row>Y</execute_each_row><sql>x ?</sql>\
         <arguments><argument><name>x</name></argument></arguments>",
        "pastes field values",
    );
    gives_up(execute_sql_script, "<connection>pg</connection>", "no SQL");
}

/// Marks skip quoted text and line comments, even unclosed ones.
#[test]
fn replaces_marks() {
    let m = |s: &str| marks(s, |n| format!("${n}"));
    assert_eq!(m("? \"?\" ? -- ?\n?"), "$1 \"?\" $2 -- ?\n$3");
    assert_eq!(m("a - ? 'x"), "a - $1 'x");
    assert_eq!(m("-- ?"), "-- ?");
    assert_eq!(m(""), "");
}
