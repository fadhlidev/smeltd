//! Unit tests of the checking task converters.

use super::*;
use crate::report::Code;

/// Runs `f` on an entry holding `body` in a document that declares the
/// connection `db`; returns config, finding codes and the give-up reason.
fn run(f: fn(&mut Ctx<'_, '_>), body: &str) -> (Value, Vec<Code>, Option<String>) {
    let text = format!(
        "<job><connection><name>db</name><type>POSTGRESQL</type></connection>\
         <entry>{body}</entry></job>"
    );
    let doc = crate::xml::parse("t", &text).expect("xml");
    let entry = doc
        .root_element()
        .children()
        .find(|n| n.has_tag_name("entry"))
        .expect("entry");
    let mut c = Ctx::new(entry);
    f(&mut c);
    (
        serde_json::to_value(&c.config).expect("json"),
        c.findings.iter().map(|f| f.code).collect(),
        c.abandoned.clone(),
    )
}

/// One file, many files, and none.
#[test]
fn files() {
    assert_eq!(
        run(file_exists, "<filename>in/%%D%%.csv</filename>").0,
        json!({ "file": "in/${D}.csv" })
    );
    assert!(run(file_exists, "").2.is_some());
    assert_eq!(
        run(
            files_exist,
            "<fields><field><name>a</name></field><field><name> </name></field>\
             <field><name>${B}</name></field></fields>"
        )
        .0,
        json!({ "files": ["a", "${B}"] })
    );
    assert!(run(files_exist, "<fields/>").2.is_some());
}

/// Table checks: schema optional; no table or connection gives up;
/// undeclared connections are reported.
#[test]
fn tables() {
    assert_eq!(
        run(
            table_exists,
            "<connection>db</connection><schemaname>s</schemaname><tablename>t</tablename>"
        )
        .0,
        json!({ "connection": "db", "schema": "s", "table": "t" })
    );
    assert!(run(table_exists, "<connection>db</connection>").2.is_some());
    assert!(run(table_exists, "<tablename>t</tablename>").2.is_some());
    let (_, found, _) = run(
        table_exists,
        "<connection>other</connection><tablename>t</tablename>",
    );
    assert_eq!(found, [Code::UnresolvedReference]);
}

/// Row-count tests: every operator, the default, limits and custom SQL.
#[test]
fn row_counts() {
    let base = "<connection>db</connection><tablename>t</tablename>";
    let cond = |extra: &str| {
        run(evaluate_records_number, &format!("{base}{extra}")).0["condition"].clone()
    };
    assert_eq!(
        cond("<success_condition>rows_count_greater</success_condition>"),
        Value::Null
    );
    assert_eq!(
        cond("<limit>3</limit>"),
        json!({ "field": "rows", "op": "eq", "value": 3 })
    );
    for (code, op) in [
        ("rows_count_different", "ne"),
        ("rows_count_smaller", "lt"),
        ("rows_count_smaller_equal", "le"),
        ("rows_count_greater", "gt"),
        ("rows_count_greater_equal", "ge"),
        ("rows_count_equal", "eq"),
        ("weird", "eq"),
    ] {
        assert_eq!(
            cond(&format!(
                "<limit>1</limit><success_condition>{code}</success_condition>"
            ))["op"],
            op
        );
    }
    assert_eq!(cond("<limit>%%N%%</limit>")["value"], "${N}");
    assert!(
        run(evaluate_records_number, &format!("{base}<limit>x</limit>"))
            .2
            .is_some()
    );
    let (cfg, found, _) = run(
        evaluate_records_number,
        "<connection>db</connection><schemaname>s</schemaname><tablename>t</tablename>\
         <add_rows_result>Y</add_rows_result><clear_result_rows>Y</clear_result_rows>",
    );
    assert_eq!(cfg["schema"], "s");
    assert_eq!(found, [Code::DroppedSetting, Code::DroppedSetting]);
    let (cfg, _, _) = run(
        evaluate_records_number,
        "<connection>db</connection><is_custom_sql>Y</is_custom_sql>\
         <is_usevars>Y</is_usevars><custom_sql>select ${X}</custom_sql>",
    );
    assert_eq!(cfg["sql"], "select ${X}");
    assert!(cfg.get("table").is_none());
    let (cfg, _, _) = run(
        evaluate_records_number,
        "<connection>db</connection><is_custom_sql>Y</is_custom_sql><custom_sql>select ${X}</custom_sql>",
    );
    assert_eq!(cfg["sql"], "select $${X}");
    assert!(
        run(
            evaluate_records_number,
            "<connection>db</connection><is_custom_sql>Y</is_custom_sql>"
        )
        .2
        .is_some()
    );
    assert!(
        run(evaluate_records_number, "<connection>db</connection>")
            .2
            .is_some()
    );
    assert!(run(evaluate_records_number, "").2.is_some());
}

/// Connection lists: deduplicated, waits reported, empty gives up.
#[test]
fn connection_checks() {
    let (cfg, found, _) = run(
        check_connections,
        "<connections><connection><name>db</name><waitfor>0</waitfor></connection>\
         <connection><name>db</name><waitfor>5</waitfor></connection>\
         <connection><waitfor>1</waitfor></connection></connections>",
    );
    assert_eq!(cfg, json!({ "connections": ["db"] }));
    assert_eq!(found, [Code::DroppedSetting]);
    assert!(run(check_connections, "").2.is_some());
}

/// SQL scripts: inline text, file, one-statement mode and failures.
#[test]
fn sql_scripts() {
    let (cfg, found, _) = run(
        sql_task,
        "<connection>db</connection><sql>delete from ${T}</sql>\
         <useVariableSubstitution>T</useVariableSubstitution><sendOneStatement>T</sendOneStatement>",
    );
    assert_eq!(
        cfg,
        json!({ "connection": "db", "sql": "delete from ${T}" })
    );
    assert_eq!(found, [Code::ChangedSetting]);
    assert_eq!(
        run(
            sql_task,
            "<connection>db</connection><sqlfromfile>T</sqlfromfile><sqlfilename>a.sql</sqlfilename>"
        )
        .0,
        json!({ "connection": "db", "file": "a.sql" })
    );
    assert!(
        run(
            sql_task,
            "<connection>db</connection><sqlfromfile>T</sqlfromfile>"
        )
        .2
        .is_some()
    );
    assert!(run(sql_task, "<connection>db</connection>").2.is_some());
    assert!(run(sql_task, "<sql>x</sql>").2.is_some());
}

/// Runs `simple_evaluation` on a variable test.
fn eval(body: &str) -> (Value, Vec<Code>, Option<String>) {
    run(
        simple_evaluation,
        &format!("<valuetype>variable</valuetype><variablename>${{V}}</variablename>{body}"),
    )
}

/// Text tests, each operator.
#[test]
fn text_tests() {
    let c = |code: &str| {
        eval(&format!(
            "<comparevalue>a, b</comparevalue><successcondition>{code}</successcondition>"
        ))
        .0["condition"]
            .clone()
    };
    assert_eq!(
        c("equal"),
        json!({ "field": "value", "op": "eq", "value": "a, b" })
    );
    assert_eq!(c("different")["op"], "ne");
    assert_eq!(c("contains")["op"], "contains");
    assert_eq!(c("notcontains")["not"]["op"], "contains");
    assert_eq!(c("startswith")["op"], "starts_with");
    assert_eq!(c("notstatwith")["not"]["op"], "starts_with");
    assert_eq!(c("endswith")["op"], "ends_with");
    assert_eq!(c("notendwith")["not"]["op"], "ends_with");
    assert_eq!(c("regexp")["value"], "^(?:a, b)$");
    assert_eq!(c("inlist")["value"], json!(["a", "b"]));
    assert_eq!(c("notinlist")["not"]["value"], json!(["a", "b"]));
    let (cfg, _, _) = eval("");
    assert_eq!(
        cfg,
        json!({
            "variables": [{ "name": "value", "variable": "V" }],
            "condition": { "field": "value", "op": "eq", "value": "" },
        })
    );
    assert!(eval("<successcondition>odd</successcondition>").2.is_some());
}

/// Number, date and boolean tests.
#[test]
fn typed_tests() {
    let n = |body: &str| eval(&format!("<fieldtype>number</fieldtype>{body}"));
    let (cfg, _, _) = n(
        "<comparevalue>2.5</comparevalue><successnumbercondition>greater</successnumbercondition>",
    );
    assert_eq!(cfg["variables"][0]["type"], "number");
    assert_eq!(
        cfg["condition"],
        json!({ "field": "value", "op": "gt", "value": 2.5 })
    );
    for (code, op) in [
        ("equal", "eq"),
        ("different", "ne"),
        ("smaller", "lt"),
        ("smallequal", "le"),
        ("greaterequal", "ge"),
    ] {
        let (cfg, _, _) = n(&format!(
            "<comparevalue>1</comparevalue><successnumbercondition>{code}</successnumbercondition>"
        ));
        assert_eq!(cfg["condition"]["op"], op);
    }
    let (cfg, _, _) = n(
        "<minvalue>1</minvalue><maxvalue>${M}</maxvalue><successnumbercondition>between</successnumbercondition>",
    );
    assert_eq!(
        cfg["condition"],
        json!({ "all": [
            { "field": "value", "op": "ge", "value": 1.0 },
            { "field": "value", "op": "le", "value": "${M}" },
        ]})
    );
    assert!(
        n("<minvalue>1</minvalue><successnumbercondition>between</successnumbercondition>")
            .2
            .is_some()
    );
    let (cfg, _, _) = n(
        "<comparevalue>1,x</comparevalue><successnumbercondition>inlist</successnumbercondition>",
    );
    assert_eq!(cfg["condition"]["value"], json!([1.0, "x"]));
    let (cfg, _, _) = n(
        "<comparevalue>1</comparevalue><successnumbercondition>notinlist</successnumbercondition>",
    );
    assert_eq!(cfg["condition"]["not"]["value"], json!([1.0]));
    assert!(
        n("<successnumbercondition>equal</successnumbercondition>")
            .2
            .is_some()
    );
    assert!(
        n("<comparevalue>1</comparevalue><successnumbercondition>odd</successnumbercondition>")
            .2
            .is_some()
    );

    let (cfg, found, _) = eval(
        "<fieldtype>datetime</fieldtype><mask>yyyy-MM-dd</mask><comparevalue>2024-01-02</comparevalue>\
         <successnumbercondition>smaller</successnumbercondition>",
    );
    assert!(found.is_empty());
    assert_eq!(cfg["variables"][0]["type"], "timestamp");
    assert_eq!(cfg["variables"][0]["format"], json!({ "mask": "%Y-%m-%d" }));
    assert_eq!(cfg["condition"]["format"], json!({ "mask": "%Y-%m-%d" }));
    assert_eq!(cfg["condition"]["value"], "2024-01-02");
    let (cfg, _, _) = eval(
        "<fieldtype>datetime</fieldtype><mask>yyyy</mask><minvalue>1</minvalue><maxvalue>2</maxvalue>\
         <successnumbercondition>between</successnumbercondition>",
    );
    assert_eq!(
        cfg["condition"]["all"][1]["format"],
        json!({ "mask": "%Y" })
    );
    let (cfg, _, _) = eval("<fieldtype>datetime</fieldtype><comparevalue>x</comparevalue>");
    assert!(cfg["variables"][0].get("format").is_none());

    let (cfg, _, _) = eval("<fieldtype>boolean</fieldtype>");
    assert_eq!(cfg["condition"]["value"], true);
    let (cfg, _, _) = eval(
        "<fieldtype>boolean</fieldtype><successbooleancondition>false</successbooleancondition>",
    );
    assert_eq!(cfg["condition"]["value"], false);
}

/// Set-or-not tests, field mode and bad variable names.
#[test]
fn evaluation_modes() {
    let (cfg, _, _) = run(
        simple_evaluation,
        "<variablename>V</variablename><successwhenvarset>Y</successwhenvarset>",
    );
    assert_eq!(
        cfg,
        json!({
            "variables": [{ "name": "value", "variable": "V" }],
            "condition": { "field": "value", "op": "is_not_null" },
        })
    );
    assert!(
        run(
            simple_evaluation,
            "<valuetype>field</valuetype><fieldname>f</fieldname>"
        )
        .2
        .is_some()
    );
    assert!(run(simple_evaluation, "").2.is_some());
    assert!(
        run(simple_evaluation, "<variablename>a${B}</variablename>")
            .2
            .is_some()
    );
    assert_eq!(variable_name("%%X%%").as_deref(), Some("X"));
    assert_eq!(variable_name("${}"), None);
    assert_eq!(variable_name("a b").as_deref(), Some("a_b"));
}
