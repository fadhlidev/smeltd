//! End-to-end runs of the database nodes through the real executor,
//! against the PostgreSQL test container.

use tokio_util::sync::CancellationToken;

use super::e2e_tests::counts;
use super::postgres::testdb;
use crate::report::{RunReport, RunStatus, StepStatus};
use crate::secrets::Secrets;
use crate::{Registry, RunContext};

/// Runs a pipeline of `nodes:` and `links:` with the test server's
/// password stored as the secret `PG`.
async fn run(nodes: &str, links: &str) -> RunReport {
    let src =
        format!("apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: {nodes}\nlinks: {links}\n");
    let registry = Registry::builtin();
    let def = registry.load(&src).expect("valid fixture");
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_secrets(Secrets::new(
            [("SMELTD_SECRET_PG".to_owned(), testdb::password().to_owned())],
            None,
        ));
    crate::run_with(&registry, &def, &ctx, &CancellationToken::new())
        .await
        .expect("run")
}

/// The `table_input` node of a pipeline reading `sql`, its password given
/// as a secret.
fn table_input(sql: &str) -> String {
    let (host, port) = testdb::address();
    format!(
        "{{ id: db, type: table_input, host: '{host}', port: {port}, database: smeltd, user: smeltd, password: '${{secret:PG}}', sslmode: disable, sql: \"{sql}\" }}"
    )
}

/// The `table_output` node of a pipeline writing to `table` with the
/// extra config `extra` (YAML flow keys, may be empty).
fn table_output(table: &str, extra: &str) -> String {
    let (host, port) = testdb::address();
    format!(
        "{{ id: out, type: table_output, host: '{host}', port: {port}, database: smeltd, user: smeltd, password: '${{secret:PG}}', sslmode: disable, table: {table}{extra} }}"
    )
}

/// Seeded rows flow from `table_input` through a filter; every record
/// lands on exactly one port.
#[tokio::test]
async fn table_input_feeds_a_filter() {
    testdb::seed(
        "DROP TABLE IF EXISTS e2e_orders;
         CREATE TABLE e2e_orders (id int4, total numeric(10, 2));
         INSERT INTO e2e_orders SELECT g, g * 1.5 FROM generate_series(1, 10000) g;",
    )
    .await;
    let r = run(
        &format!(
            "[{}, {{ id: big, type: filter_records, condition: {{ field: id, op: gt, value: 2500 }} }},
              {{ id: yes, type: dummy }}, {{ id: no, type: dummy }}]",
            table_input("SELECT id, total FROM e2e_orders")
        ),
        "[{ from: db, to: big }, { from: big, to: yes, port: \"true\" },
          { from: big, to: no, port: \"false\" }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(
        counts(&r),
        [
            ("db", StepStatus::Succeeded, 0, 10000),
            ("big", StepStatus::Succeeded, 10000, 10000),
            ("yes", StepStatus::Succeeded, 7500, 0),
            ("no", StepStatus::Succeeded, 2500, 0),
        ]
    );
}

/// A failing query fails the run at the node, and the report never quotes
/// the password.
#[tokio::test]
async fn table_input_failure_hides_the_password() {
    let r = run(
        &format!("[{}]", table_input("SELECT * FROM no_such_table")),
        "[]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Failed);
    assert_eq!(r.steps[0].status, StepStatus::Failed);
    let e = r.first_error().expect("error");
    assert_eq!(e.summary, "The query failed.");
    let text = format!("{r:?}");
    assert!(!text.contains(testdb::password()), "{text}");
}

/// Rows copied from one table to another through the engine: every record
/// is written once, in one transaction, and sent on.
#[tokio::test]
async fn table_output_copies_a_table() {
    testdb::seed(
        "DROP TABLE IF EXISTS e2e_src; DROP TABLE IF EXISTS e2e_dst;
         CREATE TABLE e2e_src (id int4, total numeric(10, 2));
         INSERT INTO e2e_src SELECT g, g * 1.5 FROM generate_series(1, 10000) g;
         CREATE TABLE e2e_dst (id int4, total numeric(10, 2), note text DEFAULT 'n');
         INSERT INTO e2e_dst VALUES (-1, 0, 'old');",
    )
    .await;
    let r = run(
        &format!(
            "[{}, {}, {{ id: end, type: dummy }}]",
            table_input("SELECT id, total FROM e2e_src"),
            table_output("e2e_dst", ", truncate: true")
        ),
        "[{ from: db, to: out }, { from: out, to: end }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(
        counts(&r),
        [
            ("db", StepStatus::Succeeded, 0, 10000),
            ("out", StepStatus::Succeeded, 10000, 10000),
            ("end", StepStatus::Succeeded, 10000, 0),
        ]
    );
    assert_eq!(
        testdb::texts(
            "SELECT concat_ws('|', count(*), sum(total), min(note), count(DISTINCT id)) FROM e2e_dst"
        )
        .await,
        ["10000|75007500.00|n|10000"]
    );
}

/// A failing write fails the run and leaves the table as it was, and the
/// report never quotes the password.
#[tokio::test]
async fn table_output_failure_leaves_the_table() {
    testdb::seed(
        "DROP TABLE IF EXISTS e2e_keyed;
         CREATE TABLE e2e_keyed (id int4 PRIMARY KEY);
         INSERT INTO e2e_keyed VALUES (7);",
    )
    .await;
    let r = run(
        &format!(
            "[{}, {}]",
            table_input("SELECT g % 5 AS id FROM generate_series(1, 10) g"),
            table_output("e2e_keyed", ", truncate: true")
        ),
        "[{ from: db, to: out }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Failed);
    let e = r.first_error().expect("error");
    assert_eq!(e.summary, "Writing to table \"e2e_keyed\" failed.");
    assert!(!format!("{r:?}").contains(testdb::password()));
    assert_eq!(testdb::texts("SELECT id::text FROM e2e_keyed").await, ["7"]);
}
