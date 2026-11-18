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

/// A node of `ty` with id `id` changing `table` by key `id`, with the
/// extra config `extra` (YAML flow keys, may be empty).
fn keyed(id: &str, ty: &str, table: &str, extra: &str) -> String {
    let (host, port) = testdb::address();
    format!(
        "{{ id: {id}, type: {ty}, host: '{host}', port: {port}, database: smeltd, user: smeltd, password: '${{secret:PG}}', sslmode: disable, table: {table}, keys: [{{ name: id }}]{extra} }}"
    )
}

/// Fills table `out` with ids 4001..=6000 (name `old`, note `kept`),
/// then upserts ids 1..=5000 (name `new-<id>`) into it.
async fn upserted(out: &str) -> RunReport {
    testdb::seed(&format!(
        "DROP TABLE IF EXISTS {out};
         CREATE TABLE {out} (id int8 PRIMARY KEY, name text, note text DEFAULT 'n');
         INSERT INTO {out} SELECT g, 'old', 'kept' FROM generate_series(4001, 6000) g;"
    ))
    .await;
    run(
        &format!(
            "[{}, {}]",
            table_input("SELECT g AS id, 'new-' || g AS name FROM generate_series(1, 5000) g"),
            keyed("up", "upsert", out, "")
        ),
        "[{ from: db, to: up }]",
    )
    .await
}

/// Rows read from one table update and extend another in one run.
#[tokio::test]
async fn upsert_merges_a_table() {
    let r = upserted("e2e_kup").await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(
        testdb::texts(
            "SELECT concat_ws('|', count(*), count(*) FILTER (WHERE name LIKE 'new-%'), \
             count(*) FILTER (WHERE note = 'kept')) FROM e2e_kup"
        )
        .await,
        ["6000|5000|2000"]
    );
}

/// After an upsert, the odd ids are renamed and the even ones deleted,
/// each node in its own transaction.
#[tokio::test]
async fn update_and_delete_by_key() {
    let r = upserted("e2e_kchg").await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let r = run(
        &format!(
            "[{}, {}, {}, {}]",
            table_input("SELECT g AS id, 'odd' AS name FROM generate_series(1, 5000, 2) g"),
            keyed("upd", "update", "e2e_kchg", ", missing: fail"),
            table_input("SELECT id FROM e2e_kchg WHERE id % 2 = 0").replace("id: db", "id: evens"),
            keyed("del", "delete", "e2e_kchg", ""),
        ),
        "[{ from: db, to: upd }, { from: evens, to: del }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(
        testdb::texts(
            "SELECT concat_ws('|', count(*), count(*) FILTER (WHERE name = 'odd')) FROM e2e_kchg"
        )
        .await,
        ["3000|2500"]
    );
}

/// A key missing with `missing: fail` fails the run and changes nothing.
#[tokio::test]
async fn keyed_failure_changes_nothing() {
    testdb::seed(
        "DROP TABLE IF EXISTS e2e_kfail;
         CREATE TABLE e2e_kfail (id int8, name text);
         INSERT INTO e2e_kfail VALUES (1, 'a');",
    )
    .await;
    let r = run(
        &format!(
            "[{}, {}]",
            table_input("SELECT g AS id FROM generate_series(1, 3) g"),
            keyed("del", "delete", "e2e_kfail", ", missing: fail")
        ),
        "[{ from: db, to: del }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Failed);
    let e = r.first_error().expect("error");
    assert!(
        e.summary.starts_with("2 keys match no row"),
        "{}",
        e.summary
    );
    assert_eq!(testdb::texts("SELECT name FROM e2e_kfail").await, ["a"]);
}

/// Generated ids look up their names in a table batch by batch; ids the
/// table lacks go down the error link.
#[tokio::test]
async fn database_lookup_enriches_records() {
    testdb::seed(
        "DROP TABLE IF EXISTS e2e_names;
         CREATE TABLE e2e_names (id int4 PRIMARY KEY, name text);
         INSERT INTO e2e_names SELECT g, 'n' || g FROM generate_series(1, 15000) g;",
    )
    .await;
    let (host, port) = testdb::address();
    let r = run(
        &format!(
            "[{}, {{ id: look, type: database_lookup, host: '{host}', port: {port}, database: smeltd, user: smeltd, password: '${{secret:PG}}', sslmode: disable, table: e2e_names, keys: [{{ name: id }}], values: [{{ column: name }}], missing: reject }},
              {{ id: named, type: dummy }}, {{ id: lost, type: dummy }}]",
            table_input("SELECT g AS id FROM generate_series(1, 20000) g")
        ),
        "[{ from: db, to: look }, { from: look, to: named }, { from: look, to: lost, kind: error }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert!(
        c.contains(&("named", StepStatus::Succeeded, 15000, 0)),
        "{c:?}"
    );
    assert!(
        c.contains(&("lost", StepStatus::Succeeded, 5000, 0)),
        "{c:?}"
    );
}

/// `execute_sql_script` runs a setup script once, then archives every
/// incoming record by key in one transaction; records pass on. The setup
/// node has no links and runs alongside the archive, so it touches a row the
/// archive never does: the outcome holds in either order.
#[tokio::test]
async fn execute_sql_script_runs_per_record() {
    testdb::seed(
        "DROP TABLE IF EXISTS e2e_archive;
         CREATE TABLE e2e_archive (id int4 PRIMARY KEY, archived bool NOT NULL DEFAULT false);
         INSERT INTO e2e_archive (id) SELECT g FROM generate_series(1, 3000) g;",
    )
    .await;
    let (host, port) = testdb::address();
    let login = format!(
        "host: '{host}', port: {port}, database: smeltd, user: smeltd, password: '${{secret:PG}}', sslmode: disable"
    );
    let r = run(
        &format!(
            "[{}, {{ id: setup, type: execute_sql_script, {login}, sql: 'UPDATE e2e_archive SET archived = true WHERE id = 3000' }},
              {{ id: archive, type: execute_sql_script, {login}, each_record: true, sql: 'UPDATE e2e_archive SET archived = true WHERE id = $1', params: [{{ name: id }}] }},
              {{ id: done, type: dummy }}]",
            table_input("SELECT g AS id FROM generate_series(1, 2000) g")
        ),
        "[{ from: db, to: archive }, { from: archive, to: done }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert!(
        c.contains(&("done", StepStatus::Succeeded, 2000, 0)),
        "{c:?}"
    );
    assert_eq!(
        testdb::texts("SELECT count(*)::text FROM e2e_archive WHERE archived").await,
        ["2001"]
    );
}
