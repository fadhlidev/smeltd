//! Failure paths of `table_output` against a real PostgreSQL server:
//! rejected values, bindings that don't hold, and refused writes leaving
//! the table as it was.

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::{ArrayRef, BinaryArray, Float64Array, Int64Array, StringArray};
use serde_json::json;
use smeltd_spec::Movement;

use super::tests::{build, path, people, plain, table, target, write};
use crate::nodes::postgres::testdb;
use crate::nodes::testing::io;
use crate::pipeline::{ERROR_CODE, ERROR_FIELD, Output};

/// Values that don't fit their column go down the error link with
/// `bad_value`; the rest are written and sent on.
#[tokio::test]
async fn rejects_values_that_dont_fit() {
    table("to_bad", "small int2, f float4, u uuid, n int8").await;
    let input = plain(vec![
        (
            "small",
            Arc::new(Int64Array::from(vec![1, 70_000, 3, 4, 5])) as ArrayRef,
        ),
        (
            "f",
            Arc::new(Float64Array::from(vec![1.0, 2.0, 1e300, 4.0, 5.0])),
        ),
        (
            "u",
            Arc::new(StringArray::from(vec![
                Some("6f1c2a3e-0b4d-4e5f-8a9b-0c1d2e3f4a5b"),
                None,
                None,
                Some("nope"),
                None,
            ])),
        ),
        (
            "n",
            Arc::new(StringArray::from(vec!["1", "2", "3", "4", "x"])),
        ),
    ]);
    let node = build(target("to_bad", json!({}))).expect("build");
    let (tx, rx) = async_channel::bounded(1);
    tx.try_send(input).expect("fits");
    drop(tx);
    let (mut nio, out) = io(Some(rx));
    let mut output = Output::new(Movement::Copy, Arc::default());
    let (ok_tx, ok_rx) = async_channel::bounded(4);
    let (err_tx, err_rx) = async_channel::bounded(4);
    output.connect(None, ok_tx);
    output.connect_error(vec![err_tx]);
    nio.output = output;
    drop(out);
    node.run(nio).await.expect("runs");
    let bad = err_rx.try_recv().expect("rejected");
    let col = |name: &str| -> Vec<String> {
        let a = bad.column_by_name(name).expect(name);
        a.as_string::<i32>()
            .iter()
            .map(|v| v.unwrap_or("").to_owned())
            .collect()
    };
    assert_eq!(col(ERROR_CODE), ["bad_value"; 4]);
    assert_eq!(col(ERROR_FIELD), ["small", "f", "u", "n"]);
    assert_eq!(ok_rx.try_recv().expect("written").num_rows(), 1);
    assert_eq!(testdb::texts("SELECT small::text FROM to_bad").await, ["1"]);
}

/// A bad value without an error link fails the run and writes nothing.
#[tokio::test]
async fn bad_value_without_link_writes_nothing() {
    table("to_nolink", "n int8").await;
    let ok = plain(vec![(
        "n",
        Arc::new(StringArray::from(vec!["1"])) as ArrayRef,
    )]);
    let bad = plain(vec![(
        "n",
        Arc::new(StringArray::from(vec!["x"])) as ArrayRef,
    )]);
    write(target("to_nolink", json!({})), vec![ok, bad])
        .await
        .expect_err("fails");
    assert!(
        testdb::texts("SELECT n::text FROM to_nolink")
            .await
            .is_empty()
    );
}

/// A record the table refuses fails the run, and the truncate before it
/// is undone: the table is as it was.
#[tokio::test]
async fn database_refusal_rolls_back() {
    table("to_atomic", "id int8 PRIMARY KEY").await;
    testdb::seed("INSERT INTO to_atomic VALUES (1), (2)").await;
    let d = write(
        target(
            "to_atomic",
            json!({ "truncate": true, "fields": [{ "name": "id" }] }),
        ),
        vec![people(&[5, 5], &[None, None])],
    )
    .await
    .expect_err("duplicate");
    assert_eq!(d.summary, "Writing to table \"to_atomic\" failed.");
    assert!(d.detail.expect("detail").contains("duplicate key"));
    assert_eq!(
        testdb::texts("SELECT id::text FROM to_atomic ORDER BY id").await,
        ["1", "2"]
    );
}

/// Missing tables, columns, fields and unwritable types fail at the key at
/// fault, with a close name when there is one.
#[tokio::test]
async fn binding_failures() {
    table("to_bind", "id int8, gap interval").await;
    let input = || people(&[1], &[Some("a")]);
    let d = write(target("to_nothing", json!({})), vec![input()])
        .await
        .expect_err("no table");
    assert_eq!(
        d.summary,
        "Reading the columns of table \"to_nothing\" failed."
    );
    assert_eq!(path(&d), "table");
    let d = write(target("to_bind", json!({})), vec![input()])
        .await
        .expect_err("no column");
    assert!(
        d.summary
            .starts_with("Table \"to_bind\" has no column \"name\""),
        "{}",
        d.summary
    );
    let fields = json!([{ "name": "nmae", "column": "id" }]);
    let d = write(
        target("to_bind", json!({ "fields": fields })),
        vec![input()],
    )
    .await
    .expect_err("no field");
    assert!(d.summary.contains("\"name\""), "{}", d.summary);
    assert_eq!(path(&d), "fields[0].name");
    let fields = json!([{ "name": "name", "column": "gap" }]);
    let d = write(
        target("to_bind", json!({ "fields": fields })),
        vec![input()],
    )
    .await
    .expect_err("interval");
    assert!(d.summary.contains("type interval"), "{}", d.summary);
    assert_eq!(path(&d), "fields[0].column");
    let input = plain(vec![(
        "id",
        Arc::new(BinaryArray::from(vec![&[1_u8][..]])) as ArrayRef,
    )]);
    let d = write(
        target("to_bind", json!({ "fields": [{ "name": "id" }] })),
        vec![input],
    )
    .await
    .expect_err("binary to int");
    assert_eq!(path(&d), "fields[0].column");
}

/// Without `fields`, a batch with other fields than the first fails and
/// nothing is written.
#[tokio::test]
async fn changed_fields_fail_without_a_list() {
    table("to_change", "id int8, name text").await;
    let one = plain(vec![(
        "id",
        Arc::new(Int64Array::from(vec![1])) as ArrayRef,
    )]);
    let d = write(
        target("to_change", json!({})),
        vec![one, people(&[2], &[None])],
    )
    .await
    .expect_err("changed");
    assert!(
        d.summary.starts_with("The incoming fields changed"),
        "{}",
        d.summary
    );
    assert!(
        testdb::texts("SELECT id::text FROM to_change")
            .await
            .is_empty()
    );
}

/// A wrong password fails without quoting it.
#[tokio::test]
async fn wrong_password_fails() {
    let v = target("to_basic", json!({ "password": "wrong-pw-91c2" }));
    let d = write(v, vec![people(&[1], &[None])])
        .await
        .expect_err("refused");
    let (host, port) = testdb::address();
    assert_eq!(
        d.summary,
        format!("Could not connect to the database at {host}:{port}.")
    );
    let text = format!("{d:?}");
    assert!(!text.contains("wrong-pw-91c2"), "{text}");
    assert!(!text.contains(testdb::password()), "{text}");
}
