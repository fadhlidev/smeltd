//! Tests of `upsert`, `update` and `delete` through a `connection`: the
//! statements, and runs against a real SQLite database file. The same
//! runs against MySQL, MariaDB and SQL Server live in `keyed_server_tests`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use serde_json::{Value, json};
use smeltd_core::Diagnostic;

use super::conn::Table;
use super::keyed::{Statements, empty_temp, literal, temp_name};
use crate::dialect::Dialect;
use crate::nodes::delete::Delete;
use crate::nodes::postgres::keyed::{Action, Missing};
use crate::nodes::testing::{collect, config};
use crate::nodes::testservers::{LiteFile, Server, texts};
use crate::nodes::update::Update;
use crate::nodes::upsert::Upsert;
use crate::registry::NodeSpec;

/// `id` integers and `name` texts.
pub(super) fn people(ids: &[i64], names: &[Option<&str>]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(ids.to_vec())),
        Arc::new(StringArray::from(names.to_vec())),
    ];
    RecordBatch::try_new(schema, columns).expect("batch")
}

/// A config changing `table` of `server` keyed by `id`, with `extra` keys.
pub(super) fn by_id(server: &Server, table: &str, extra: Value) -> Value {
    let mut v = json!({ "connection": server.connection, "table": table,
        "keys": [{ "name": "id" }] });
    if let Value::Object(m) = extra {
        for (k, x) in m {
            v[k] = x;
        }
    }
    v
}

/// Runs node type `kind` with config `v` on `input`.
pub(super) async fn run(
    kind: &str,
    v: Value,
    input: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, Diagnostic> {
    let node = match kind {
        "upsert" => Upsert::build(config(v)),
        "update" => Update::build(config(v)),
        _ => Delete::build(config(v)),
    }
    .expect("build");
    collect(node, input).await
}

/// Rows of `table` as `id:name`, by id.
pub(super) async fn rows(server: &Server, table: &str) -> Vec<String> {
    texts(
        server,
        &format!("SELECT CONCAT(id, ':', COALESCE(name, 'NULL')) FROM {table} ORDER BY id"),
    )
    .await
}

/// Statements on `table` through `cols`, the first the key, staging in
/// tables named as each dialect names temporary ones.
fn st(dialect: Dialect, table: &str, cols: &[String]) -> Statements {
    let stage = Table::new(None, &temp_name(dialect, "smeltd_stage"));
    let last = Table::new(None, &temp_name(dialect, "smeltd_last"));
    Statements::new(dialect, table, cols, 1, &stage, &last)
}

/// ClickHouse stages in plain tables of the database, applies through a
/// `Join` table and mutations, and empties with `TRUNCATE`.
#[test]
fn clickhouse_statements() {
    let cols = ["id".to_owned(), "name".to_owned()];
    let stage = Table::new(Some("db"), "st_1");
    let last = Table::new(Some("db"), "la_1");
    let s = Statements::new(Dialect::Clickhouse, "`t`", &cols, 1, &stage, &last);
    let made = s.create_temps();
    assert_eq!(made.len(), 3, "{made:?}");
    assert_eq!(made[0], "DROP TABLE IF EXISTS `db`.`st_1`");
    assert!(made[2].starts_with("CREATE TABLE `db`.`st_1` ENGINE = Memory AS SELECT"));
    assert!(made[2].contains("CAST(0 AS Int64) AS `smeltd_seq`"));
    let keep = s.keep_last();
    assert!(
        keep.starts_with("CREATE TABLE `db`.`la_1` ENGINE = Join(ANY, LEFT, smeltd_key)"),
        "{keep}"
    );
    assert!(keep.contains("toString(tuple(`id`)) AS smeltd_key"));
    let up = s.apply(Action::Upsert { update: true });
    assert_eq!(
        up[0],
        "ALTER TABLE `t` UPDATE `name` = joinGet('db.la_1', 'name', toString(tuple(`id`))) \
         WHERE toString(tuple(`id`)) IN (SELECT smeltd_key FROM `db`.`la_1`) \
         SETTINGS mutations_sync = 2"
    );
    assert_eq!(
        up[1],
        "INSERT INTO `t` (`id`, `name`) SELECT `id`, `name` FROM `db`.`la_1` \
         WHERE smeltd_key NOT IN (SELECT toString(tuple(`id`)) FROM `t`)"
    );
    assert!(s.apply(Action::Delete(Missing::Fail))[0].starts_with("ALTER TABLE `t` DELETE WHERE"));
    assert!(
        s.missing()
            .starts_with("SELECT toInt64(count()) FROM `db`.`la_1` WHERE")
    );
    let plain = Statements::new(
        Dialect::Clickhouse,
        "`t`",
        &cols,
        1,
        &stage,
        &Table::new(None, "la_2"),
    );
    assert!(plain.apply(Action::Update(Missing::Ignore))[0].contains("joinGet('la_2'"));
}

/// Snowflake stages in transient tables, updates with `FROM` and deletes
/// with `USING`.
#[test]
fn snowflake_statements() {
    let cols = ["id".to_owned(), "name".to_owned()];
    let stage = Table::new(None, "st_1");
    let last = Table::new(None, "la_1");
    let s = Statements::new(Dialect::Snowflake, "\"t\"", &cols, 1, &stage, &last);
    let made = s.create_temps();
    assert!(
        made.iter()
            .any(|m| m.starts_with("CREATE TRANSIENT TABLE \"st_1\" AS SELECT")),
        "{made:?}"
    );
    assert!(
        made.iter().any(|m| m.contains("CAST(0 AS NUMBER(38, 0))")),
        "{made:?}"
    );
    let up = s.apply(Action::Upsert { update: true });
    assert_eq!(
        up[0],
        "UPDATE \"t\" AS t SET \"name\" = s.\"name\" FROM \"la_1\" AS s WHERE t.\"id\" = s.\"id\""
    );
    assert!(up[1].starts_with("INSERT INTO \"t\" (\"id\", \"name\") SELECT s.\"id\""));
    assert_eq!(
        s.apply(Action::Delete(Missing::Ignore))[0],
        "DELETE FROM \"t\" AS t USING \"la_1\" AS s WHERE t.\"id\" = s.\"id\""
    );
    let a = temp_name(Dialect::Snowflake, "x");
    assert!(a.starts_with("x_") && a.len() == 34, "{a}");
}

/// BigQuery stages in plain tables, updates and deletes with `MERGE`, and
/// aliases the tables so columns named `t` or `s` don't shadow them.
#[test]
fn bigquery_statements() {
    let cols = ["id".to_owned(), "t".to_owned()];
    let stage = Table::new(None, "st_1");
    let last = Table::new(None, "la_1");
    let s = Statements::new(Dialect::Bigquery, "`t`", &cols, 1, &stage, &last);
    let made = s.create_temps();
    assert_eq!(made[0], "DROP TABLE IF EXISTS `st_1`");
    assert!(
        made.iter().any(|m| m
            == "CREATE TABLE `st_1` AS SELECT `id`, `t`, CAST(0 AS INT64) AS `smeltd_seq` \
                FROM `t` WHERE FALSE"),
        "{made:?}"
    );
    let up = s.apply(Action::Upsert { update: true });
    assert_eq!(
        up[0],
        "MERGE `t` AS smeltd_t USING `la_1` AS smeltd_s ON smeltd_t.`id` = smeltd_s.`id` \
         WHEN MATCHED THEN UPDATE SET `t` = smeltd_s.`t`"
    );
    assert_eq!(
        up[1],
        "INSERT INTO `t` (`id`, `t`) SELECT smeltd_s.`id`, smeltd_s.`t` FROM `la_1` AS smeltd_s \
         WHERE NOT EXISTS (SELECT 1 FROM `t` AS smeltd_t WHERE smeltd_t.`id` = smeltd_s.`id`)"
    );
    assert_eq!(
        s.apply(Action::Delete(Missing::Ignore))[0],
        "MERGE `t` AS smeltd_t USING `la_1` AS smeltd_s ON smeltd_t.`id` = smeltd_s.`id` \
         WHEN MATCHED THEN DELETE"
    );
    assert!(
        s.missing()
            .contains("FROM `la_1` AS smeltd_s WHERE NOT EXISTS")
    );
    assert_eq!(empty_temp(Dialect::Bigquery, "`x`"), "TRUNCATE TABLE `x`");
    let a = temp_name(Dialect::Bigquery, "x");
    assert!(a.starts_with("x_") && a.len() == 34, "{a}");
}

/// Temporary names, emptying and literals per dialect.
#[test]
fn temp_helpers() {
    assert_eq!(temp_name(Dialect::Mysql, "x"), "x");
    let a = temp_name(Dialect::Clickhouse, "x");
    assert!(a.starts_with("x_") && a.len() == 34, "{a}");
    assert_ne!(a, temp_name(Dialect::Clickhouse, "x"));
    assert_eq!(empty_temp(Dialect::Clickhouse, "`x`"), "TRUNCATE TABLE `x`");
    assert_eq!(empty_temp(Dialect::Sqlite, "x"), "DELETE FROM x");
    assert_eq!(literal(r"it's \ ok"), r"'it\'s \\ ok'");
    assert_eq!(literal(""), "''");
}

/// Statements of each dialect: temp names, the last-per-key copy, and the
/// clauses of each action.
#[test]
fn statements() {
    let cols = ["id".to_owned(), "name".to_owned()];
    let s = st(Dialect::Mysql, "`t`", &cols);
    assert_eq!(s.rest(), ["`name`"]);
    let made = s.create_temps();
    assert_eq!(made[0], "DROP TEMPORARY TABLE IF EXISTS `smeltd_stage`");
    assert!(
        made[2].contains("CAST(0 AS SIGNED) AS `smeltd_seq`"),
        "{}",
        made[2]
    );
    assert!(s.keep_last().contains("PARTITION BY `id`"));
    let up = s.apply(Action::Upsert { update: true });
    assert_eq!(
        up[0],
        "UPDATE `t` AS t JOIN `smeltd_last` AS s ON t.`id` = s.`id` SET t.`name` = s.`name`"
    );
    assert!(up[1].starts_with("INSERT INTO `t` (`id`, `name`) SELECT s.`id`, s.`name`"));
    assert_eq!(s.apply(Action::Upsert { update: false }).len(), 1);
    assert!(s.apply(Action::Delete(Missing::Fail))[0].starts_with("DELETE t FROM"));

    let ms = st(Dialect::Sqlserver, "[t]", &cols);
    assert_eq!(temp_name(Dialect::Sqlserver, "x"), "#x");
    assert!(ms.create_temps()[2].contains("INTO [#smeltd_stage]"));
    assert!(ms.apply(Action::Update(Missing::Ignore))[0].starts_with("UPDATE t SET t.[name]"));
    assert!(ms.missing().contains("FROM [#smeltd_last] AS s"));

    let lite = st(Dialect::Sqlite, "\"t\"", &cols);
    assert_eq!(
        lite.drop_temps()[1],
        "DROP TABLE IF EXISTS temp.\"smeltd_last\""
    );
    assert!(
        lite.apply(Action::Update(Missing::Ignore))[0].contains("FROM \"smeltd_last\" AS s WHERE")
    );
    assert!(
        lite.apply(Action::Delete(Missing::Ignore))[0]
            .starts_with("DELETE FROM \"t\" AS t WHERE EXISTS")
    );

    let pg = st(Dialect::Postgres, "\"t\"", &cols[..1]);
    assert!(pg.rest().is_empty());
    assert_eq!(pg.apply(Action::Upsert { update: true }).len(), 1);
    assert!(pg.create_temps()[3].ends_with("WITH NO DATA"));
}

/// A SQLite file with table `t` holding ids 1 (`a`) and 2 (`b`).
async fn seeded(tag: &str) -> LiteFile {
    LiteFile::new(
        "keyed",
        tag,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, note TEXT DEFAULT 'kept');
         INSERT INTO t (id, name) VALUES (1, 'a'), (2, 'b');",
    )
    .await
}

/// Upsert inserts new keys and updates known ones; the last record of a
/// key wins, across batches too; `update: false` leaves known keys.
#[tokio::test]
async fn upserts_into_sqlite() {
    let lite = seeded("up").await;
    let input = vec![
        people(&[2, 3, 3], &[Some("x"), Some("first"), Some("y")]),
        people(&[2], &[Some("z")]),
    ];
    let out = run("upsert", by_id(&lite.server, "t", json!({})), input)
        .await
        .expect("upsert");
    assert_eq!(out.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
    assert_eq!(rows(&lite.server, "t").await, ["1:a", "2:z", "3:y"]);
    assert_eq!(
        texts(&lite.server, "SELECT note FROM t WHERE id = 3").await,
        ["kept"]
    );
    run(
        "upsert",
        by_id(&lite.server, "t", json!({ "update": false })),
        vec![people(&[1, 4], &[Some("no"), Some("d")])],
    )
    .await
    .expect("insert only");
    assert_eq!(rows(&lite.server, "t").await, ["1:a", "2:z", "3:y", "4:d"]);
    run("upsert", by_id(&lite.server, "t", json!({})), Vec::new())
        .await
        .expect("no input");
}

/// Update changes matched rows only; `missing: fail` undoes everything
/// when a key matches no row; key-only records have nothing to update.
#[tokio::test]
async fn updates_sqlite() {
    let lite = seeded("upd").await;
    run(
        "update",
        by_id(&lite.server, "t", json!({})),
        vec![people(&[2, 9], &[Some("x"), Some("nine")])],
    )
    .await
    .expect("update");
    assert_eq!(rows(&lite.server, "t").await, ["1:a", "2:x"]);
    let d = run(
        "update",
        by_id(&lite.server, "t", json!({ "missing": "fail" })),
        vec![people(&[1, 8, 9], &[Some("y"), None, None])],
    )
    .await
    .expect_err("missing");
    assert_eq!(
        d.summary,
        "2 keys match no row in table \"t\"; nothing was changed."
    );
    assert_eq!(rows(&lite.server, "t").await, ["1:a", "2:x"]);
    let keys_only = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)])),
        vec![Arc::new(Int64Array::from(vec![1])) as ArrayRef],
    )
    .expect("batch");
    let d = run(
        "update",
        by_id(&lite.server, "t", json!({})),
        vec![keys_only],
    )
    .await
    .expect_err("nothing");
    assert!(d.summary.contains("nothing to update"), "{}", d.summary);
}

/// Delete removes matched rows; `missing: fail` undoes it on an unknown
/// key.
#[tokio::test]
async fn deletes_from_sqlite() {
    let lite = seeded("del").await;
    let d = run(
        "delete",
        by_id(&lite.server, "t", json!({ "missing": "fail" })),
        vec![people(&[1, 7], &[None, None])],
    )
    .await
    .expect_err("missing");
    assert_eq!(
        d.summary,
        "1 key matches no row in table \"t\"; nothing was changed."
    );
    assert_eq!(rows(&lite.server, "t").await, ["1:a", "2:b"]);
    run(
        "delete",
        by_id(&lite.server, "t", json!({})),
        vec![people(&[1, 1, 7], &[None, None, None])],
    )
    .await
    .expect("delete");
    assert_eq!(rows(&lite.server, "t").await, ["2:b"]);
}

/// Each keyed node takes `connection` or login keys, never both; a named
/// connection can't be opened outside a project.
#[tokio::test]
async fn connection_or_login() {
    for kind in ["upsert", "update", "delete"] {
        let v = json!({ "connection": "shop", "host": "h", "table": "t",
            "keys": [{ "name": "id" }] });
        let d = match kind {
            "upsert" => Upsert::build(config(v)).err(),
            "update" => Update::build(config(v)).err(),
            _ => Delete::build(config(v)).err(),
        }
        .expect("both");
        assert!(
            d.summary.contains("with \"connection\""),
            "{kind}: {}",
            d.summary
        );
        let v = json!({ "connection": "shop", "table": "t", "keys": [{ "name": "id" }] });
        let d = run(kind, v, vec![people(&[1], &[None])])
            .await
            .expect_err("not read");
        assert!(d.summary.contains("wasn't read"), "{kind}: {}", d.summary);
    }
}
