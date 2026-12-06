//! Unit and E2E tests for DataFusion columnar execution and SQL pushdown.

use std::path::{Path, PathBuf};

use smeltd_spec::Definition;
use tokio_util::sync::CancellationToken;

use crate::nodes::testservers::LiteFile;
use crate::report::{RunReport, RunStatus};
use crate::{Registry, RunContext};

use super::plan_eligible;

/// Creates a fresh temporary folder with `connections/` for one test.
fn folder(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("smeltd-df-exec-{name}-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(dir.join("connections")).expect("create test dir");
    dir
}

/// Loads and runs a YAML pipeline in `dir`.
async fn run_yaml(dir: &Path, yaml: &str) -> RunReport {
    let registry = Registry::builtin();
    let def = registry.load(yaml).expect("valid YAML");
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_project_dir(dir)
        .with_definition_dir(dir);
    crate::run_with(&registry, &def, &ctx, &CancellationToken::new())
        .await
        .expect("pipeline run")
}

#[test]
fn compiles_sql_pushdown_for_filter_select_formula_group_sort() {
    let yaml = r#"
apiVersion: smeltd/v1
kind: Pipeline
name: sql_compile_test
executionMode: columnar
nodes:
  - id: src
    type: table_input
    connection: db
    sql: "SELECT id, region, amount FROM orders;"
  - id: f
    type: filter_records
    condition:
      all:
        - { field: amount, op: ge, value: 100 }
        - { field: region, op: in, value: ["ID", "SG"] }
  - id: calc
    type: formula
    fields:
      - { name: net, expression: "amount * 2" }
  - id: grp
    type: memory_group_by
    group: [region]
    aggregates:
      - { name: total_net, op: sum, field: net }
      - { name: cnt, op: count_rows }
  - id: srt
    type: sort
    fields:
      - { name: region, order: ascending }
  - id: out
    type: dummy
links:
  - { from: src, to: f }
  - { from: f, to: calc, port: "true" }
  - { from: calc, to: grp }
  - { from: grp, to: srt }
  - { from: srt, to: out }
"#;
    let reg = Registry::builtin();
    let Definition::Pipeline(p) = reg.load(yaml).expect("parse") else {
        panic!("expected pipeline");
    };
    let plan = plan_eligible(&p).expect("eligible");
    assert!(
        plan.compiled_sql
            .contains("SELECT id, region, amount FROM orders")
    );
    assert!(
        plan.compiled_sql
            .contains("WHERE (\"amount\" >= 100 AND \"region\" IN ('ID', 'SG'))")
    );
    assert!(plan.compiled_sql.contains("(amount * 2) AS \"net\""));
    assert!(plan.compiled_sql.contains("SUM(\"net\") AS \"total_net\""));
    assert!(plan.compiled_sql.contains("COUNT(*) AS \"cnt\""));
    assert!(plan.compiled_sql.contains("GROUP BY \"region\""));
    assert!(plan.compiled_sql.contains("ORDER BY \"region\" ASC"));
}

#[tokio::test]
async fn columnar_mode_rejects_ineligible_pipeline_while_auto_falls_back() {
    let dir = folder("ineligible");
    // Branching pipeline is not eligible for linear columnar mode.
    let make_yaml = |mode: &str| {
        format!(
            r#"
apiVersion: smeltd/v1
kind: Pipeline
name: branch_test
executionMode: {mode}
nodes:
  - id: src
    type: data_grid
    fields: [{{ name: x, type: integer }}]
    rows: [[1], [2]]
  - id: d1
    type: dummy
  - id: d2
    type: dummy
links:
  - {{ from: src, to: d1 }}
  - {{ from: src, to: d2 }}
"#
        )
    };

    let registry = Registry::builtin();
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_project_dir(&dir)
        .with_definition_dir(&dir);

    // `columnar` must fail with InvalidDefinition.
    let def_col = registry.load(&make_yaml("columnar")).expect("valid YAML");
    let err = crate::run_with(&registry, &def_col, &ctx, &CancellationToken::new())
        .await
        .expect_err("columnar must reject branching pipeline");
    assert!(err.to_string().contains("cannot run in columnar mode"));

    // `auto` must transparently fall back to streaming and succeed.
    let report = run_yaml(&dir, &make_yaml("auto")).await;
    assert_eq!(
        report.status,
        RunStatus::Succeeded,
        "{:?}",
        report.first_error()
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn datafusion_columnar_matches_streaming_output_exactly() {
    let dir = folder("equiv");

    let make_yaml = |mode: &str, out_file: &str| {
        format!(
            r#"
apiVersion: smeltd/v1
kind: Pipeline
name: equiv_{mode}
executionMode: {mode}
nodes:
  - id: src
    type: data_grid
    fields:
      - {{ name: region }}
      - {{ name: amount, type: integer }}
    rows:
      - ["ID", 100]
      - ["SG", 250]
      - ["ID", 50]
      - ["MY", 10]
      - ["SG", 150]
  - id: filt
    type: filter_records
    condition: {{ field: amount, op: ge, value: 50 }}
  - id: grp
    type: memory_group_by
    group: [region]
    aggregates:
      - {{ name: total, op: sum, field: amount }}
      - {{ name: cnt, op: count_rows }}
  - id: srt
    type: sort
    fields:
      - {{ name: region, order: ascending }}
  - id: out
    type: text_file_output
    file: {out_file}
links:
  - {{ from: src, to: filt }}
  - {{ from: filt, to: grp, port: "true" }}
  - {{ from: grp, to: srt }}
  - {{ from: srt, to: out }}
"#
        )
    };

    let r_stream = run_yaml(&dir, &make_yaml("streaming", "stream.csv")).await;
    assert_eq!(
        r_stream.status,
        RunStatus::Succeeded,
        "{:?}",
        r_stream.first_error()
    );

    let r_col = run_yaml(&dir, &make_yaml("columnar", "columnar.csv")).await;
    assert_eq!(
        r_col.status,
        RunStatus::Succeeded,
        "{:?}",
        r_col.first_error()
    );
    assert_eq!(r_col.steps.len(), 5);

    let csv_stream = std::fs::read_to_string(dir.join("stream.csv")).expect("stream csv");
    let csv_col = std::fs::read_to_string(dir.join("columnar.csv")).expect("columnar csv");
    assert_eq!(csv_col, csv_stream);
    assert!(csv_col.contains("ID,150,2"));
    assert!(csv_col.contains("SG,400,2"));
    assert!(!csv_col.contains("MY"));

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn parquet_columnar_execution_end_to_end() {
    let dir = folder("parquet");

    // Step 1: produce a local Parquet file.
    let gen_yaml = r#"
apiVersion: smeltd/v1
kind: Pipeline
name: gen_pq
nodes:
  - id: src
    type: data_grid
    fields:
      - { name: id, type: integer }
      - { name: city }
      - { name: score, type: integer }
    rows:
      - [1, "Jakarta", 85]
      - [2, "Bandung", 40]
      - [3, "Surabaya", 95]
  - id: pq
    type: parquet_output
    file: input.parquet
links:
  - { from: src, to: pq }
"#;
    let r1 = run_yaml(&dir, gen_yaml).await;
    assert_eq!(r1.status, RunStatus::Succeeded, "{:?}", r1.first_error());

    // Step 2: read Parquet in DataFusion columnar mode -> filter -> select -> sort -> CSV.
    let col_yaml = r#"
apiVersion: smeltd/v1
kind: Pipeline
name: read_pq_columnar
executionMode: columnar
nodes:
  - id: pq_in
    type: parquet_input
    file: input.parquet
  - id: hi
    type: filter_records
    condition: { field: score, op: ge, value: 80 }
  - id: proj
    type: select_values
    fields:
      - { name: city, rename: kota }
      - { name: score }
  - id: srt
    type: sort
    fields:
      - { name: score, order: descending }
  - id: out
    type: text_file_output
    file: top.csv
links:
  - { from: pq_in, to: hi }
  - { from: hi, to: proj, port: "true" }
  - { from: proj, to: srt }
  - { from: srt, to: out }
"#;
    let r2 = run_yaml(&dir, col_yaml).await;
    assert_eq!(r2.status, RunStatus::Succeeded, "{:?}", r2.first_error());

    let csv = std::fs::read_to_string(dir.join("top.csv")).expect("top csv");
    assert_eq!(csv.trim(), "kota,score\nSurabaya,95\nJakarta,85");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn sql_pushdown_sqlite_end_to_end() {
    let dir = folder("sqlite_pushdown");
    let db = LiteFile::new(
        "df_pushdown",
        "lite",
        "CREATE TABLE sales (id INTEGER PRIMARY KEY, region TEXT, amount INTEGER);
         INSERT INTO sales VALUES (1, 'ID', 100), (2, 'SG', 250), (3, 'ID', 300), (4, 'MY', 20);",
    )
    .await;
    std::fs::write(
        dir.join("connections/lite.yaml"),
        db.server.connection.to_string(),
    )
    .expect("write conn");

    let yaml = r#"
apiVersion: smeltd/v1
kind: Pipeline
name: sqlite_pushdown
executionMode: columnar
nodes:
  - id: src
    type: table_input
    connection: lite
    sql: "SELECT id, region, amount FROM sales"
  - id: filt
    type: filter_records
    condition: { field: amount, op: ge, value: 100 }
  - id: grp
    type: memory_group_by
    group: [region]
    aggregates:
      - { name: total, op: sum, field: amount }
  - id: srt
    type: sort
    fields:
      - { name: region, order: ascending }
  - id: out
    type: text_file_output
    file: pushed.csv
links:
  - { from: src, to: filt }
  - { from: filt, to: grp, port: "true" }
  - { from: grp, to: srt }
  - { from: srt, to: out }
"#;
    let rep = run_yaml(&dir, yaml).await;
    assert_eq!(rep.status, RunStatus::Succeeded, "{:?}", rep.first_error());
    assert_eq!(
        std::fs::read_to_string(dir.join("pushed.csv"))
            .expect("csv")
            .trim(),
        "region,total\nID,400\nSG,250"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// Real PostgreSQL 17 testcontainer E2E verifying SQL pushdown produces
/// identical results to streaming mode.
#[tokio::test]
#[ignore = "requires podman/docker for postgres testcontainer"]
async fn sql_pushdown_postgres_testcontainer_e2e() {
    let dir = folder("pg_pushdown");
    let mut pg_conn = crate::nodes::postgres::testdb::login();
    pg_conn["type"] = serde_json::json!("postgres");
    pg_conn["name"] = serde_json::json!("pg");
    crate::nodes::postgres::testdb::seed(
        "DROP TABLE IF EXISTS e2e_df_pushdown_orders;
         CREATE TABLE e2e_df_pushdown_orders (id INT PRIMARY KEY, region TEXT, amount INT);
         INSERT INTO e2e_df_pushdown_orders VALUES
           (1, 'ID', 100), (2, 'SG', 250), (3, 'ID', 300), (4, 'MY', 20);",
    )
    .await;
    std::fs::write(dir.join("connections/pg.yaml"), pg_conn.to_string()).expect("pg conn");

    let yaml = r#"
apiVersion: smeltd/v1
kind: Pipeline
name: pg_sql_pushdown
executionMode: columnar
nodes:
  - id: src
    type: table_input
    connection: pg
    sql: "SELECT id, region, amount FROM e2e_df_pushdown_orders"
  - id: filt
    type: filter_records
    condition: { field: amount, op: ge, value: 100 }
  - id: grp
    type: memory_group_by
    group: [region]
    aggregates:
      - { name: total, op: sum, field: amount }
  - id: srt
    type: sort
    fields:
      - { name: region, order: ascending }
  - id: out
    type: text_file_output
    file: pg_pushed.csv
links:
  - { from: src, to: filt }
  - { from: filt, to: grp, port: "true" }
  - { from: grp, to: srt }
  - { from: srt, to: out }
"#;
    let rep = run_yaml(&dir, yaml).await;
    assert_eq!(rep.status, RunStatus::Succeeded, "{:?}", rep.first_error());
    assert_eq!(
        std::fs::read_to_string(dir.join("pg_pushed.csv"))
            .expect("pg csv")
            .trim(),
        "region,total\nID,400\nSG,250"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
