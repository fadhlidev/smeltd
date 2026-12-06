//! End-to-end YAML pipeline runs exercising the Phase-3 pipeline nodes
//! chained together through `Registry::builtin()` and `run_with`.

use std::path::{Path, PathBuf};

use tokio_util::sync::CancellationToken;

use super::testservers::{LiteFile, texts};
use crate::report::{RunReport, RunStatus};
use crate::{Registry, RunContext};

/// Creates a fresh temp project folder with `connections/` for one E2E test.
fn folder(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("smeltd-p3-e2e-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("connections")).expect("dir");
    dir
}

/// Parses and runs a YAML pipeline definition in `dir`.
async fn run_yaml(dir: &Path, yaml: &str) -> RunReport {
    let registry = Registry::builtin();
    let def = registry.load(yaml).expect("valid YAML pipeline");
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_project_dir(dir)
        .with_definition_dir(dir);
    crate::run_with(&registry, &def, &ctx, &CancellationToken::new())
        .await
        .expect("pipeline run")
}

/// Chains `fixed_file_input` -> `regex_evaluation` -> `xml_output` -> `parquet_output`
/// -> `hierarchical_json_output`, then reads back via `parquet_input` -> `analytic_query`
/// -> `clone_record` -> `data_validator`, and archives outputs via `get_file_names` -> `zip_file`,
/// plus `get_data_from_xml` and `hierarchical_json_input` -> `extract_to_records`.
#[tokio::test]
async fn files_xml_parquet_json_analytic_validator_zip_e2e() {
    let dir = folder("files");
    std::fs::write(dir.join("in.txt"), "0001AB-10 \n0002AB-20 \n0003CD-30 \n")
        .expect("write fixed");

    // Pipeline 1: fixed -> regex -> xml -> parquet -> hierarchical_json
    let p1 = r#"
apiVersion: smeltd/v1
kind: Pipeline
name: p1_write_formats
nodes:
  - id: read_fixed
    type: fixed_file_input
    file: in.txt
    fields:
      - { name: id, type: integer, width: 4 }
      - { name: code, width: 6 }
  - id: parse_code
    type: regex_evaluation
    field: code
    pattern: "(?P<grp>[A-Z]+)-(\\d+)"
    full_match: false
    captures:
      - { name: grp, group: grp }
      - { name: amt, group: 2, type: integer }
  - id: write_xml
    type: xml_output
    file: out/data.xml
  - id: write_pq
    type: parquet_output
    file: out/data.parquet
    compression: zstd
  - id: write_hjson
    type: hierarchical_json_output
    file: out/data.json
    fields:
      - { name: id, path: id }
      - { name: grp, path: meta.grp }
      - { name: amt, path: meta.amt }
links:
  - { from: read_fixed, to: parse_code }
  - { from: parse_code, to: write_xml }
  - { from: write_xml, to: write_pq }
  - { from: write_pq, to: write_hjson }
"#;
    let r1 = run_yaml(&dir, p1).await;
    assert_eq!(r1.status, RunStatus::Succeeded, "{:?}", r1.first_error());
    assert!(dir.join("out/data.xml").is_file());
    assert!(dir.join("out/data.parquet").is_file());
    assert!(dir.join("out/data.json").is_file());

    // Pipeline 2: parquet_input -> analytic_query -> clone_record -> data_validator (with error link)
    let p2 = r#"
apiVersion: smeltd/v1
kind: Pipeline
name: p2_parquet_analytic_validate
nodes:
  - id: read_pq
    type: parquet_input
    file: out/data.parquet
  - id: win
    type: analytic_query
    group: [grp]
    queries:
      - { name: prev_amt, subject: amt, op: lag, offset: 1 }
  - id: dup
    type: clone_record
    nr_clones: 1
    add_clone_flag: true
  - id: check
    type: data_validator
    rules:
      - { name: min_amt, field: amt, null_allowed: false, min_value: 20 }
  - id: ok_sink
    type: dummy
  - id: err_sink
    type: dummy
links:
  - { from: read_pq, to: win }
  - { from: win, to: dup }
  - { from: dup, to: check }
  - { from: check, to: ok_sink }
  - { from: check, to: err_sink, kind: error }
"#;
    let r2 = run_yaml(&dir, p2).await;
    assert_eq!(r2.status, RunStatus::Succeeded, "{:?}", r2.first_error());
    let ok_step = r2.steps.iter().find(|s| s.id == "ok_sink").expect("ok");
    let err_step = r2.steps.iter().find(|s| s.id == "err_sink").expect("err");
    // 3 input rows x 2 copies = 6 rows: amt=20 (2) and amt=30 (2) pass (4), amt=10 (2) rejected.
    assert_eq!(ok_step.records_in, 4);
    assert_eq!(err_step.records_in, 2);

    // Pipeline 3: get_data_from_xml & hierarchical_json_input -> extract_to_records
    let p3 = r#"
apiVersion: smeltd/v1
kind: Pipeline
name: p3_xml_and_hjson_read
nodes:
  - id: read_xml
    type: get_data_from_xml
    file: out/data.xml
    loop_xpath: /rows/row
    fields:
      - { name: id, xpath: id, type: integer }
  - id: xml_sink
    type: dummy
  - id: read_hjson
    type: hierarchical_json_input
    file: out/data.json
    target_field: doc
  - id: extract
    type: extract_to_records
    source_field: doc
    loop_path: "$[*]"
    fields:
      - { name: id, path: "$.id", type: integer }
      - { name: grp, path: "$.meta.grp" }
  - id: json_sink
    type: dummy
links:
  - { from: read_xml, to: xml_sink }
  - { from: read_hjson, to: extract }
  - { from: extract, to: json_sink }
"#;
    let r3 = run_yaml(&dir, p3).await;
    assert_eq!(r3.status, RunStatus::Succeeded, "{:?}", r3.first_error());
    assert_eq!(
        r3.steps
            .iter()
            .find(|s| s.id == "xml_sink")
            .expect("x")
            .records_in,
        3
    );
    assert_eq!(
        r3.steps
            .iter()
            .find(|s| s.id == "json_sink")
            .expect("j")
            .records_in,
        3
    );

    // Pipeline 4: get_file_names -> zip_file
    let p4 = r#"
apiVersion: smeltd/v1
kind: Pipeline
name: p4_list_and_zip
nodes:
  - id: list
    type: get_file_names
    paths:
      - { path: out }
  - id: pack
    type: zip_file
    source_field: filename
    target_file: bundle.zip
links:
  - { from: list, to: pack }
"#;
    let r4 = run_yaml(&dir, p4).await;
    assert_eq!(r4.status, RunStatus::Succeeded, "{:?}", r4.first_error());
    let zf = std::fs::File::open(dir.join("bundle.zip")).expect("open zip");
    let zr = zip::ZipArchive::new(zf).expect("read zip");
    assert_eq!(zr.len(), 3);

    let _ = std::fs::remove_dir_all(&dir);
}

/// Chains `data_grid` -> `javascript` (with error link) -> `python_executor` -> `dummy`.
#[tokio::test]
async fn scripting_js_and_python_pipeline_e2e() {
    let dir = folder("scripting");
    let yaml = r#"
apiVersion: smeltd/v1
kind: Pipeline
name: js_py_chain
nodes:
  - id: src
    type: data_grid
    fields:
      - { name: id, type: integer }
      - { name: label }
    rows:
      - [1, "ok"]
      - [2, "boom"]
      - [3, "ok"]
  - id: js
    type: javascript
    script: |
      function process(r) {
        if (r.label === "boom") throw new Error("rejected by js");
        return { step1: r.id * 10 };
      }
    fields:
      - { name: step1, type: integer }
  - id: py
    type: python_executor
    script: |
      def process(r):
          return {"step2": r["step1"] + 1}
    fields:
      - { name: step2, type: integer }
  - id: good
    type: dummy
  - id: bad
    type: dummy
links:
  - { from: src, to: js }
  - { from: js, to: py }
  - { from: js, to: bad, kind: error }
  - { from: py, to: good }
"#;
    let r = run_yaml(&dir, yaml).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(
        r.steps
            .iter()
            .find(|s| s.id == "good")
            .expect("g")
            .records_in,
        2
    );
    assert_eq!(
        r.steps
            .iter()
            .find(|s| s.id == "bad")
            .expect("b")
            .records_in,
        1
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Chains database & DW Phase-3 nodes (`combination_lookup_update`,
/// `dimension_lookup_update`, `synchronize_after_merge`, `mysql_bulk_loader`,
/// `postgresql_bulk_loader`, `database_join`, `dynamic_sql_record`,
/// `execute_record_sql_script`, `table_compare`) end-to-end on SQLite.
#[tokio::test]
async fn database_dw_and_bulk_pipeline_e2e() {
    let dir = folder("db_dw");
    let lite = LiteFile::new(
        "p3_e2e_dw",
        "dwh",
        "CREATE TABLE junk (jk INTEGER PRIMARY KEY, flag TEXT);
         CREATE TABLE dim (dk INTEGER PRIMARY KEY, version INTEGER, date_from TEXT, date_to TEXT, cid INTEGER, city TEXT);
         CREATE TABLE synced (cid INTEGER PRIMARY KEY, city TEXT);
         CREATE TABLE bulk_a (cid INTEGER PRIMARY KEY, city TEXT);
         CREATE TABLE bulk_b (cid INTEGER PRIMARY KEY, city TEXT);
         CREATE TABLE audit (msg TEXT);",
    )
    .await;
    std::fs::write(
        dir.join("connections/dwh.yaml"),
        lite.server.connection.to_string(),
    )
    .expect("write conn");

    // Pipeline 1: DW dimensions & merge into SQLite.
    let p1 = r#"
apiVersion: smeltd/v1
kind: Pipeline
name: dw_load
nodes:
  - id: src
    type: data_grid
    fields:
      - { name: cid, type: integer }
      - { name: city }
      - { name: flag }
      - { name: op }
    rows:
      - [1, "Jakarta", "VIP", "new"]
      - [2, "Bandung", "STD", "new"]
  - id: combo
    type: combination_lookup_update
    connection: dwh
    table: junk
    keys: [{ name: flag }]
    technical_key: jk
    transaction: false
  - id: dim
    type: dimension_lookup_update
    connection: dwh
    table: dim
    keys: [{ name: cid }]
    technical_key: dk
    fields: [{ name: city, update: insert }]
    transaction: false
  - id: sync
    type: synchronize_after_merge
    connection: dwh
    table: synced
    operation_field: op
    keys: [{ name: cid }]
    fields: [{ name: city }]
    transaction: false
  - id: done
    type: dummy
links:
  - { from: src, to: combo }
  - { from: combo, to: dim }
  - { from: dim, to: sync }
  - { from: sync, to: done }
"#;
    let r1 = run_yaml(&dir, p1).await;
    assert_eq!(r1.status, RunStatus::Succeeded, "{:?}", r1.first_error());

    // Pipeline 2: mysql_bulk_loader populates bulk_a from synced.
    let p2 = r#"
apiVersion: smeltd/v1
kind: Pipeline
name: bulk_a_load
nodes:
  - id: src
    type: table_input
    connection: dwh
    sql: "SELECT cid, city FROM synced ORDER BY cid"
  - id: my_bulk
    type: mysql_bulk_loader
    connection: dwh
    table: bulk_a
    load_action: replace
    fields: [{ name: cid }, { name: city }]
  - id: done
    type: dummy
links:
  - { from: src, to: my_bulk }
  - { from: my_bulk, to: done }
"#;
    let r2 = run_yaml(&dir, p2).await;
    assert_eq!(r2.status, RunStatus::Succeeded, "{:?}", r2.first_error());

    // Pipeline 3: postgresql_bulk_loader populates bulk_b from synced.
    let p3 = r#"
apiVersion: smeltd/v1
kind: Pipeline
name: bulk_b_load
nodes:
  - id: src
    type: table_input
    connection: dwh
    sql: "SELECT cid, city FROM synced ORDER BY cid"
  - id: pg_bulk
    type: postgresql_bulk_loader
    connection: dwh
    table: bulk_b
    load_action: truncate
    fields: [{ name: cid }, { name: city }]
  - id: done
    type: dummy
links:
  - { from: src, to: pg_bulk }
  - { from: pg_bulk, to: done }
"#;
    let r3 = run_yaml(&dir, p3).await;
    assert_eq!(r3.status, RunStatus::Succeeded, "{:?}", r3.first_error());

    // Pipeline 4: database_join -> dynamic_sql_record -> execute_record_sql_script -> table_compare.
    let p4 = r#"
apiVersion: smeltd/v1
kind: Pipeline
name: query_and_compare
nodes:
  - id: src
    type: data_grid
    fields:
      - { name: cid, type: integer }
      - { name: dyn_q }
      - { name: exec_q }
    rows:
      - [1, "SELECT 'ok' AS tag", "INSERT INTO audit VALUES ('r1')"]
      - [2, "SELECT 'ok' AS tag", "INSERT INTO audit VALUES ('r2')"]
  - id: db_join
    type: database_join
    connection: dwh
    sql: "SELECT city AS joined_city FROM synced WHERE cid = ?"
    params: [{ name: cid }]
  - id: dyn_sql
    type: dynamic_sql_record
    connection: dwh
    sql_field: dyn_q
  - id: row_sql
    type: execute_record_sql_script
    connection: dwh
    sql_field: exec_q
  - id: cmp
    type: table_compare
    reference_connection: dwh
    reference_table: bulk_a
    compare_table: bulk_b
    key_fields: [cid]
  - id: done
    type: dummy
links:
  - { from: src, to: db_join }
  - { from: db_join, to: dyn_sql }
  - { from: dyn_sql, to: row_sql }
  - { from: row_sql, to: cmp }
  - { from: cmp, to: done }
"#;
    let r = run_yaml(&dir, p4).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(
        r.steps
            .iter()
            .find(|s| s.id == "done")
            .expect("done")
            .records_in,
        2
    );
    assert_eq!(
        texts(&lite.server, "SELECT msg FROM audit ORDER BY rowid").await,
        vec!["r1", "r2"]
    );
    assert_eq!(
        texts(&lite.server, "SELECT CAST(COUNT(*) AS TEXT) FROM bulk_a").await,
        vec!["2"]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Chains `data_grid` -> `http_client` -> `http_post` -> `rest_client_step` against a loopback HTTP server.
#[tokio::test]
async fn http_nodes_pipeline_e2e() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let srv = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                while let Ok(n) = sock.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    if sock
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            });
        }
    });

    let dir = folder("http");
    let yaml = format!(
        r#"
apiVersion: smeltd/v1
kind: Pipeline
name: http_chain
nodes:
  - id: src
    type: data_grid
    fields:
      - {{ name: id, type: integer }}
      - {{ name: payload }}
    rows:
      - [1, "a"]
      - [2, "b"]
  - id: get_step
    type: http_client
    url: "http://{addr}/get"
    query: [{{ field: id }}]
    result_field: get_body
    status_field: get_status
  - id: post_step
    type: http_post
    url: "http://{addr}/post"
    body_field: payload
    result_field: post_body
    status_field: post_status
  - id: rest_step
    type: rest_client_step
    url: "http://{addr}/put"
    method: PUT
    body_field: payload
    result_field: rest_body
    status_field: rest_status
  - id: done
    type: dummy
links:
  - {{ from: src, to: get_step }}
  - {{ from: get_step, to: post_step }}
  - {{ from: post_step, to: rest_step }}
  - {{ from: rest_step, to: done }}
"#
    );
    let r = run_yaml(&dir, &yaml).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(
        r.steps
            .iter()
            .find(|s| s.id == "done")
            .expect("done")
            .records_in,
        2
    );
    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

/// Writes CSV via `s3_file_output` and reads it back via `s3_csv_input` against RustFS (S3).
#[tokio::test]
async fn s3_roundtrip_pipeline_e2e() {
    let (host, port) = crate::nodes::testservers::rustfs();
    let (ak, sk) = crate::nodes::testservers::RUSTFS_LOGIN;
    let dir = folder("s3_rt");
    std::fs::create_dir_all(dir.join("storages")).expect("mkdir storages");
    std::fs::write(
        dir.join("storages/lake.yaml"),
        format!(
            "type: s3\nregion: us-east-1\nendpoint: \"http://{host}:{port}\"\naccess_key_id: {ak}\nsecret_access_key: {sk}\n"
        ),
    )
    .expect("write storage");
    let key = format!("p3_e2e/{}/orders.csv", uuid::Uuid::now_v7());

    let p_write = format!(
        r#"
apiVersion: smeltd/v1
kind: Pipeline
name: s3_write
nodes:
  - id: src
    type: data_grid
    fields:
      - {{ name: id, type: integer }}
      - {{ name: item }}
    rows:
      - [1, "alpha"]
      - [2, "beta"]
      - [3, "gamma"]
  - id: out
    type: s3_file_output
    bucket: smeltd
    key: "{key}"
    storage: lake
    header: true
  - id: done
    type: dummy
links:
  - {{ from: src, to: out }}
  - {{ from: out, to: done }}
"#
    );
    let r1 = run_yaml(&dir, &p_write).await;
    assert_eq!(r1.status, RunStatus::Succeeded, "{:?}", r1.first_error());

    let p_read = format!(
        r#"
apiVersion: smeltd/v1
kind: Pipeline
name: s3_read
nodes:
  - id: src
    type: s3_csv_input
    bucket: smeltd
    key: "{key}"
    storage: lake
    header: true
    fields:
      - {{ name: id, type: integer }}
      - {{ name: item }}
  - id: done
    type: dummy
links:
  - {{ from: src, to: done }}
"#
    );
    let r2 = run_yaml(&dir, &p_read).await;
    assert_eq!(r2.status, RunStatus::Succeeded, "{:?}", r2.first_error());
    assert_eq!(
        r2.steps
            .iter()
            .find(|s| s.id == "done")
            .expect("done")
            .records_in,
        3
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Produces records with `kafka_producer` and consumes them back with `kafka_consumer` via Redpanda.
#[tokio::test]
async fn kafka_roundtrip_pipeline_e2e() {
    let (host, port) = crate::nodes::testservers::kafka();
    let broker = format!("{host}:{port}");
    let topic = format!("smeltd_p3_e2e_{}", uuid::Uuid::now_v7().simple());
    let dir = folder("kafka_rt");

    // Pre-create topic via rskafka controller so single-partition produce/consume is deterministic.
    let client = rskafka::client::ClientBuilder::new(vec![broker.clone()])
        .build()
        .await
        .expect("kafka client");
    client
        .controller_client()
        .expect("controller")
        .create_topic(topic.clone(), 1, 1, 5_000)
        .await
        .expect("create topic");

    let p_prod = format!(
        r#"
apiVersion: smeltd/v1
kind: Pipeline
name: kafka_pub
nodes:
  - id: src
    type: data_grid
    fields:
      - {{ name: k }}
      - {{ name: msg }}
    rows:
      - ["k1", "hello"]
      - ["k2", "world"]
      - ["k3", "smeltd"]
  - id: pub
    type: kafka_producer
    brokers: ["{broker}"]
    topic: "{topic}"
    key_field: k
    message_field: msg
    compression: snappy
  - id: done
    type: dummy
links:
  - {{ from: src, to: pub }}
  - {{ from: pub, to: done }}
"#
    );
    let r1 = run_yaml(&dir, &p_prod).await;
    assert_eq!(r1.status, RunStatus::Succeeded, "{:?}", r1.first_error());

    let p_cons = format!(
        r#"
apiVersion: smeltd/v1
kind: Pipeline
name: kafka_sub
nodes:
  - id: sub
    type: kafka_consumer
    brokers: ["{broker}"]
    topic: "{topic}"
    start_offset: earliest
    max_records: 3
  - id: done
    type: dummy
links:
  - {{ from: sub, to: done }}
"#
    );
    let r2 = run_yaml(&dir, &p_cons).await;
    assert_eq!(r2.status, RunStatus::Succeeded, "{:?}", r2.first_error());
    assert_eq!(
        r2.steps
            .iter()
            .find(|s| s.id == "done")
            .expect("done")
            .records_in,
        3
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Runs `mysql_bulk_loader` against real MySQL and `call_db_procedure` + `postgresql_bulk_loader`
/// against real PostgreSQL through YAML pipelines.
#[tokio::test]
async fn mysql_and_postgres_bulk_and_proc_pipeline_e2e() {
    use crate::nodes::testservers::{mysql, setup, texts};

    let dir = folder("my_pg_bulk");

    // 1. MySQL bulk loader
    let my = mysql();
    setup(
        my,
        "DROP TABLE IF EXISTS e2e_p3_my_bulk;
         CREATE TABLE e2e_p3_my_bulk (id INT PRIMARY KEY, city VARCHAR(64));",
    )
    .await;
    std::fs::write(dir.join("connections/my.yaml"), my.connection.to_string()).expect("my conn");
    let p_my = r#"
apiVersion: smeltd/v1
kind: Pipeline
name: my_bulk_e2e
nodes:
  - id: src
    type: data_grid
    fields:
      - { name: id, type: integer }
      - { name: city }
    rows:
      - [1, "Jakarta"]
      - [2, "Surabaya"]
  - id: load
    type: mysql_bulk_loader
    connection: my
    table: e2e_p3_my_bulk
    load_action: replace
    fields: [{ name: id }, { name: city }]
  - id: done
    type: dummy
links:
  - { from: src, to: load }
  - { from: load, to: done }
"#;
    let rm = run_yaml(&dir, p_my).await;
    assert_eq!(rm.status, RunStatus::Succeeded, "{:?}", rm.first_error());
    assert_eq!(
        texts(my, "SELECT city FROM e2e_p3_my_bulk ORDER BY id").await,
        vec!["Jakarta", "Surabaya"]
    );

    // 2. PostgreSQL call_db_procedure + postgresql_bulk_loader (COPY FROM STDIN)
    let mut pg_conn = crate::nodes::postgres::testdb::login();
    pg_conn["type"] = serde_json::json!("postgres");
    pg_conn["name"] = serde_json::json!("pg");
    crate::nodes::postgres::testdb::seed(
        "DROP TABLE IF EXISTS e2e_p3_pg_bulk;
         CREATE TABLE e2e_p3_pg_bulk (id INT PRIMARY KEY, doubled INT);
         CREATE OR REPLACE FUNCTION e2e_p3_double(x INT) RETURNS INT LANGUAGE SQL AS 'SELECT x * 2';",
    )
    .await;
    std::fs::write(dir.join("connections/pg.yaml"), pg_conn.to_string()).expect("pg conn");
    let p_pg = r#"
apiVersion: smeltd/v1
kind: Pipeline
name: pg_proc_bulk_e2e
nodes:
  - id: src
    type: data_grid
    fields:
      - { name: id, type: integer }
    rows:
      - [10]
      - [25]
  - id: proc
    type: call_db_procedure
    connection: pg
    procedure: e2e_p3_double
    args:
      - { field: id, direction: in }
    result: doubled
  - id: load
    type: postgresql_bulk_loader
    connection: pg
    table: e2e_p3_pg_bulk
    load_action: truncate
    fields: [{ name: id }, { name: doubled }]
  - id: done
    type: dummy
links:
  - { from: src, to: proc }
  - { from: proc, to: load }
  - { from: load, to: done }
"#;
    let rp = run_yaml(&dir, p_pg).await;
    assert_eq!(rp.status, RunStatus::Succeeded, "{:?}", rp.first_error());
    assert_eq!(
        crate::nodes::postgres::testdb::texts(
            "SELECT doubled::TEXT FROM e2e_p3_pg_bulk ORDER BY id"
        )
        .await,
        vec!["20", "50"]
    );

    let _ = std::fs::remove_dir_all(&dir);
}
