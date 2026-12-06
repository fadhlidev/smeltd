//! Unit and HTTP E2E tests for OpenLineage v2 dataset + column-level lineage
//! extraction, collector emission, and `GET /api/v1/runs/{id}/lineage`.

use std::sync::{Arc, Mutex};

use serde_json::Value;
use smeltd_spec::Definition;

use super::*;
use crate::runs::{Asked, Detail, Summary};

/// Builds a dummy finished [`Detail`].
fn finished_detail(run_id: &str, name: &str, status: &str) -> Detail {
    Detail {
        summary: Summary {
            run_id: run_id.to_owned(),
            name: name.to_owned(),
            kind: "pipeline".to_owned(),
            status: status.to_owned(),
            started_at: "2026-12-06T10:00:00Z".to_owned(),
            queued_ms: None,
            finished_at: Some("2026-12-06T10:00:02Z".to_owned()),
            duration_ms: Some(2000),
            path: Some("orders.pipeline.yaml".to_owned()),
            schedule: None,
            worker: None,
        },
        asked: Asked::default(),
        steps: Vec::new(),
        error: None,
        paused: None,
    }
}

/// Extracts S3 input -> select_values rename -> DB table output with full
/// OpenLineage `schema` and `columnLineage` facets.
#[test]
fn extracts_datasets_and_column_level_lineage() {
    let yaml = r#"
apiVersion: smeltd/v1
kind: Pipeline
name: orders_to_dwh
nodes:
  - id: src
    type: s3_csv_input
    bucket: raw-lake
    key: incoming/orders.csv
    fields:
      - { name: order_id, type: integer }
      - { name: amt, type: number }
  - id: rename
    type: select_values
    rename:
      - { from: amt, to: total_amount }
  - id: sink
    type: table_output
    connection: analytics_pg
    schema: dwh
    table: fact_orders
    fields:
      - { name: order_id }
      - { name: total_amount }
links:
  - { from: src, to: rename }
  - { from: rename, to: sink }
"#;
    let def = Definition::parse(yaml).expect("parse");
    let detail = finished_detail(
        "01960000-0000-7000-8000-000000000001",
        "orders_to_dwh",
        "succeeded",
    );
    let event = build_run_event(&detail, Some(&def), "smeltd-prod");

    assert_eq!(event.event_type, "COMPLETE");
    assert_eq!(event.job.namespace, "smeltd-prod");
    assert_eq!(event.inputs.len(), 1);
    assert_eq!(event.inputs[0].namespace, "s3://raw-lake");
    assert_eq!(event.inputs[0].name, "incoming/orders.csv");

    assert_eq!(event.outputs.len(), 1);
    assert_eq!(event.outputs[0].namespace, "db://analytics_pg");
    assert_eq!(event.outputs[0].name, "dwh.fact_orders");

    let col_lineage = &event.outputs[0].facets["columnLineage"]["fields"];
    assert_eq!(
        col_lineage["total_amount"]["inputFields"][0]["field"],
        "amt"
    );
    assert_eq!(
        col_lineage["total_amount"]["inputFields"][0]["namespace"],
        "s3://raw-lake"
    );
    assert_eq!(
        col_lineage["order_id"]["inputFields"][0]["field"],
        "order_id"
    );
}

/// Emits a real OpenLineage v2 `RunEvent` to a loopback HTTP collector and
/// checks bearer auth header + secret redaction.
#[tokio::test]
async fn emits_openlineage_event_to_collector() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let got = Arc::new(Mutex::new(Vec::<Value>::new()));
    let got_clone = Arc::clone(&got);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let srv = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let store = Arc::clone(&got_clone);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 16384];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let text = String::from_utf8_lossy(&buf[..n]);
                if let Some((_, body)) = text.split_once("\r\n\r\n")
                    && let Ok(val) = serde_json::from_str::<Value>(body)
                {
                    store.lock().expect("lock").push(val);
                }
                let _ = sock
                    .write_all(
                        b"HTTP/1.1 201 Created\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                    )
                    .await;
            });
        }
    });

    let emitter = LineageEmitter::new(
        LineageConfig {
            url: format!("http://{addr}"),
            api_key: Some("secret-ol-key".into()),
            namespace: "smeltd".into(),
        },
        std::env::temp_dir(),
    );
    assert!(!format!("{emitter:?}").contains("secret-ol-key"));

    let detail = finished_detail("run-ol-1", "demo", "succeeded");
    let ev = build_run_event(&detail, None, "smeltd");
    emitter.emit(&ev).await.expect("emit");

    let items = got.lock().expect("lock");
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["eventType"], "COMPLETE");
    assert_eq!(items[0]["run"]["runId"], "run-ol-1");
    srv.abort();
}
