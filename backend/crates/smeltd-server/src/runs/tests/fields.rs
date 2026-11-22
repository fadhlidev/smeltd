//! `POST /fields`: the fields one node sends, sampled through the router.

use axum::http::{Method, StatusCode};
use serde_json::{Value, json};

use super::Server;

/// `POST /fields` with `body`.
async fn fields(s: &Server, body: &Value) -> (StatusCode, Value) {
    s.call(Method::POST, "/api/v1/fields", body).await
}

/// A source, a computed field and a filter with two outputs.
const FLOW: &str = "apiVersion: smeltd/v1\nkind: Pipeline\nname: f\nnodes:
  - id: grid
    type: data_grid
    fields: [{ name: n, type: integer }, { name: s, type: string }]
    rows: [[1, a], [2, b]]
  - { id: f, type: filter_records, condition: { field: n, op: gt, value: 9 } }
  - { id: yes, type: dummy }
  - { id: no, type: dummy }
links:
  - { from: grid, to: f }
  - { from: f, to: yes, port: \"true\" }
  - { from: f, to: no, port: \"false\" }
";

/// The fields of a node come in order with their types; only the node
/// and what feeds it run.
#[tokio::test]
async fn samples_fields() {
    let s = Server::new("fields-ok");
    let (status, b) = fields(&s, &json!({ "definition": FLOW, "node": "grid" })).await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(b["node"], "grid");
    assert_eq!(b["known"], true);
    assert_eq!(
        b["fields"],
        json!([
            { "name": "n", "type": "Int64", "nullable": true },
            { "name": "s", "type": "Utf8", "nullable": true },
        ])
    );
    assert_eq!(b["steps"].as_array().map(Vec::len), Some(1), "{b}");
    assert!(b.get("error").is_none());
    assert!(b.get("records").is_none(), "{b}");
    let (_, b) = fields(
        &s,
        &json!({ "definition": FLOW, "node": "f", "port": "false" }),
    )
    .await;
    assert_eq!(b["known"], true, "{b}");
    assert_eq!(b["fields"][1]["name"], "s");
}

/// A node that sends no record leaves the fields unknown, not wrong.
#[tokio::test]
async fn unknown_without_records() {
    let s = Server::new("fields-none");
    let empty = FLOW.replace("rows: [[1, a], [2, b]]", "rows: []");
    let (status, b) = fields(&s, &json!({ "definition": empty, "node": "grid" })).await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(b["known"], false, "{b}");
    assert_eq!(b["fields"], json!([]));
}

/// Request problems are those of a preview: bad node, port or body.
#[tokio::test]
async fn refuses_bad_requests() {
    let s = Server::new("fields-bad");
    let (status, b) = fields(&s, &json!({ "definition": FLOW, "node": "nope" })).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{b}");
    let (status, b) = fields(&s, &json!({ "definition": FLOW, "node": "f" })).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{b}");
    let (status, _) = fields(
        &s,
        &json!({ "definition": FLOW, "node": "grid", "limit": 5 }),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}
