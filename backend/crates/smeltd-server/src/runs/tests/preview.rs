//! `POST /preview`: records of one node, through the router.

use axum::http::{Method, StatusCode};
use serde_json::{Value, json};

use super::{Server, issues, pipeline};

/// `POST /preview` with `body`.
async fn preview(s: &Server, body: &Value) -> (StatusCode, Value) {
    s.call(Method::POST, "/api/v1/preview", body).await
}

/// A source of records with a null and a filter with two outputs.
const ROUTED: &str = "apiVersion: smeltd/v1\nkind: Pipeline\nname: r\nnodes:
  - id: grid
    type: data_grid
    fields: [{ name: n, type: integer }, { name: s, type: string }]
    rows: [[1, a], [2, null], [3, c]]
  - { id: f, type: filter_records, condition: { field: n, op: gt, value: 1 } }
  - { id: yes, type: dummy }
  - { id: no, type: dummy }
links:
  - { from: grid, to: f }
  - { from: f, to: yes, port: \"true\" }
  - { from: f, to: no, port: \"false\" }
";

/// Records come back as objects with columns typed, nulls kept; a short
/// output is complete and only upstream nodes appear in `steps`.
#[tokio::test]
async fn previews_a_node() {
    let s = Server::new("preview-ok");
    let (status, b) = preview(
        &s,
        &json!({ "definition": ROUTED, "node": "f", "port": "true" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(b["node"], "f");
    assert_eq!(
        b["records"],
        json!([{ "n": 2, "s": null }, { "n": 3, "s": "c" }])
    );
    assert_eq!(
        b["columns"][0],
        json!({ "name": "n", "type": "Int64", "nullable": true })
    );
    assert_eq!(b["complete"], true);
    assert_eq!(b["cancelled"], false);
    assert!(b.get("error").is_none());
    let ids: Vec<_> = b["steps"]
        .as_array()
        .expect("steps")
        .iter()
        .map(|s| s["id"].clone())
        .collect();
    assert_eq!(ids, ["grid", "f"]);
}

/// `limit` caps the records and the answer says there are more; a project
/// file works like an inline draft, and `${NAME}` takes `params`.
#[tokio::test]
async fn limits_and_reads_files() {
    let s = Server::new("preview-limit");
    s.write("p/a.pipeline.yaml", &pipeline("'${N}'"));
    let body =
        json!({ "path": "p/a.pipeline.yaml", "node": "g", "limit": 2, "params": { "N": 50 } });
    let (status, b) = preview(&s, &body).await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(b["records"].as_array().map(Vec::len), Some(2));
    assert_eq!(b["complete"], false);
    // No limit: the default, here more than there are.
    let (_, b) = preview(&s, &json!({ "definition": pipeline("5"), "node": "g" })).await;
    assert_eq!(
        (b["records"].as_array().map(Vec::len), &b["complete"]),
        (Some(5), &json!(true))
    );
    // Zero records: no columns either.
    let (_, b) = preview(&s, &json!({ "definition": pipeline("0"), "node": "g" })).await;
    assert_eq!(
        (&b["records"], &b["columns"]),
        (&json!([]), &json!([])),
        "{b}"
    );
}

/// Wrong node, port, kind or definition: 422 with issues, like the CLI.
#[tokio::test]
async fn bad_requests_are_422() {
    let s = Server::new("preview-bad");
    let cases = [
        (
            json!({ "definition": ROUTED, "node": "ff" }),
            "There is no node \"ff\". Did you mean \"f\"?",
        ),
        (
            json!({ "definition": ROUTED, "node": "f" }),
            "Node \"f\" has several outputs",
        ),
        (
            json!({ "definition": ROUTED, "node": "grid", "port": "x" }),
            "Node \"grid\" has a single output",
        ),
        (
            json!({ "definition": ROUTED, "node": "f", "port": "true", "errors": true }),
            "Pick a port",
        ),
        (
            json!({ "definition": "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks: [{ id: a, type: dummy }]\n", "node": "a" }),
            "Only pipelines can be previewed",
        ),
    ];
    for (body, want) in cases {
        let (status, b) = preview(&s, &body).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{b}");
        let msg = b["error"]["message"].as_str().unwrap_or_default();
        assert!(msg.contains(want), "{want}: {b}");
    }
    let (status, b) = preview(&s, &json!({ "definition": pipeline("lots"), "node": "g" })).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(issues(&b)[0]["location"]["line"].is_u64(), "{b}");
    let (status, _) = preview(&s, &json!({ "definition": ROUTED })).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "node is required");
    let (status, _) = preview(&s, &json!({ "path": "nope.pipeline.yaml", "node": "g" })).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// A node failing is a 200 with `error` and the failed step, so Studio
/// can show it next to the node.
#[tokio::test]
async fn node_failure_is_reported() {
    let s = Server::new("preview-fail");
    let failing = "apiVersion: smeltd/v1\nkind: Pipeline\nname: x\nnodes:
  - { id: g, type: generate_records, limit: 3 }
  - { id: stop, type: abort_pipeline }
links: [{ from: g, to: stop }]
";
    let (status, b) = preview(&s, &json!({ "definition": failing, "node": "stop" })).await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert!(b["error"]["summary"].is_string(), "{b}");
    let failed = b["steps"]
        .as_array()
        .expect("steps")
        .iter()
        .find(|s| s["status"] == "failed");
    assert_eq!(failed.map(|s| &s["id"]), Some(&json!("stop")), "{b}");
}

/// The records a node rejects (here: a duplicate) come with the error fields.
#[tokio::test]
async fn previews_error_records() {
    let s = Server::new("preview-errors");
    let src = "apiVersion: smeltd/v1\nkind: Pipeline\nname: e\nnodes:
  - id: grid
    type: data_grid
    fields: [{ name: n, type: string }]
    rows: [[a], [x], [a]]
  - { id: c, type: unique_rows_hash, fields: [n], reject_duplicates: true }
  - { id: dup, type: dummy }
links:
  - { from: grid, to: c }
  - { from: c, to: dup, kind: error }
";
    let (status, b) = preview(
        &s,
        &json!({ "definition": src, "node": "c", "errors": true }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{b}");
    let recs = b["records"].as_array().expect("records");
    assert_eq!(recs.len(), 1, "{b}");
    assert_eq!(recs[0]["n"], "a");
    assert!(
        recs[0].as_object().is_some_and(|o| o.len() > 1),
        "error fields: {b}"
    );
}
