//! Tests for the shared HTTP engine and `http_client`, `http_post`, and
//! `rest_client_step`.

use std::sync::Arc;

use arrow_array::{Array as _, ArrayRef, Int64Array, RecordBatch, StringArray};
use serde_json::json;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;

use super::*;
use crate::nodes::http_client::{HttpClient, HttpClientConfig};
use crate::nodes::http_post::{HttpPost, HttpPostConfig};
use crate::nodes::rest_client_step::{RestClientStep, RestClientStepConfig};
use crate::nodes::testing::{collect, config};
use crate::pipeline::run_detached_rejecting;
use crate::registry::NodeSpec as _;

/// Tiny local HTTP/1.1 echo server bound to `127.0.0.1:0`.
/// Returns `404` for paths starting with `/err`, else `200` with
/// `<METHOD> <PATH> | <BODY>` and echoes `X-Echo: ok`.
async fn echo_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                if n == 0 {
                    return;
                }
                let req = String::from_utf8_lossy(&buf[..n]);
                let first = req.lines().next().unwrap_or("");
                let mut parts = first.split_whitespace();
                let method = parts.next().unwrap_or("GET");
                let path = parts.next().unwrap_or("/");
                let body = req.split_once("\r\n\r\n").map_or("", |(_, b)| b);
                let (code, reason) = if path.starts_with("/err") {
                    (404, "Not Found")
                } else {
                    (200, "OK")
                };
                let resp_body = format!("{method} {path} | {body}");
                let resp = format!(
                    "HTTP/1.1 {code} {reason}\r\nContent-Length: {}\r\nX-Echo: ok\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    format!("http://{addr}")
}

/// Extracts string column `name` from the first batch.
fn strings(b: &RecordBatch, name: &str) -> Vec<String> {
    let c = b
        .column_by_name(name)
        .expect("col")
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("utf8");
    (0..c.len()).map(|i| c.value(i).to_owned()).collect()
}

/// Extracts i64 column `name` from the first batch.
fn ints(b: &RecordBatch, name: &str) -> Vec<i64> {
    let c = b
        .column_by_name(name)
        .expect("col")
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("i64");
    c.values().to_vec()
}

/// `http_client` performs GET with query params, headers, auth, timing, and concurrency.
#[tokio::test]
async fn http_client_gets_with_query_and_metadata() {
    let base = echo_server().await;
    let node = HttpClient::build(config(json!({
        "url": format!("{base}/items"),
        "query": [{ "field": "id", "name": "q" }],
        "headers": [{ "name": "X-Test", "value": "1" }],
        "auth": { "type": "bearer", "token": "tok" },
        "result_field": "body",
        "status_field": "code",
        "response_time_field": "ms",
        "response_headers_field": "hdrs",
        "concurrency": 2
    })))
    .expect("build");
    let batch =
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef)])
            .expect("batch");
    let out = collect(node, vec![batch]).await.expect("runs");
    assert_eq!(
        strings(&out[0], "body"),
        ["GET /items?q=10 | ", "GET /items?q=20 | "]
    );
    assert_eq!(ints(&out[0], "code"), [200, 200]);
    assert_eq!(ints(&out[0], "ms").len(), 2);
    assert!(strings(&out[0], "hdrs")[0].contains("\"x-echo\":\"ok\""));
}

/// `http_post` sends raw JSON bodies and URL-encoded forms.
#[tokio::test]
async fn http_post_body_and_form() {
    let base = echo_server().await;
    let node = HttpPost::build(config(json!({
        "url": format!("{base}/events"),
        "body_field": "payload",
        "status_field": "status"
    })))
    .expect("build");
    let batch = RecordBatch::try_from_iter([(
        "payload",
        Arc::new(StringArray::from(vec!["{\"a\":1}"])) as ArrayRef,
    )])
    .expect("batch");
    let out = collect(node, vec![batch]).await.expect("runs");
    assert_eq!(strings(&out[0], "result"), ["POST /events | {\"a\":1}"]);
    assert_eq!(ints(&out[0], "status"), [200]);

    let form_node = HttpPost::build(config(json!({
        "url": format!("{base}/form"),
        "form": [{ "field": "k" }]
    })))
    .expect("build");
    let fb =
        RecordBatch::try_from_iter([("k", Arc::new(StringArray::from(vec!["v1"])) as ArrayRef)])
            .expect("batch");
    let out = collect(form_node, vec![fb]).await.expect("runs");
    assert_eq!(strings(&out[0], "result"), ["POST /form | k=v1"]);
}

/// `rest_client_step` supports dynamic `method_field`, `url_field`, `fail_on_status`, and error-link routing.
#[tokio::test]
async fn rest_client_dynamic_method_and_rejections() {
    let base = echo_server().await;
    let node = RestClientStep::build(config(json!({
        "method_field": "m",
        "url_field": "u",
        "body_field": "b",
        "fail_on_status": true,
        "status_field": "code"
    })))
    .expect("build");
    let batch = RecordBatch::try_from_iter([
        (
            "m",
            Arc::new(StringArray::from(vec![
                Some("PUT"),
                Some("GET"),
                Some("BOGUS"),
                Some("DELETE"),
            ])) as ArrayRef,
        ),
        (
            "u",
            Arc::new(StringArray::from(vec![
                Some(format!("{base}/ok")),
                Some(format!("{base}/err")),
                Some(format!("{base}/ok")),
                None,
            ])) as ArrayRef,
        ),
        (
            "b",
            Arc::new(StringArray::from(vec![Some("hi"), None, None, None])) as ArrayRef,
        ),
    ])
    .expect("batch");
    let d = run_detached_rejecting(node, Some(vec![batch]), Vec::new(), &[])
        .await
        .expect("runs");
    assert_eq!(d.records_out, 1);
    assert_eq!(d.records_error, 3);
    assert_eq!(strings(&d.batches[0], "result"), ["PUT /ok | hi"]);
}

/// Config validation and secret redaction across all three HTTP nodes.
#[test]
fn checks_http_configs_and_redacts_secrets() {
    let auth = HttpAuth::Bearer {
        token: "super-secret".into(),
    };
    assert!(!format!("{auth:?}").contains("super-secret"));
    let basic = HttpAuth::Basic {
        user: "u".into(),
        password: Some("pw".into()),
    };
    assert!(!format!("{basic:?}").contains("pw"));

    assert!(HttpClient::build(config(json!({}))).is_err());
    assert!(HttpClient::build(config(json!({ "url": "http://a", "url_field": "u" }))).is_err());
    assert!(HttpClient::build(config(json!({ "url": "http://a", "concurrency": 0 }))).is_err());
    assert!(
        HttpPost::build(config(json!({
            "url": "http://a", "body_field": "b", "form": [{ "field": "k" }]
        })))
        .is_err()
    );
    assert!(
        RestClientStep::build(config(json!({
            "url": "http://a", "method": "GET", "method_field": "m"
        })))
        .is_err()
    );
    assert!(
        serde_json::from_value::<HttpClientConfig>(json!({ "url": "http://a", "nope": 1 }))
            .is_err()
    );
    assert!(
        serde_json::from_value::<HttpPostConfig>(json!({ "url": "http://a", "nope": 1 })).is_err()
    );
    assert!(
        serde_json::from_value::<RestClientStepConfig>(json!({ "url": "http://a", "nope": 1 }))
            .is_err()
    );
}
