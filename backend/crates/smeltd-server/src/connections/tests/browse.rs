//! Reaching databases through the API: tests, tables and previews, with
//! values from params and secrets never shown.

use axum::http::StatusCode;
use serde_json::json;

use super::{Server, summaries};

/// Shop database: two tables, one with a few records.
const SHOP: &str = "CREATE TABLE orders (id INTEGER, item TEXT, price REAL);
    INSERT INTO orders VALUES (1, 'tea', 2.5), (2, 'cake', NULL), (3, 'jam', 4.0);
    CREATE TABLE \"odd name\" (x INTEGER);";

/// A server with `shop.db` and the connection `shop` to it.
async fn shop(test: &str) -> Server {
    let s = Server::new(test);
    s.sqlite("shop.db", SHOP).await;
    s.write("connections/shop.yaml", "type: sqlite\ndatabase: ${DB}\n");
    s
}

/// Testing a saved connection or a draft reports the server version;
/// a database that can't be opened is `ok: false`.
#[tokio::test]
async fn tests_connections() {
    let s = shop("conn-test").await;
    let (status, b) = s
        .post(
            "/api/v1/connections/test",
            &json!({ "name": "shop", "params": { "DB": "shop.db" } }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(b["ok"], true, "{b}");
    assert!(
        b["version"].as_str().is_some_and(|v| v.starts_with('3')),
        "{b}"
    );
    let draft = json!({ "keys": { "type": "sqlite", "database": "shop.db" } });
    let (_, b) = s.post("/api/v1/connections/test", &draft).await;
    assert_eq!(b["ok"], true, "{b}");
    let gone = json!({ "keys": { "type": "sqlite", "database": "no/such/dir/x.db" } });
    let (status, b) = s.post("/api/v1/connections/test", &gone).await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(b["ok"], false, "{b}");
    assert!(b["error"]["summary"].is_string(), "{b}");
}

/// Test requests name exactly one connection, with values for it.
#[tokio::test]
async fn refuses_bad_tests() {
    let s = shop("conn-test-bad").await;
    for body in [json!({}), json!({ "name": "shop", "keys": {} })] {
        let (status, b) = s.post("/api/v1/connections/test", &body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{b}");
    }
    let (status, b) = s
        .post("/api/v1/connections/test", &json!({ "name": "shop" }))
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{b}");
    assert!(summaries(&b).iter().any(|m| m.contains("DB")), "{b}");
    let (status, b) = s
        .post("/api/v1/connections/test", &json!({ "name": "nope" }))
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{b}");
    let draft = json!({ "keys": { "type": "sqlite", "password": "pw" } });
    let (status, b) = s.post("/api/v1/connections/test", &draft).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{b}");
    let (status, _) = s
        .post(
            "/api/v1/connections/test",
            &json!({ "name": "shop", "env": "x" }),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// Secret values put into a connection never reach an answer.
#[tokio::test]
async fn hides_secrets() {
    let s = Server::with_secret("conn-secret", "DBFILE", "zz-hidden-9");
    s.write(
        "connections/s.yaml",
        "type: sqlite\ndatabase: \"${secret:DBFILE}/x.db\"\n",
    );
    let (status, b) = s
        .post("/api/v1/connections/test", &json!({ "name": "s" }))
        .await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(b["ok"], false, "{b}");
    assert!(!b.to_string().contains("zz-hidden-9"), "{b}");
    let (status, b) = s.post("/api/v1/connections/s/tables", &json!({})).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{b}");
    assert_eq!(b["error"]["code"], "connection_failed");
    assert!(!b.to_string().contains("zz-hidden-9"), "{b}");
}

/// Tables list with their columns in order, typed as a run reads them.
#[tokio::test]
async fn lists_tables() {
    let s = shop("conn-tables").await;
    let uri = "/api/v1/connections/shop/tables";
    let (status, b) = s.post(uri, &json!({ "params": { "DB": "shop.db" } })).await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(
        b["tables"],
        json!([
            { "schema": "", "table": "odd name", "columns": [
                { "name": "x", "database_type": "INTEGER", "type": "integer" },
            ]},
            { "schema": "", "table": "orders", "columns": [
                { "name": "id", "database_type": "INTEGER", "type": "integer" },
                { "name": "item", "database_type": "TEXT", "type": "string" },
                { "name": "price", "database_type": "REAL", "type": "number" },
            ]},
        ])
    );
    s.write(
        "connections/plain.yaml",
        "type: sqlite\ndatabase: shop.db\n",
    );
    let (status, b) = s
        .send(
            axum::http::Method::POST,
            "/api/v1/connections/plain/tables",
            None,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(b["tables"].as_array().map(Vec::len), Some(2));
    let (status, _) = s.post("/api/v1/connections/-/tables", &json!({})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// A table preview reads the first records with the run's types, quoting
/// odd names; failures are a 200 with the error.
#[tokio::test]
async fn previews_tables() {
    let s = shop("conn-preview").await;
    let uri = "/api/v1/connections/shop/preview";
    let body = json!({ "table": "orders", "limit": 2, "params": { "DB": "shop.db" } });
    let (status, b) = s.post(uri, &body).await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(
        b["records"],
        json!([
            { "id": 1, "item": "tea", "price": 2.5 },
            { "id": 2, "item": "cake", "price": null },
        ])
    );
    assert_eq!(
        b["columns"][0],
        json!({ "name": "id", "type": "Int64", "nullable": true })
    );
    assert_eq!(b["complete"], false);
    let odd = json!({ "table": "odd name", "params": { "DB": "shop.db" } });
    let (status, b) = s.post(uri, &odd).await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(b["complete"], true, "{b}");
    let missing = json!({ "table": "nope", "params": { "DB": "shop.db" } });
    let (status, b) = s.post(uri, &missing).await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert!(
        b["error"]["detail"]
            .as_str()
            .unwrap_or_default()
            .contains("nope"),
        "{b}"
    );
    let (status, _) = s.post(uri, &json!({ "table": "orders" })).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}
