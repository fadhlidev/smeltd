//! Unit and HTTP E2E tests for Virtual Data Services (REST + DataFusion SQL).

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::json;
use smeltd_engine::secrets::StoreLocation;
use tower::ServiceExt;

use crate::files::Files;
use crate::project::Project;

use super::{
    DataService, DataServiceResult, DataServiceState, DataServiceStore, routes,
    validate_read_only_sql,
};

#[test]
fn rejects_non_select_or_multi_statement_sql() {
    assert!(validate_read_only_sql("SELECT * FROM orders").is_ok());
    assert!(validate_read_only_sql("WITH x AS (SELECT 1) SELECT * FROM x").is_ok());
    assert!(validate_read_only_sql("DROP TABLE orders").is_err());
    assert!(validate_read_only_sql("DELETE FROM orders").is_err());
    assert!(validate_read_only_sql("SELECT 1; DROP TABLE orders").is_err());
    assert!(validate_read_only_sql("   ").is_err());
}

#[tokio::test]
async fn data_service_rest_cache_and_virtual_sql_e2e() {
    let dir = std::env::temp_dir().join(format!("smeltd-ds-test-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).expect("create dir");
    std::fs::write(
        dir.join("orders.pipeline.yaml"),
        r#"
apiVersion: smeltd/v1
kind: Pipeline
name: orders_dataset
nodes:
  - id: src
    type: data_grid
    fields:
      - { name: id, type: integer }
      - { name: region }
      - { name: amount, type: integer }
    rows:
      - [1, "ID", 100]
      - [2, "SG", 250]
      - [3, "ID", 300]
      - [4, "MY", 50]
  - id: out
    type: dummy
links:
  - { from: src, to: out }
"#,
    )
    .expect("write pipeline");

    let project = Arc::new(Project::open(&dir).expect("project"));
    let files = Arc::new(Files::open(&dir).expect("files"));
    let store = Arc::new(DataServiceStore::for_project(&dir));
    let state = DataServiceState {
        store,
        project,
        files,
        secrets: StoreLocation::from_vars(|_| None),
    };
    let (app, _) = routes(state).split_for_parts();

    // 1. Register Data Service with 60s TTL cache.
    let svc = DataService {
        id: "orders_svc".to_string(),
        name: "Orders Virtual Dataset".to_string(),
        pipeline_path: "orders.pipeline.yaml".to_string(),
        output_node: Some("out".to_string()),
        env: None,
        cache_ttl_secs: 60,
        description: "Virtual orders table".to_string(),
        default_params: BTreeMap::new(),
    };
    let created = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/data-services")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_string(&svc).expect("json")))
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(created.status(), StatusCode::CREATED);

    // 2. REST query (cache miss, paginated limit=2 offset=1).
    let rest1 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/data-services/orders_svc/query?limit=2&offset=1")
                .body(Body::empty())
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(rest1.status(), StatusCode::OK);
    let r1: DataServiceResult =
        serde_json::from_slice(&rest1.into_body().collect().await.expect("b").to_bytes())
            .expect("json");
    assert!(!r1.cached);
    assert_eq!(r1.total, 4);
    assert_eq!(r1.rows.len(), 2);
    assert_eq!(r1.columns, vec!["id", "region", "amount"]);

    // 3. Second REST query hits the in-memory TTL cache!
    let rest2 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/data-services/orders_svc/query")
                .body(Body::empty())
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(rest2.status(), StatusCode::OK);
    let r2: DataServiceResult =
        serde_json::from_slice(&rest2.into_body().collect().await.expect("b").to_bytes())
            .expect("json");
    assert!(r2.cached);
    assert_eq!(r2.rows.len(), 4);

    // 4. Virtual SQL query via DataFusion over the cached dataset!
    let sql_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/data-services/orders_svc/sql")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "sql": "SELECT region, SUM(amount) AS total FROM orders_svc WHERE amount >= 100 GROUP BY region ORDER BY region ASC"
                    })
                    .to_string(),
                ))
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(sql_resp.status(), StatusCode::OK);
    let sq: DataServiceResult =
        serde_json::from_slice(&sql_resp.into_body().collect().await.expect("b").to_bytes())
            .expect("json");
    assert!(sq.cached);
    assert_eq!(sq.rows.len(), 2);
    assert_eq!(sq.rows[0]["region"], "ID");
    assert_eq!(sq.rows[0]["total"], 400);
    assert_eq!(sq.rows[1]["region"], "SG");
    assert_eq!(sq.rows[1]["total"], 250);

    // 5. Reject non-SELECT SQL with 400.
    let bad_sql = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/data-services/orders_svc/sql")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "sql": "DROP TABLE orders_svc" }).to_string(),
                ))
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(bad_sql.status(), StatusCode::BAD_REQUEST);

    // 6. Delete Data Service.
    let del = app
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/data-services/orders_svc")
                .body(Body::empty())
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(del.status(), StatusCode::NO_CONTENT);

    let _ = std::fs::remove_dir_all(&dir);
}
