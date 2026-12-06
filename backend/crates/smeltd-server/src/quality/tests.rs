//! Unit and HTTP E2E tests for data profiling and reusable data quality rules.

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::json;
use smeltd_engine::secrets::StoreLocation;
use tower::ServiceExt;

use crate::files::Files;
use crate::project::Project;

use super::{
    ProfileReport, QualityReport, QualityRule, QualityRuleKind, QualityState, QualityStore,
    evaluate_rules, profile_batches, routes,
};

#[test]
fn profiles_numeric_and_string_columns_with_nulls() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("amount", DataType::Int64, true),
        Field::new("city", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![Some(10), Some(20), Some(30), None])),
            Arc::new(StringArray::from(vec![
                Some("Jakarta"),
                Some("Jakarta"),
                Some("Bandung"),
                None,
            ])),
        ],
    )
    .expect("batch");

    let (rows, cols) = profile_batches(&[batch]);
    assert_eq!(rows, 4);
    assert_eq!(cols.len(), 2);

    assert_eq!(cols[0].name, "amount");
    assert_eq!(cols[0].null_count, 1);
    assert!((cols[0].null_rate - 25.0).abs() < 0.01);
    assert_eq!(cols[0].distinct_count, 3);
    assert_eq!(cols[0].min.as_deref(), Some("10"));
    assert_eq!(cols[0].max.as_deref(), Some("30"));
    assert_eq!(cols[0].mean, Some(20.0));
    assert!(cols[0].stddev.is_some());

    assert_eq!(cols[1].name, "city");
    assert_eq!(cols[1].top_values[0].value, "Jakarta");
    assert_eq!(cols[1].top_values[0].count, 2);
}

#[test]
fn evaluates_all_eight_reusable_rule_kinds() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("email", DataType::Utf8, true),
        Field::new("region", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![Some(1), Some(1), Some(150)])),
            Arc::new(StringArray::from(vec![
                Some("a@b.com"),
                Some("bad-email"),
                None,
            ])),
            Arc::new(StringArray::from(vec![Some("ID"), Some("SG"), Some("XX")])),
        ],
    )
    .expect("batch");

    let rules = vec![
        QualityRule {
            id: "r1".into(),
            name: "Email not null".into(),
            kind: QualityRuleKind::NotNull,
            column: Some("email".into()),
            value: None,
            description: String::new(),
        },
        QualityRule {
            id: "r2".into(),
            name: "ID unique".into(),
            kind: QualityRuleKind::Unique,
            column: Some("id".into()),
            value: None,
            description: String::new(),
        },
        QualityRule {
            id: "r3".into(),
            name: "ID >= 1".into(),
            kind: QualityRuleKind::MinValue,
            column: Some("id".into()),
            value: Some(json!(1)),
            description: String::new(),
        },
        QualityRule {
            id: "r4".into(),
            name: "ID <= 100".into(),
            kind: QualityRuleKind::MaxValue,
            column: Some("id".into()),
            value: Some(json!(100)),
            description: String::new(),
        },
        QualityRule {
            id: "r5".into(),
            name: "Valid email".into(),
            kind: QualityRuleKind::RegexMatch,
            column: Some("email".into()),
            value: Some(json!("^[^@]+@[^@]+\\.[^@]+$")),
            description: String::new(),
        },
        QualityRule {
            id: "r6".into(),
            name: "Allowed region".into(),
            kind: QualityRuleKind::AllowedValues,
            column: Some("region".into()),
            value: Some(json!(["ID", "SG"])),
            description: String::new(),
        },
        QualityRule {
            id: "r7".into(),
            name: "At least 3 rows".into(),
            kind: QualityRuleKind::RowCountMin,
            column: None,
            value: Some(json!(3)),
            description: String::new(),
        },
        QualityRule {
            id: "r8".into(),
            name: "At most 2 rows".into(),
            kind: QualityRuleKind::RowCountMax,
            column: None,
            value: Some(json!(2)),
            description: String::new(),
        },
    ];

    let res = evaluate_rules(&rules, &[batch]);
    assert_eq!(res.len(), 8);
    assert!(!res[0].passed); // null email
    assert!(!res[1].passed); // duplicate id 1
    assert!(res[2].passed); // all >= 1
    assert!(!res[3].passed); // 150 > 100
    assert!(!res[4].passed); // "bad-email"
    assert!(!res[5].passed); // "XX"
    assert!(res[6].passed); // 3 >= 3
    assert!(!res[7].passed); // 3 > 2
}

#[tokio::test]
async fn http_profile_rules_evaluate_and_reports_e2e() {
    let dir = std::env::temp_dir().join(format!("smeltd-dq-test-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).expect("dir");
    std::fs::write(
        dir.join("sales.pipeline.yaml"),
        r#"
apiVersion: smeltd/v1
kind: Pipeline
name: sales_dq
nodes:
  - id: src
    type: data_grid
    fields:
      - { name: id, type: integer }
      - { name: amount, type: integer }
    rows:
      - [1, 100]
      - [2, 200]
      - [3, -5]
  - id: out
    type: dummy
links:
  - { from: src, to: out }
"#,
    )
    .expect("write pipeline");

    let project = Arc::new(Project::open(&dir).expect("project"));
    let files = Arc::new(Files::open(&dir).expect("files"));
    let store = Arc::new(QualityStore::for_project(&dir));
    let state = QualityState {
        store,
        project,
        files,
        secrets: StoreLocation::from_vars(|_| None),
    };
    let (app, _) = routes(state).split_for_parts();

    // 1. Profile the pipeline
    let prof_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/quality/profile")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "pipeline_path": "sales.pipeline.yaml" }).to_string(),
                ))
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(prof_resp.status(), StatusCode::OK);
    let prof: ProfileReport =
        serde_json::from_slice(&prof_resp.into_body().collect().await.expect("b").to_bytes())
            .expect("json");
    assert_eq!(prof.row_count, 3);
    assert_eq!(prof.column_count, 2);
    assert_eq!(prof.columns[1].min.as_deref(), Some("-5"));

    // 2. Save a reusable rule: amount >= 0
    let save_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/quality/rules")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "id": "positive-amount",
                        "name": "Positive Amount",
                        "kind": "min_value",
                        "column": "amount",
                        "value": 0
                    })
                    .to_string(),
                ))
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(save_resp.status(), StatusCode::CREATED);

    // 3. Evaluate rule against pipeline -> fails with 1 violation (-5)
    let eval_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/quality/evaluate")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "pipeline_path": "sales.pipeline.yaml",
                        "rule_ids": ["positive-amount"]
                    })
                    .to_string(),
                ))
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(eval_resp.status(), StatusCode::OK);
    let report: QualityReport =
        serde_json::from_slice(&eval_resp.into_body().collect().await.expect("b").to_bytes())
            .expect("json");
    assert!(!report.passed);
    assert_eq!(report.failed_rules, 1);
    assert_eq!(report.results[0].violations, 1);

    // 4. Recent reports lists the persisted report
    let reps_resp = app
        .oneshot(
            Request::builder()
                .uri("/quality/reports")
                .body(Body::empty())
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(reps_resp.status(), StatusCode::OK);
    let reports: Vec<QualityReport> =
        serde_json::from_slice(&reps_resp.into_body().collect().await.expect("b").to_bytes())
            .expect("json");
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].id, report.id);

    let _ = std::fs::remove_dir_all(&dir);
}
