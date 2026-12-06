//! Unit and HTTP E2E tests for AI Assist (offline fallback + mock OpenAI-compatible server).

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;

use super::{
    AiConfig, AiState, ExplainErrorResponse, GeneratePipelineResponse, SuggestMappingResponse,
    routes,
};

#[tokio::test]
async fn offline_ai_generate_explain_and_suggest_mapping_work_end_to_end() {
    let (app, _) = routes(AiState::new(AiConfig::default())).split_for_parts();

    // 1. Generate pipeline YAML -> valid smeltd/v1 pipeline
    let gen_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/ai/generate-pipeline")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "description": "Read orders CSV, filter active rows, write to Parquet"
                    })
                    .to_string(),
                ))
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(gen_resp.status(), StatusCode::OK);
    let generated: GeneratePipelineResponse =
        serde_json::from_slice(&gen_resp.into_body().collect().await.expect("b").to_bytes())
            .expect("json");
    assert_eq!(generated.provider, "offline");
    assert!(
        generated.valid,
        "generated YAML must validate:\n{}",
        generated.yaml
    );
    assert!(generated.yaml.contains("csv_file_input"));
    assert!(generated.yaml.contains("filter_records"));
    assert!(generated.yaml.contains("parquet_output"));

    // 2. Explain error
    let exp_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/ai/explain-error")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "error": "Unknown key \"format\" on node out" }).to_string(),
                ))
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(exp_resp.status(), StatusCode::OK);
    let exp: ExplainErrorResponse =
        serde_json::from_slice(&exp_resp.into_body().collect().await.expect("b").to_bytes())
            .expect("json");
    assert_eq!(exp.provider, "offline");
    assert!(!exp.suggested_fixes.is_empty());

    // 3. Suggest column mapping
    let map_resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/ai/suggest-mapping")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "source_columns": ["cust_id", "FullName", "order_total", "unrelated_xyz"],
                        "target_columns": ["custId", "full_name", "order_total"]
                    })
                    .to_string(),
                ))
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(map_resp.status(), StatusCode::OK);
    let mapped: SuggestMappingResponse =
        serde_json::from_slice(&map_resp.into_body().collect().await.expect("b").to_bytes())
            .expect("json");
    assert_eq!(mapped.mappings.len(), 3);
    assert_eq!(mapped.mappings[0].source, "cust_id");
    assert_eq!(mapped.mappings[1].source, "FullName");
    assert_eq!(mapped.mappings[2].source, "order_total");
    assert!((mapped.mappings[2].confidence - 1.0).abs() < f64::EPSILON);
}

/// Verifies remote OpenAI-compatible `/chat/completions` integration against a loopback mock server.
#[tokio::test]
async fn remote_openai_compatible_chat_completions_e2e() {
    let mock_app = Router::new().route(
        "/v1/chat/completions",
        post(|Json(_body): Json<Value>| async {
            Json(json!({
                "choices": [{
                    "message": {
                        "content": "```yaml\napiVersion: smeltd/v1\nkind: Pipeline\nname: llm_demo\nnodes:\n  - { id: s, type: generate_records, limit: 1 }\n  - { id: d, type: dummy }\nlinks:\n  - { from: s, to: d }\n```"
                    }
                }]
            }))
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, mock_app).await;
    });

    let cfg = AiConfig {
        endpoint: Some(format!("http://127.0.0.1:{}/v1", addr.port())),
        api_key: Some("sk-test".to_string()),
        model: "gpt-4o-mini".to_string(),
    };
    let state = AiState {
        config: std::sync::Arc::new(cfg),
        http: reqwest::Client::builder().no_proxy().build().expect("http"),
    };
    let (app, _) = routes(state).split_for_parts();

    let resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/ai/generate-pipeline")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "description": "Generate 1 test record" }).to_string(),
                ))
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(resp.status(), StatusCode::OK);
    let out: GeneratePipelineResponse =
        serde_json::from_slice(&resp.into_body().collect().await.expect("b").to_bytes())
            .expect("json");
    assert_eq!(out.provider, "llm");
    assert!(out.valid);
    assert!(out.yaml.contains("llm_demo"));

    srv.abort();
}
