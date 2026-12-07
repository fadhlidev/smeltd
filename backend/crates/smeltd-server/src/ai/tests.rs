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

/// Every registered built-in node and task must automatically appear in the AI system prompt.
#[test]
fn system_prompt_contains_every_registered_node_and_task() {
    let prompt = super::knowledge::system_prompt();
    let reg = smeltd_engine::Registry::builtin();

    for node in reg.describe_all(smeltd_engine::registry::StepKind::Node) {
        assert!(
            prompt.contains(&format!("`{}`", node.type_id)),
            "missing built-in node `{}` from AI system prompt",
            node.type_id
        );
    }
    for task in reg.describe_all(smeltd_engine::registry::StepKind::Task) {
        assert!(
            prompt.contains(&format!("`{}`", task.type_id)),
            "missing built-in task `{}` from AI system prompt",
            task.type_id
        );
    }
}

/// Targeted step retrieval injects matching YAML examples and JSON Schemas.
#[test]
fn relevant_step_docs_injects_matching_schemas_and_examples() {
    let docs =
        super::knowledge::relevant_step_docs("Read CSV, filter active rows, write to Parquet", 10);
    assert!(docs.contains("`csv_file_input`"), "docs:\n{docs}");
    assert!(docs.contains("`filter_records`"), "docs:\n{docs}");
    assert!(docs.contains("`parquet_output`"), "docs:\n{docs}");
    assert!(docs.contains("Config JSON Schema:"));
    assert!(docs.contains("Example:"));
    assert!(super::knowledge::relevant_step_docs("", 10).is_empty());
}

/// Verifies grounded prompt injection + automatic self-healing validation repair loop.
#[tokio::test]
async fn remote_openai_compatible_self_healing_repair_loop_e2e() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let calls = Arc::new(AtomicUsize::new(0));
    let calls_handler = Arc::clone(&calls);

    let mock_app = Router::new().route(
        "/v1/chat/completions",
        post(move |Json(body): Json<Value>| {
            let calls = Arc::clone(&calls_handler);
            async move {
                let n = calls.fetch_add(1, Ordering::SeqCst);
                let msgs = body["messages"].as_array().expect("messages array");
                let sys = msgs[0]["content"].as_str().expect("system msg");
                assert!(
                    sys.contains("`csv_file_input`") && sys.contains("`parquet_output`"),
                    "system prompt must contain live Smeltd catalog"
                );

                if n == 0 {
                    let user_msg = msgs[1]["content"].as_str().expect("user msg");
                    assert!(
                        user_msg.contains("Config JSON Schema:"),
                        "user prompt must contain targeted step schemas"
                    );
                    // Intentionally return invalid YAML (unknown key) to trigger repair loop.
                    Json(json!({
                        "choices": [{
                            "message": {
                                "content": "apiVersion: smeltd/v1\nkind: Pipeline\nname: broken\nnodes:\n  - { id: s, type: generate_records, limit: 1, bad_unknown_key: 42 }\n  - { id: d, type: dummy }\nlinks:\n  - { from: s, to: d }\n"
                            }
                        }]
                    }))
                } else {
                    // Verify validation diagnostic was fed back to the LLM.
                    let repair_msg = msgs.last().expect("repair msg")["content"]
                        .as_str()
                        .expect("repair text");
                    assert!(
                        repair_msg.contains("bad_unknown_key"),
                        "repair prompt must include exact Smeltd validation diagnostic: {repair_msg}"
                    );
                    Json(json!({
                        "choices": [{
                            "message": {
                                "content": "apiVersion: smeltd/v1\nkind: Pipeline\nname: repaired\nnodes:\n  - { id: s, type: generate_records, limit: 1 }\n  - { id: d, type: dummy }\nlinks:\n  - { from: s, to: d }\n"
                            }
                        }]
                    }))
                }
            }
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
        config: Arc::new(cfg),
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
                    json!({ "description": "Generate 1 record and send to dummy" }).to_string(),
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
    assert!(out.valid, "repaired YAML must validate");
    assert!(out.yaml.contains("name: repaired"));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "expected initial + 1 repair call"
    );

    srv.abort();
}
