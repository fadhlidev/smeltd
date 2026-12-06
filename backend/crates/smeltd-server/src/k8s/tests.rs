//! Unit and loopback mock Kubernetes API E2E tests for Job-per-run execution.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::{
    K8sJobConfig, K8sJobRunner, K8sJobSpec, K8sJobState, build_job_manifest, job_name_for_run,
};

#[test]
fn sanitizes_job_names_and_builds_secure_manifest() {
    assert_eq!(job_name_for_run("0193A_B/C"), "smeltd-run-0193a-b-c");
    let long = "a".repeat(100);
    assert!(job_name_for_run(&long).len() <= 63);

    let cfg = K8sJobConfig {
        namespace: "etl-prod".to_string(),
        service_account: Some("smeltd-runner".to_string()),
        cpu_limit: Some("2".to_string()),
        memory_limit: Some("4Gi".to_string()),
        ..K8sJobConfig::default()
    };
    let mut params = BTreeMap::new();
    params.insert("date".to_string(), "2026-12-06".to_string());
    let spec = K8sJobSpec {
        run_id: "run-42".to_string(),
        definition_path: "orders.pipeline.yaml".to_string(),
        env: Some("prod".to_string()),
        params,
        labels: BTreeMap::new(),
    };

    let manifest = build_job_manifest(&cfg, &spec);
    assert_eq!(manifest["apiVersion"], "batch/v1");
    assert_eq!(manifest["kind"], "Job");
    assert_eq!(manifest["metadata"]["name"], "smeltd-run-run-42");
    assert_eq!(manifest["metadata"]["namespace"], "etl-prod");
    assert_eq!(manifest["spec"]["backoffLimit"], 0);
    assert_eq!(manifest["spec"]["ttlSecondsAfterFinished"], 300);

    let pod_spec = &manifest["spec"]["template"]["spec"];
    assert_eq!(pod_spec["serviceAccountName"], "smeltd-runner");
    assert_eq!(pod_spec["restartPolicy"], "Never");

    let c = &pod_spec["containers"][0];
    assert_eq!(c["securityContext"]["runAsNonRoot"], true);
    assert_eq!(c["securityContext"]["runAsUser"], 10001);
    assert_eq!(c["resources"]["limits"]["cpu"], "2");
    assert_eq!(c["resources"]["limits"]["memory"], "4Gi");
    assert_eq!(
        c["args"],
        json!([
            "run",
            "orders.pipeline.yaml",
            "--env",
            "prod",
            "--param",
            "date=2026-12-06"
        ])
    );
}

/// Shared mock Kubernetes API state for E2E testing.
#[derive(Default)]
struct MockK8sState {
    /// Stored Jobs keyed by name -> (poll_count, manifest).
    jobs: Mutex<HashMap<String, (u32, Value)>>,
}

/// Loopback E2E test against a mock Kubernetes `batch/v1` Jobs API server:
/// submits a Job, verifies Bearer auth, observes `Running -> Succeeded`, and deletes it.
#[tokio::test]
async fn k8s_job_runner_submit_poll_and_delete_e2e() {
    let state = Arc::new(MockK8sState::default());

    let app =
        Router::new()
            .route(
                "/apis/batch/v1/namespaces/{ns}/jobs",
                post(
                    |State(st): State<Arc<MockK8sState>>,
                     headers: HeaderMap,
                     Path(_ns): Path<String>,
                     Json(body): Json<Value>| async move {
                        let auth = headers
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        if auth != "Bearer test-sa-token" {
                            return (
                                StatusCode::UNAUTHORIZED,
                                Json(json!({"error": "unauthorized"})),
                            );
                        }
                        let name = body["metadata"]["name"]
                            .as_str()
                            .unwrap_or_default()
                            .to_string();
                        st.jobs
                            .lock()
                            .expect("lock")
                            .insert(name, (0, body.clone()));
                        (StatusCode::CREATED, Json(body))
                    },
                ),
            )
            .route(
                "/apis/batch/v1/namespaces/{ns}/jobs/{name}",
                get(
                    |State(st): State<Arc<MockK8sState>>,
                     Path((_ns, name)): Path<(String, String)>| async move {
                        let mut jobs = st.jobs.lock().expect("lock");
                        let Some((polls, job)) = jobs.get_mut(&name) else {
                            return (StatusCode::NOT_FOUND, Json(json!({})));
                        };
                        *polls += 1;
                        let mut out = job.clone();
                        if *polls == 1 {
                            out["status"] = json!({ "active": 1 });
                        } else {
                            out["status"] = json!({ "succeeded": 1 });
                        }
                        (StatusCode::OK, Json(out))
                    },
                )
                .delete(
                    |State(st): State<Arc<MockK8sState>>,
                     Path((_ns, name)): Path<(String, String)>| async move {
                        let mut jobs = st.jobs.lock().expect("lock");
                        if jobs.remove(&name).is_some() {
                            StatusCode::OK
                        } else {
                            StatusCode::NOT_FOUND
                        }
                    },
                ),
            )
            .with_state(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let cfg = K8sJobConfig {
        api_server: format!("http://127.0.0.1:{}", addr.port()),
        namespace: "smeltd-test".to_string(),
        bearer_token: Some("test-sa-token".to_string()),
        ..K8sJobConfig::default()
    };
    let runner = K8sJobRunner::new(cfg).expect("runner");
    let spec = K8sJobSpec {
        run_id: "e2e-99".to_string(),
        definition_path: "demo.pipeline.yaml".to_string(),
        env: None,
        params: BTreeMap::new(),
        labels: BTreeMap::new(),
    };

    let job_name = runner.submit_job(&spec).await.expect("submit");
    assert_eq!(job_name, "smeltd-run-e2e-99");

    let final_state = runner
        .wait_for_completion(
            &job_name,
            Duration::from_millis(20),
            &CancellationToken::new(),
        )
        .await
        .expect("wait");
    assert_eq!(final_state, K8sJobState::Succeeded);

    runner.delete_job(&job_name).await.expect("delete");
    // Deleting again is idempotent (404 -> Ok).
    runner.delete_job(&job_name).await.expect("delete again");

    srv.abort();
}
