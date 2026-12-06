//! Unit, HTTP webhook/REST, and Podman testcontainers E2E tests for triggers
//! (webhook HMAC-SHA256, REST, S3 file-landing, and Kafka message events).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::json;
use smeltd_engine::secrets::StoreLocation;
use tower::ServiceExt;

use crate::files::Files;
use crate::project::Project;
use crate::runs::Runs;

use super::{
    KafkaTriggerConfig, S3TriggerConfig, TriggerFired, TriggerKind, TriggerRule, TriggerState,
    TriggerStore, hmac_sha256_hex, poll_kafka_messages, poll_s3_landing, routes,
    verify_hmac_sha256,
};

#[test]
fn hmac_sha256_verification_accepts_valid_and_rejects_tampered() {
    let body = br#"{"order_id":"123"}"#;
    let sig = hmac_sha256_hex(b"top-secret", body);
    assert!(verify_hmac_sha256(
        "top-secret",
        body,
        &format!("sha256={sig}")
    ));
    assert!(verify_hmac_sha256("top-secret", body, &sig));
    assert!(!verify_hmac_sha256(
        "wrong-secret",
        body,
        &format!("sha256={sig}")
    ));
    assert!(!verify_hmac_sha256(
        "top-secret",
        b"tampered",
        &format!("sha256={sig}")
    ));
}

#[tokio::test]
async fn webhook_and_rest_trigger_crud_signature_and_run_execution_e2e() {
    let dir = std::env::temp_dir().join(format!("smeltd-trig-test-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).expect("create dir");
    std::fs::write(
        dir.join("hello.pipeline.yaml"),
        r#"
apiVersion: smeltd/v1
kind: Pipeline
name: triggered_demo
params:
  region: "ID"
nodes:
  - id: gen
    type: generate_records
    limit: 2
    fields:
      - { name: region, value: "${region}" }
  - id: out
    type: dummy
links:
  - { from: gen, to: out }
"#,
    )
    .expect("write pipeline");

    let project = Arc::new(Project::open(&dir).expect("project"));
    let files = Arc::new(Files::open(&dir).expect("files"));
    let runs = Arc::new(Runs::default());
    let store = Arc::new(TriggerStore::for_project(&dir));
    let state = TriggerState {
        store,
        runs: Arc::clone(&runs),
        project,
        files,
        secrets: StoreLocation::from_vars(|_| None),
    };
    let (app, _) = routes(state).split_for_parts();

    // 1. Register a webhook trigger protected by HMAC-SHA256.
    let rule = TriggerRule {
        id: "orders-hook".to_string(),
        name: "Orders Webhook".to_string(),
        kind: TriggerKind::Webhook,
        definition_path: "hello.pipeline.yaml".to_string(),
        env: None,
        enabled: true,
        secret: Some("whsec_123".to_string()),
        s3: None,
        kafka: None,
        default_params: BTreeMap::new(),
    };
    let created = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/triggers")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_string(&rule).expect("json")))
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(created.status(), StatusCode::CREATED);

    // 2. Reject invalid HMAC signature with 401.
    let payload = br#"{"region":"SG"}"#;
    let bad = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/triggers/orders-hook")
                .header("content-type", "application/json")
                .header("x-smeltd-signature", "sha256=deadbeef")
                .body(Body::from(payload.to_vec()))
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(bad.status(), StatusCode::UNAUTHORIZED);

    // 3. Accept valid HMAC signature -> 202 Accepted and starts real run!
    let valid_sig = format!("sha256={}", hmac_sha256_hex(b"whsec_123", payload));
    let fired = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/triggers/orders-hook")
                .header("content-type", "application/json")
                .header("x-smeltd-signature", valid_sig)
                .body(Body::from(payload.to_vec()))
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(fired.status(), StatusCode::ACCEPTED);
    let body = fired.into_body().collect().await.expect("b").to_bytes();
    let ans: TriggerFired = serde_json::from_slice(&body).expect("parse TriggerFired");
    assert_eq!(ans.trigger_id, "orders-hook");
    assert!(!ans.run_id.is_empty());

    // Wait briefly for the triggered pipeline run to finish cleanly.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let listed = runs.list();
    assert!(listed.iter().any(|r| r.run_id == ans.run_id));

    // 4. Delete trigger.
    let del = app
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/triggers/orders-hook")
                .body(Body::empty())
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(del.status(), StatusCode::NO_CONTENT);

    let _ = std::fs::remove_dir_all(&dir);
}

/// Real RustFS (S3) Podman testcontainer E2E: detects newly landed `.csv` object
/// once and skips it on subsequent polls via durable checkpoint.
#[tokio::test]
#[ignore = "requires podman/docker for rustfs S3 testcontainer"]
async fn s3_landing_trigger_rustfs_testcontainer_e2e() {
    use opendal::Operator;
    use opendal::services::S3;
    use testcontainers::GenericImage;
    use testcontainers::core::IntoContainerPort;
    use testcontainers::runners::AsyncRunner;

    let container = GenericImage::new("docker.io/motoserver/moto", "latest")
        .with_exposed_port(5000.tcp())
        .start()
        .await
        .expect("start moto s3 container");

    let port = container.get_host_port_ipv4(5000).await.expect("s3 port");
    let endpoint = format!("http://127.0.0.1:{port}");
    let http = reqwest::Client::builder().no_proxy().build().expect("http");
    for _ in 0..40 {
        if http.get(&endpoint).send().await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // Create bucket and upload a CSV file via OpenDAL S3.
    let bucket = "smeltd-trig-bucket";
    let resp = http
        .put(format!("{endpoint}/{bucket}"))
        .send()
        .await
        .expect("create bucket");
    assert!(
        resp.status().is_success(),
        "bucket create: {}",
        resp.status()
    );

    static OPENDAL_INIT: std::sync::Once = std::sync::Once::new();
    OPENDAL_INIT.call_once(opendal::install_default);

    let op = Operator::new(
        S3::default()
            .bucket(bucket)
            .region("us-east-1")
            .endpoint(&endpoint)
            .access_key_id("rustfsadmin")
            .secret_access_key("rustfsadmin"),
    )
    .expect("s3 op");

    op.write("incoming/orders_01.csv", "id,city\n1,Jakarta\n")
        .await
        .expect("write csv");
    op.write("incoming/ignore.txt", "skip me")
        .await
        .expect("write txt");

    let dir = std::env::temp_dir().join(format!("smeltd-s3-trig-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).expect("dir");

    let rule = TriggerRule {
        id: "s3-orders".to_string(),
        name: "S3 Orders".to_string(),
        kind: TriggerKind::S3Landing,
        definition_path: "orders.pipeline.yaml".to_string(),
        env: None,
        enabled: true,
        secret: None,
        s3: Some(S3TriggerConfig {
            bucket: bucket.to_string(),
            endpoint: Some(endpoint),
            region: "us-east-1".to_string(),
            prefix: "incoming/".to_string(),
            glob: Some("*.csv".to_string()),
            access_key_id: Some("rustfsadmin".to_string()),
            secret_access_key: Some("rustfsadmin".to_string()),
        }),
        kafka: None,
        default_params: BTreeMap::new(),
    };

    let fired1 = poll_s3_landing(&rule, &dir).await.expect("poll 1");
    assert_eq!(fired1.len(), 1, "{fired1:?}");
    assert_eq!(fired1[0].get("trigger_bucket"), Some(&json!(bucket)));
    assert_eq!(
        fired1[0].get("trigger_file"),
        Some(&json!("incoming/orders_01.csv"))
    );

    // Second poll must return 0 (already checkpointed).
    let fired2 = poll_s3_landing(&rule, &dir).await.expect("poll 2");
    assert!(fired2.is_empty());

    drop(container);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Real Redpanda (Kafka) Podman testcontainer E2E: detects newly produced Kafka
/// messages once and checkpoints the offset.
#[tokio::test]
#[ignore = "requires podman/docker for redpanda kafka testcontainer"]
async fn kafka_event_trigger_redpanda_testcontainer_e2e() {
    use rskafka::client::ClientBuilder;
    use rskafka::client::partition::{Compression, UnknownTopicHandling};
    use rskafka::record::Record;
    use testcontainers::core::{IntoContainerPort, WaitFor};
    use testcontainers::runners::AsyncRunner;
    use testcontainers::{GenericImage, ImageExt};

    let container = GenericImage::new("docker.io/redpandadata/redpanda", "v24.3.6")
        .with_exposed_port(19093.tcp())
        .with_wait_for(WaitFor::message_on_stderr("Successfully started Redpanda!"))
        .with_mapped_port(19093, 19093.tcp())
        .with_cmd([
            "redpanda",
            "start",
            "--smp=1",
            "--memory=512M",
            "--overprovisioned",
            "--kafka-addr=PLAINTEXT://0.0.0.0:19093",
            "--advertise-kafka-addr=PLAINTEXT://127.0.0.1:19093",
        ])
        .start()
        .await
        .expect("start redpanda");

    let broker = "127.0.0.1:19093".to_string();
    let topic = format!("trig-events-{}", uuid::Uuid::now_v7());

    let client = ClientBuilder::new(vec![broker.clone()])
        .build()
        .await
        .expect("kafka client");
    client
        .controller_client()
        .expect("ctrl")
        .create_topic(topic.clone(), 1, 1, 5_000)
        .await
        .expect("create topic");
    let part = client
        .partition_client(topic.clone(), 0, UnknownTopicHandling::Error)
        .await
        .expect("part");
    part.produce(
        vec![Record {
            key: Some(b"k1".to_vec()),
            value: Some(b"hello-trigger".to_vec()),
            headers: BTreeMap::new(),
            timestamp: chrono::Utc::now(),
        }],
        Compression::NoCompression,
    )
    .await
    .expect("produce");

    let dir = std::env::temp_dir().join(format!("smeltd-kafka-trig-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).expect("dir");

    let rule = TriggerRule {
        id: "kafka-orders".to_string(),
        name: "Kafka Orders".to_string(),
        kind: TriggerKind::KafkaMessage,
        definition_path: "orders.pipeline.yaml".to_string(),
        env: None,
        enabled: true,
        secret: None,
        s3: None,
        kafka: Some(KafkaTriggerConfig {
            brokers: vec![broker],
            topic: topic.clone(),
            partition: 0,
        }),
        default_params: BTreeMap::new(),
    };

    let fired1 = poll_kafka_messages(&rule, &dir, 10).await.expect("poll 1");
    assert_eq!(fired1.len(), 1);
    assert_eq!(fired1[0].get("trigger_key"), Some(&json!("k1")));
    assert_eq!(
        fired1[0].get("trigger_message"),
        Some(&json!("hello-trigger"))
    );

    // Second poll must return 0 (already checkpointed).
    let fired2 = poll_kafka_messages(&rule, &dir, 10).await.expect("poll 2");
    assert!(fired2.is_empty());

    drop(container);
    let _ = std::fs::remove_dir_all(&dir);
}
