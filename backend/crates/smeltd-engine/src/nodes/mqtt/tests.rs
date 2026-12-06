//! Unit and Podman testcontainers E2E tests for MQTT nodes and continuous
//! Kafka checkpoint-resume streaming.

use std::path::PathBuf;
use std::time::Duration;

use serde_json::json;
use tokio_util::sync::CancellationToken;

use crate::checkpoint::CheckpointStore;
use crate::registry::NodeSpec;
use crate::report::RunStatus;
use crate::{Registry, RunContext};

use super::{MqttConsumer, MqttProducer};

/// Creates a fresh temporary project folder for one E2E test.
fn folder(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("smeltd-stream-{name}-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).expect("create test dir");
    dir
}

#[test]
fn validates_mqtt_consumer_and_producer_configs() {
    let bad_host = serde_json::from_value(json!({ "host": "  ", "topic": "a/b" })).expect("parse");
    assert!(MqttConsumer::build(bad_host).is_err());

    let bad_port =
        serde_json::from_value(json!({ "host": "localhost", "port": 0, "topic": "a/b" }))
            .expect("parse");
    assert!(MqttConsumer::build(bad_port).is_err());

    let ok_consumer = serde_json::from_value(json!({
        "host": "localhost",
        "topic": "factory/+/temp",
        "continuous": true,
        "checkpoint_key": "sensors"
    }))
    .expect("parse");
    assert!(MqttConsumer::build(ok_consumer).is_ok());

    let bad_prod =
        serde_json::from_value(json!({ "host": "localhost", "topic": "" })).expect("parse");
    assert!(MqttProducer::build(bad_prod).is_err());

    let ok_prod = serde_json::from_value(json!({
        "host": "localhost",
        "topic": "factory/alerts",
        "qos": "at_least_once"
    }))
    .expect("parse");
    assert!(MqttProducer::build(ok_prod).is_ok());
}

/// Real Eclipse Mosquitto Podman testcontainer E2E: `mqtt_consumer` (continuous +
/// checkpoint) receives 3 messages published by `mqtt_producer`.
#[tokio::test]
#[ignore = "requires podman/docker for eclipse-mosquitto testcontainer"]
async fn mqtt_mosquitto_testcontainer_streaming_e2e() {
    use testcontainers::core::IntoContainerPort;
    use testcontainers::runners::AsyncRunner;
    use testcontainers::{GenericImage, ImageExt};

    let container = GenericImage::new("docker.io/library/eclipse-mosquitto", "2")
        .with_exposed_port(1883.tcp())
        .with_cmd(["mosquitto", "-c", "/mosquitto-no-auth.conf"])
        .start()
        .await
        .expect("start mosquitto container");

    let port = container
        .get_host_port_ipv4(1883)
        .await
        .expect("mosquitto port");
    // Brief wait for Mosquitto TCP listener to accept connections.
    for _ in 0..30 {
        if tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_ok()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let dir = folder("mqtt_e2e");
    let topic = format!("smeltd/e2e/{}", uuid::Uuid::now_v7());

    let consumer_yaml = format!(
        r#"
apiVersion: smeltd/v1
kind: Pipeline
name: mqtt_sub_e2e
nodes:
  - id: sub
    type: mqtt_consumer
    host: 127.0.0.1
    port: {port}
    topic: "{topic}"
    continuous: true
    max_records: 3
    checkpoint_key: mqtt_e2e_cp
  - id: out
    type: text_file_output
    file: received.csv
links:
  - {{ from: sub, to: out }}
"#
    );

    let producer_yaml = format!(
        r#"
apiVersion: smeltd/v1
kind: Pipeline
name: mqtt_pub_e2e
nodes:
  - id: gen
    type: data_grid
    fields: [{{ name: message }}]
    rows:
      - ["alpha"]
      - ["beta"]
      - ["gamma"]
  - id: pub
    type: mqtt_producer
    host: 127.0.0.1
    port: {port}
    topic: "{topic}"
    qos: at_least_once
  - id: done
    type: dummy
links:
  - {{ from: gen, to: pub }}
  - {{ from: pub, to: done }}
"#
    );

    let reg = Registry::builtin();
    let sub_def = reg.load(&consumer_yaml).expect("sub yaml");
    let sub_dir = dir.clone();
    let sub_task = tokio::spawn(async move {
        let reg = Registry::builtin();
        let ctx = RunContext::new()
            .with_process_env(std::iter::empty::<(String, String)>())
            .with_project_dir(&sub_dir)
            .with_definition_dir(&sub_dir);
        crate::run_with(&reg, &sub_def, &ctx, &CancellationToken::new())
            .await
            .expect("sub run")
    });

    // Give the subscriber a moment to complete SUBACK before publishing.
    tokio::time::sleep(Duration::from_millis(500)).await;

    let pub_def = reg.load(&producer_yaml).expect("pub yaml");
    let pub_ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_project_dir(&dir)
        .with_definition_dir(&dir);
    let pub_rep = crate::run_with(&reg, &pub_def, &pub_ctx, &CancellationToken::new())
        .await
        .expect("pub run");
    assert_eq!(
        pub_rep.status,
        RunStatus::Succeeded,
        "{:?}",
        pub_rep.first_error()
    );

    let sub_rep = tokio::time::timeout(Duration::from_secs(15), sub_task)
        .await
        .expect("sub finished in time")
        .expect("sub join");
    assert_eq!(
        sub_rep.status,
        RunStatus::Succeeded,
        "{:?}",
        sub_rep.first_error()
    );

    let csv = std::fs::read_to_string(dir.join("received.csv")).expect("received csv");
    assert!(csv.contains("alpha"), "{csv}");
    assert!(csv.contains("beta"), "{csv}");
    assert!(csv.contains("gamma"), "{csv}");

    let cp = CheckpointStore::for_dir(&dir)
        .load("mqtt_e2e_cp")
        .expect("load cp")
        .expect("cp saved");
    assert_eq!(cp.get_u64("processed"), Some(3));

    drop(container);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Real Redpanda (Kafka) Podman testcontainer E2E: verifies `kafka_consumer`
/// resumes cleanly from its saved checkpoint across restarts with zero duplicates
/// and zero lost messages.
#[tokio::test]
#[ignore = "requires podman/docker for redpanda kafka testcontainer"]
async fn kafka_continuous_checkpoint_resume_testcontainer_e2e() {
    let (host, port) = crate::nodes::testservers::kafka();
    let broker = format!("{host}:{port}");
    let dir = folder("kafka_cp");
    let topic = format!("smeltd-cp-{}", uuid::Uuid::now_v7());

    // 1. Produce 4 messages into the topic.
    let prod_yaml = format!(
        r#"
apiVersion: smeltd/v1
kind: Pipeline
name: kafka_seed
nodes:
  - id: gen
    type: data_grid
    fields:
      - {{ name: key }}
      - {{ name: message }}
    rows:
      - ["k1", "m1"]
      - ["k2", "m2"]
      - ["k3", "m3"]
      - ["k4", "m4"]
  - id: kp
    type: kafka_producer
    brokers: ["{broker}"]
    topic: "{topic}"
    key_field: key
    message_field: message
  - id: done
    type: dummy
links:
  - {{ from: gen, to: kp }}
  - {{ from: kp, to: done }}
"#
    );
    let reg = Registry::builtin();
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_project_dir(&dir)
        .with_definition_dir(&dir);
    let r_seed = crate::run_with(
        &reg,
        &reg.load(&prod_yaml).expect("prod yaml"),
        &ctx,
        &CancellationToken::new(),
    )
    .await
    .expect("seed run");
    assert_eq!(
        r_seed.status,
        RunStatus::Succeeded,
        "{:?}",
        r_seed.first_error()
    );

    // 2. Run 1: consume first 2 records with continuous + checkpoint_key.
    let make_sub = |out_file: &str| {
        format!(
            r#"
apiVersion: smeltd/v1
kind: Pipeline
name: kafka_sub
nodes:
  - id: kc
    type: kafka_consumer
    brokers: ["{broker}"]
    topic: "{topic}"
    continuous: true
    max_records: 2
    checkpoint_key: orders_cp
  - id: out
    type: text_file_output
    file: {out_file}
links:
  - {{ from: kc, to: out }}
"#
        )
    };

    let r1 = crate::run_with(
        &reg,
        &reg.load(&make_sub("batch1.csv")).expect("sub1 yaml"),
        &ctx,
        &CancellationToken::new(),
    )
    .await
    .expect("sub1 run");
    assert_eq!(r1.status, RunStatus::Succeeded, "{:?}", r1.first_error());
    let csv1 = std::fs::read_to_string(dir.join("batch1.csv")).expect("batch1");
    assert!(csv1.contains("m1") && csv1.contains("m2"), "{csv1}");
    assert!(!csv1.contains("m3"), "{csv1}");

    // 3. Run 2: restart with same checkpoint_key -> must resume at m3, m4!
    let r2 = crate::run_with(
        &reg,
        &reg.load(&make_sub("batch2.csv")).expect("sub2 yaml"),
        &ctx,
        &CancellationToken::new(),
    )
    .await
    .expect("sub2 run");
    assert_eq!(r2.status, RunStatus::Succeeded, "{:?}", r2.first_error());
    let csv2 = std::fs::read_to_string(dir.join("batch2.csv")).expect("batch2");
    assert!(csv2.contains("m3") && csv2.contains("m4"), "{csv2}");
    assert!(!csv2.contains("m1") && !csv2.contains("m2"), "{csv2}");

    let _ = std::fs::remove_dir_all(&dir);
}
