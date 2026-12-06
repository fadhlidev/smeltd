//! `mqtt_consumer` and `mqtt_producer`: stream records from and to MQTT v3.1.1
//! brokers (Eclipse Mosquitto, EMQX, HiveMQ, etc.) with QoS 0/1/2, optional
//! always-on `continuous` mode, and durable checkpoints.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use rumqttc::{AsyncClient, Event, Incoming, MqttOptions, QoS};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::file_read::arrow_problem;
use super::postgres::not_blank;
use crate::checkpoint::CheckpointStore;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types::TIMESTAMP_TZ;

/// Default MQTT TCP port.
const DEFAULT_PORT: u16 = 1883;
/// Default idle timeout in ms for non-continuous `mqtt_consumer` runs.
const DEFAULT_IDLE_TIMEOUT_MS: u64 = 2000;
/// Default MQTT keep-alive interval in seconds.
const DEFAULT_KEEP_ALIVE_SECS: u64 = 30;

/// MQTT quality-of-service level.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MqttQos {
    /// Fire and forget (QoS 0).
    AtMostOnce,
    /// Acknowledged delivery (QoS 1, default).
    #[default]
    AtLeastOnce,
    /// Assured single delivery (QoS 2).
    ExactlyOnce,
}

impl From<MqttQos> for QoS {
    /// Converts [`MqttQos`] into `rumqttc::QoS`.
    fn from(value: MqttQos) -> Self {
        match value {
            MqttQos::AtMostOnce => Self::AtMostOnce,
            MqttQos::AtLeastOnce => Self::AtLeastOnce,
            MqttQos::ExactlyOnce => Self::ExactlyOnce,
        }
    }
}

impl MqttQos {
    /// Numeric QoS value (`0`, `1`, or `2`).
    const fn as_i64(qos: QoS) -> i64 {
        match qos {
            QoS::AtMostOnce => 0,
            QoS::AtLeastOnce => 1,
            QoS::ExactlyOnce => 2,
        }
    }
}

/// Default port `1883`.
const fn default_port() -> u16 {
    DEFAULT_PORT
}

/// Default idle timeout `2000` ms.
const fn default_idle_timeout_ms() -> u64 {
    DEFAULT_IDLE_TIMEOUT_MS
}

/// Default `"topic"` field name.
fn default_topic_field() -> String {
    "topic".to_owned()
}

/// Default `"message"` field name.
fn default_message_field() -> String {
    "message".to_owned()
}

/// Default `"qos"` field name.
fn default_qos_field() -> String {
    "qos".to_owned()
}

/// Default `"timestamp"` field name.
fn default_timestamp_field() -> String {
    "timestamp".to_owned()
}

/// Builds [`MqttOptions`] from shared host/port/client_id/credentials settings.
fn build_options(
    host: &str,
    port: u16,
    client_id: Option<&str>,
    username: Option<&str>,
    password: Option<&str>,
    clean_session: bool,
) -> MqttOptions {
    let cid = client_id
        .map(str::to_owned)
        .unwrap_or_else(|| format!("smeltd-{}", uuid::Uuid::now_v7()));
    let mut opts = MqttOptions::new(cid, host, port);
    opts.set_keep_alive(Duration::from_secs(DEFAULT_KEEP_ALIVE_SECS));
    opts.set_clean_session(clean_session);
    if let Some(u) = username {
        opts.set_credentials(u, password.unwrap_or_default());
    }
    opts
}

// ---------------------------------------------------------------------------
// mqtt_consumer
// ---------------------------------------------------------------------------

/// Node type marker for `mqtt_consumer`.
pub struct MqttConsumer;

/// Config of [`MqttConsumer`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MqttConsumerConfig {
    /// MQTT broker hostname or IP.
    pub host: String,
    /// MQTT broker TCP port (default `1883`).
    #[serde(default = "default_port")]
    pub port: u16,
    /// MQTT topic filter (supports `+` and `#` wildcards).
    pub topic: String,
    /// Optional fixed client ID (recommended when using persistent sessions).
    #[serde(default)]
    pub client_id: Option<String>,
    /// Subscription QoS level (`at_most_once`, `at_least_once`, `exactly_once`).
    #[serde(default)]
    pub qos: MqttQos,
    /// Optional broker username.
    #[serde(default)]
    pub username: Option<String>,
    /// Optional broker password.
    #[serde(default)]
    pub password: Option<String>,
    /// Keep streaming indefinitely until cancelled or `max_records` is reached.
    #[serde(default)]
    pub continuous: bool,
    /// Optional maximum number of messages to emit before stopping.
    #[serde(default)]
    pub max_records: Option<usize>,
    /// Idle timeout in ms for non-continuous mode (default `2000`).
    #[serde(default = "default_idle_timeout_ms")]
    pub idle_timeout_ms: u64,
    /// Optional checkpoint key for persisting message count and last topic/timestamp.
    #[serde(default)]
    pub checkpoint_key: Option<String>,
    /// Output field name for topic (default `"topic"`).
    #[serde(default = "default_topic_field")]
    pub topic_field: String,
    /// Output field name for payload (default `"message"`).
    #[serde(default = "default_message_field")]
    pub message_field: String,
    /// Output field name for QoS (default `"qos"`).
    #[serde(default = "default_qos_field")]
    pub qos_field: String,
    /// Output field name for received timestamp (default `"timestamp"`).
    #[serde(default = "default_timestamp_field")]
    pub timestamp_field: String,
}

impl NodeSpec for MqttConsumer {
    const TYPE: &'static str = "mqtt_consumer";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "radio";
    type Config = MqttConsumerConfig;
    const DESCRIPTION: &'static str =
        "Subscribes to an MQTT topic and streams incoming messages as records.";
    const EXAMPLE: &'static str = r#"- id: sensors
  type: mqtt_consumer
  host: localhost
  port: 1883
  topic: "factory/+/temp"
  continuous: true
  checkpoint_key: sensors_temp
"#;

    /// Validates config and builds the runnable consumer node.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        not_blank("host", &config.host)?;
        not_blank("topic", &config.topic)?;
        not_blank("topic_field", &config.topic_field)?;
        not_blank("message_field", &config.message_field)?;
        not_blank("qos_field", &config.qos_field)?;
        not_blank("timestamp_field", &config.timestamp_field)?;
        if config.port == 0 {
            return Err(Diagnostic::error("\"port\" must be between 1 and 65535.")
                .at_path(KeyPath::root().key("port")));
        }
        Ok(Box::new(ConsumerNode { cfg: config }))
    }
}

/// Runnable `mqtt_consumer` node.
struct ConsumerNode {
    /// Validated configuration.
    cfg: MqttConsumerConfig,
}

impl Node for ConsumerNode {
    /// Connects to MQTT, subscribes to `topic`, and emits received messages as Arrow batches.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let clean_session = self.cfg.client_id.is_none();
            let opts = build_options(
                &self.cfg.host,
                self.cfg.port,
                self.cfg.client_id.as_deref(),
                self.cfg.username.as_deref(),
                self.cfg.password.as_deref(),
                clean_session,
            );
            let (client, mut eventloop) = AsyncClient::new(opts, 128);
            client
                .subscribe(&self.cfg.topic, self.cfg.qos.into())
                .await
                .map_err(|e| {
                    Diagnostic::error(format!(
                        "Could not subscribe to MQTT topic \"{}\".",
                        self.cfg.topic
                    ))
                    .with_detail(e.to_string())
                })?;

            let schema = Arc::new(Schema::new(vec![
                Field::new(&self.cfg.topic_field, DataType::Utf8, false),
                Field::new(&self.cfg.message_field, DataType::Utf8, false),
                Field::new(&self.cfg.qos_field, DataType::Int64, false),
                Field::new(
                    &self.cfg.timestamp_field,
                    DataType::Timestamp(TimeUnit::Microsecond, Some(TIMESTAMP_TZ.into())),
                    false,
                ),
            ]));

            let cp_store = CheckpointStore::from_run_context(&io.env.run);
            let mut processed_total: u64 = match &self.cfg.checkpoint_key {
                Some(key) => cp_store
                    .load(key)
                    .map_err(|e| {
                        Diagnostic::error(format!("Could not load MQTT checkpoint \"{key}\"."))
                            .with_detail(e.to_string())
                    })?
                    .and_then(|cp| cp.get_u64("processed"))
                    .unwrap_or(0),
                None => 0,
            };

            let mut emitted = 0usize;
            let idle = Duration::from_millis(self.cfg.idle_timeout_ms.max(100));

            loop {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                if self.cfg.max_records.is_some_and(|m| emitted >= m) {
                    break;
                }

                let next = if self.cfg.continuous {
                    tokio::select! {
                        () = io.env.cancel.cancelled() => break,
                        ev = eventloop.poll() => ev,
                    }
                } else {
                    tokio::select! {
                        () = io.env.cancel.cancelled() => break,
                        () = tokio::time::sleep(idle) => break,
                        ev = eventloop.poll() => ev,
                    }
                };

                match next {
                    Ok(Event::Incoming(Incoming::Publish(p))) => {
                        let payload = String::from_utf8_lossy(&p.payload).into_owned();
                        let now_us = chrono::Utc::now().timestamp_micros();
                        let cols: Vec<ArrayRef> = vec![
                            Arc::new(StringArray::from(vec![p.topic.as_str()])),
                            Arc::new(StringArray::from(vec![payload.as_str()])),
                            Arc::new(Int64Array::from(vec![MqttQos::as_i64(p.qos)])),
                            Arc::new(
                                TimestampMicrosecondArray::from(vec![now_us])
                                    .with_timezone(TIMESTAMP_TZ),
                            ),
                        ];
                        let batch =
                            RecordBatch::try_new(schema.clone(), cols).map_err(arrow_problem)?;
                        emitted += 1;
                        processed_total += 1;
                        if !io.output.send(batch).await {
                            break;
                        }
                        if let Some(key) = &self.cfg.checkpoint_key {
                            let mut state = BTreeMap::new();
                            state.insert(
                                "processed".to_string(),
                                serde_json::json!(processed_total),
                            );
                            state.insert("last_topic".to_string(), serde_json::json!(p.topic));
                            cp_store.save(key, state).map_err(|e| {
                                Diagnostic::error(format!(
                                    "Could not save MQTT checkpoint \"{key}\"."
                                ))
                                .with_detail(e.to_string())
                            })?;
                        }
                    }
                    Ok(_) => {}
                    Err(e) => {
                        return Err(
                            Diagnostic::error("MQTT connection error.").with_detail(e.to_string())
                        );
                    }
                }
            }

            let _ = client.disconnect().await;
            Ok(())
        })
    }
}

// ---------------------------------------------------------------------------
// mqtt_producer
// ---------------------------------------------------------------------------

/// Node type marker for `mqtt_producer`.
pub struct MqttProducer;

/// Config of [`MqttProducer`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MqttProducerConfig {
    /// MQTT broker hostname or IP.
    pub host: String,
    /// MQTT broker TCP port (default `1883`).
    #[serde(default = "default_port")]
    pub port: u16,
    /// Target MQTT topic to publish to.
    pub topic: String,
    /// Optional client ID.
    #[serde(default)]
    pub client_id: Option<String>,
    /// Field containing the payload text (default `"message"`).
    #[serde(default = "default_message_field")]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub message_field: String,
    /// Publish QoS level (default `at_least_once`).
    #[serde(default)]
    pub qos: MqttQos,
    /// Retain published messages on the broker (default `false`).
    #[serde(default)]
    pub retain: bool,
    /// Optional broker username.
    #[serde(default)]
    pub username: Option<String>,
    /// Optional broker password.
    #[serde(default)]
    pub password: Option<String>,
}

impl NodeSpec for MqttProducer {
    const TYPE: &'static str = "mqtt_producer";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "send";
    type Config = MqttProducerConfig;
    const DESCRIPTION: &'static str =
        "Publishes each incoming record to an MQTT topic and forwards records downstream.";
    const EXAMPLE: &'static str = r#"- id: publish_alerts
  type: mqtt_producer
  host: localhost
  port: 1883
  topic: "factory/alerts"
  message_field: payload
"#;

    /// Validates config and builds the runnable producer node.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        not_blank("host", &config.host)?;
        not_blank("topic", &config.topic)?;
        not_blank("message_field", &config.message_field)?;
        if config.port == 0 {
            return Err(Diagnostic::error("\"port\" must be between 1 and 65535.")
                .at_path(KeyPath::root().key("port")));
        }
        Ok(Box::new(ProducerNode { cfg: config }))
    }
}

/// Runnable `mqtt_producer` node.
struct ProducerNode {
    /// Validated configuration.
    cfg: MqttProducerConfig,
}

impl Node for ProducerNode {
    /// Publishes incoming records to MQTT while driving the rumqttc event loop.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let opts = build_options(
                &self.cfg.host,
                self.cfg.port,
                self.cfg.client_id.as_deref(),
                self.cfg.username.as_deref(),
                self.cfg.password.as_deref(),
                true,
            );
            let (client, mut eventloop) = AsyncClient::new(opts, 128);

            // Drive the eventloop in a background task so publishes flush smoothly.
            let loop_task = tokio::spawn(async move { while eventloop.poll().await.is_ok() {} });

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let msg_idx = schema.index_of(&self.cfg.message_field).map_err(|_| {
                    Diagnostic::error(format!(
                        "Field \"{}\" was not found in incoming records.",
                        self.cfg.message_field
                    ))
                })?;
                let payloads: Vec<String> = {
                    let col = batch.column(msg_idx);
                    let formatter = arrow_cast::display::ArrayFormatter::try_new(
                        col.as_ref(),
                        &Default::default(),
                    )
                    .map_err(arrow_problem)?;
                    (0..batch.num_rows())
                        .map(|row| {
                            if col.is_null(row) {
                                String::new()
                            } else {
                                formatter.value(row).to_string()
                            }
                        })
                        .collect()
                };

                for payload in payloads {
                    client
                        .publish(
                            &self.cfg.topic,
                            self.cfg.qos.into(),
                            self.cfg.retain,
                            payload.into_bytes(),
                        )
                        .await
                        .map_err(|e| {
                            Diagnostic::error(format!(
                                "Could not publish to MQTT topic \"{}\".",
                                self.cfg.topic
                            ))
                            .with_detail(e.to_string())
                        })?;
                }

                if !io.output.send(batch).await {
                    break;
                }
            }

            // Allow in-flight QoS 1/2 acks to flush before disconnecting.
            tokio::time::sleep(Duration::from_millis(100)).await;
            let _ = client.disconnect().await;
            let _ = tokio::time::timeout(Duration::from_millis(500), loop_task).await;
            Ok(())
        })
    }
}
