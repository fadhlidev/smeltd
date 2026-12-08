//! `amqp_producer` and `amqp_consumer`: AMQP 0-9-1 (RabbitMQ) streaming
//! connector built on [`lapin`].

use std::sync::Arc;
use std::time::Duration;

use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use futures_util::StreamExt as _;
use lapin::options::{
    BasicAckOptions, BasicConsumeOptions, BasicPublishOptions, QueueDeclareOptions,
};
use lapin::types::FieldTable;
use lapin::{BasicProperties, Connection, ConnectionProperties};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// `amqp_producer` node type marker.
pub struct AmqpProducer;

/// Config of [`AmqpProducer`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AmqpProducerConfig {
    /// AMQP broker URI (e.g. `amqp://guest:guest@127.0.0.1:5672/%2f`).
    pub uri: String,
    /// Target exchange name (empty string `""` for the default exchange).
    #[serde(default)]
    pub exchange: String,
    /// Routing key (or queue name when using the default exchange).
    pub routing_key: String,
    /// Input column whose text value is published as message bytes.
    pub message_field: String,
    /// Declare `routing_key` as a queue before publishing (default `true`).
    #[serde(default = "default_true")]
    pub declare_queue: bool,
}

/// Default `true`.
fn default_true() -> bool {
    true
}

impl NodeSpec for AmqpProducer {
    const TYPE: &'static str = "amqp_producer";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "send";
    type Config = AmqpProducerConfig;
    const DESCRIPTION: &'static str =
        "Publishes incoming record payloads to an AMQP 0-9-1 exchange/queue (e.g. RabbitMQ).";
    const EXAMPLE: &'static str = r#"- id: send_amqp
  type: amqp_producer
  uri: amqp://guest:guest@127.0.0.1:5672/%2f
  routing_key: orders
  message_field: payload
"#;

    /// Validates non-blank `uri`, `routing_key`, and `message_field`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        for (k, v) in [
            ("uri", &config.uri),
            ("routing_key", &config.routing_key),
            ("message_field", &config.message_field),
        ] {
            if v.trim().is_empty() {
                return Err(Diagnostic::error(format!("`{k}` must not be blank."))
                    .at_path(KeyPath::root().key(k)));
            }
        }
        Ok(Box::new(AmqpProducerRunner { config }))
    }
}

/// Runnable `amqp_producer` node.
struct AmqpProducerRunner {
    /// Validated config.
    config: AmqpProducerConfig,
}

impl Node for AmqpProducerRunner {
    /// Connects to the AMQP broker, publishes one message per record, and forwards batches.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let conn = Connection::connect(&self.config.uri, ConnectionProperties::default())
                .await
                .map_err(|e| Diagnostic::error(format!("AMQP connect failed: {e}")))?;
            let channel = conn
                .create_channel()
                .await
                .map_err(|e| Diagnostic::error(format!("AMQP channel failed: {e}")))?;

            if self.config.declare_queue && self.config.exchange.is_empty() {
                channel
                    .queue_declare(
                        self.config.routing_key.as_str().into(),
                        QueueDeclareOptions::default(),
                        FieldTable::default(),
                    )
                    .await
                    .map_err(|e| Diagnostic::error(format!("AMQP queue_declare failed: {e}")))?;
            }

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let idx = batch
                    .schema()
                    .index_of(&self.config.message_field)
                    .map_err(|_| {
                        Diagnostic::error(format!(
                            "Column \"{}\" not found in input.",
                            self.config.message_field
                        ))
                    })?;
                let col = batch.column(idx);
                for row in 0..batch.num_rows() {
                    if col.is_null(row) {
                        continue;
                    }
                    let payload = array_value_to_string(col, row).unwrap_or_default();
                    channel
                        .basic_publish(
                            self.config.exchange.as_str().into(),
                            self.config.routing_key.as_str().into(),
                            BasicPublishOptions::default(),
                            payload.as_bytes(),
                            BasicProperties::default(),
                        )
                        .await
                        .map_err(|e| Diagnostic::error(format!("AMQP publish failed: {e}")))?
                        .await
                        .map_err(|e| {
                            Diagnostic::error(format!("AMQP publish confirm failed: {e}"))
                        })?;
                }
                let _ = io.output.send(batch).await;
            }
            Ok(())
        })
    }
}

/// `amqp_consumer` node type marker.
pub struct AmqpConsumer;

/// Config of [`AmqpConsumer`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AmqpConsumerConfig {
    /// AMQP broker URI (e.g. `amqp://guest:guest@127.0.0.1:5672/%2f`).
    pub uri: String,
    /// Queue name to consume from.
    pub queue: String,
    /// Output column name for the UTF-8 message body (default `"message"`).
    #[serde(default = "default_message_field")]
    pub message_field: String,
    /// Maximum messages to consume before finishing (omit to stream until timeout/cancel).
    #[serde(default)]
    pub max_messages: Option<usize>,
    /// Idle timeout in milliseconds before stopping (default `5000`).
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    /// Acknowledge consumed deliveries (default `true`).
    #[serde(default = "default_true")]
    pub ack: bool,
}

/// Default `message_field`.
fn default_message_field() -> String {
    "message".to_string()
}

/// Default `timeout_ms: 5000`.
fn default_timeout_ms() -> u64 {
    5000
}

impl NodeSpec for AmqpConsumer {
    const TYPE: &'static str = "amqp_consumer";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "inbox";
    type Config = AmqpConsumerConfig;
    const DESCRIPTION: &'static str = "Consumes messages from an AMQP 0-9-1 queue (e.g. RabbitMQ) and emits `(message, routing_key)` records.";
    const EXAMPLE: &'static str = r#"- id: recv_amqp
  type: amqp_consumer
  uri: amqp://guest:guest@127.0.0.1:5672/%2f
  queue: orders
  max_messages: 100
"#;

    /// Validates non-blank `uri` and `queue`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.uri.trim().is_empty() {
            return Err(
                Diagnostic::error("`uri` must not be blank.").at_path(KeyPath::root().key("uri"))
            );
        }
        if config.queue.trim().is_empty() {
            return Err(Diagnostic::error("`queue` must not be blank.")
                .at_path(KeyPath::root().key("queue")));
        }
        Ok(Box::new(AmqpConsumerRunner { config }))
    }
}

/// Runnable `amqp_consumer` node.
struct AmqpConsumerRunner {
    /// Validated config.
    config: AmqpConsumerConfig,
}

impl Node for AmqpConsumerRunner {
    /// Subscribes to `queue` and emits received messages until `max_messages`, idle timeout, or cancel.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let conn = Connection::connect(&self.config.uri, ConnectionProperties::default())
                .await
                .map_err(|e| Diagnostic::error(format!("AMQP connect failed: {e}")))?;
            let channel = conn
                .create_channel()
                .await
                .map_err(|e| Diagnostic::error(format!("AMQP channel failed: {e}")))?;
            channel
                .queue_declare(
                    self.config.queue.as_str().into(),
                    QueueDeclareOptions::default(),
                    FieldTable::default(),
                )
                .await
                .map_err(|e| Diagnostic::error(format!("AMQP queue_declare failed: {e}")))?;

            let mut consumer = channel
                .basic_consume(
                    self.config.queue.as_str().into(),
                    "smeltd-consumer".into(),
                    BasicConsumeOptions::default(),
                    FieldTable::default(),
                )
                .await
                .map_err(|e| Diagnostic::error(format!("AMQP basic_consume failed: {e}")))?;

            let mut msg_b = StringBuilder::new();
            let mut rk_b = StringBuilder::new();
            let mut count = 0usize;
            let idle = Duration::from_millis(self.config.timeout_ms.max(100));

            loop {
                if self.config.max_messages.is_some_and(|max| count >= max) {
                    break;
                }
                let next_delivery = tokio::select! {
                    () = io.env.cancel.cancelled() => break,
                    res = tokio::time::timeout(idle, consumer.next()) => match res {
                        Ok(Some(d)) => d,
                        _ => break,
                    }
                };
                let delivery = next_delivery
                    .map_err(|e| Diagnostic::error(format!("AMQP delivery error: {e}")))?;
                let text = String::from_utf8_lossy(&delivery.data).into_owned();
                let rk = delivery.routing_key.as_str().to_string();
                if self.config.ack {
                    delivery
                        .ack(BasicAckOptions::default())
                        .await
                        .map_err(|e| Diagnostic::error(format!("AMQP ack failed: {e}")))?;
                }
                msg_b.append_value(text);
                rk_b.append_value(rk);
                count += 1;
            }

            if count > 0 {
                let schema = Arc::new(Schema::new(vec![
                    Field::new(&self.config.message_field, DataType::Utf8, false),
                    Field::new("routing_key", DataType::Utf8, false),
                ]));
                let batch = RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(msg_b.finish()) as ArrayRef,
                        Arc::new(rk_b.finish()) as ArrayRef,
                    ],
                )
                .map_err(|e| {
                    Diagnostic::error("Failed building AMQP batch.").with_detail(e.to_string())
                })?;
                let _ = io.output.send(batch).await;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::StringArray;
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[test]
    fn validates_blank_amqp_config() {
        let bad_p: AmqpProducerConfig = config(json!({
            "uri": "",
            "routing_key": "q",
            "message_field": "m"
        }));
        assert!(AmqpProducer::build(bad_p).is_err());

        let bad_c: AmqpConsumerConfig = config(json!({
            "uri": "amqp://127.0.0.1:5672",
            "queue": ""
        }));
        assert!(AmqpConsumer::build(bad_c).is_err());
    }

    /// End-to-end RabbitMQ testcontainer test (run with `--ignored` against Podman/Docker).
    #[tokio::test]
    #[ignore = "requires container runtime (Podman/Docker)"]
    async fn rabbitmq_testcontainer_producer_consumer_e2e() {
        use testcontainers::core::{IntoContainerPort as _, WaitFor};
        use testcontainers::runners::AsyncRunner as _;
        use testcontainers::{GenericImage, ImageExt as _};

        let container = GenericImage::new("docker.io/library/rabbitmq", "3-alpine")
            .with_exposed_port(5672.tcp())
            .with_wait_for(WaitFor::message_on_stdout("Server startup complete"))
            .with_startup_timeout(Duration::from_secs(60))
            .start()
            .await
            .expect("start rabbitmq");
        let port = container.get_host_port_ipv4(5672).await.expect("port");
        let uri = format!("amqp://guest:guest@127.0.0.1:{port}/%2f");

        let schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec!["hello-amqp", "msg-2"]))],
        )
        .expect("batch");

        let p_cfg: AmqpProducerConfig = config(json!({
            "uri": uri,
            "routing_key": "smeltd_orders",
            "message_field": "payload"
        }));
        collect(AmqpProducer::build(p_cfg).expect("build p"), vec![batch])
            .await
            .expect("publish");

        let c_cfg: AmqpConsumerConfig = config(json!({
            "uri": uri,
            "queue": "smeltd_orders",
            "max_messages": 2,
            "timeout_ms": 5000
        }));
        let out = collect(AmqpConsumer::build(c_cfg).expect("build c"), vec![])
            .await
            .expect("consume");
        assert_eq!(out[0].num_rows(), 2);
        let msgs = out[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert_eq!(msgs.value(0), "hello-amqp");
        assert_eq!(msgs.value(1), "msg-2");
    }
}
