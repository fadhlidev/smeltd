//! `kafka_producer`: publishes incoming records to an Apache Kafka topic and
//! passes the records downstream unchanged.
//!
//! ```yaml
//! - id: publish_events
//!   type: kafka_producer
//!   brokers: ["localhost:9092"]
//!   topic: orders
//!   partition: 0                  # default 0
//!   key_field: order_id           # optional message key field
//!   message_field: payload        # incoming field sent as record value
//!   compression: snappy           # none, gzip, snappy, lz4, zstd
//!   batch_size: 1000              # records per produce call
//! ```

use std::collections::BTreeMap;

use arrow_array::cast::AsArray;
use arrow_array::{Array as _, ArrayRef};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::DataType;
use chrono::Utc;
use rskafka::client::partition::{Compression, UnknownTopicHandling};
use rskafka::record::Record;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::kafka::{self, KafkaSasl};
use super::keys::find as find_field;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Default records per `produce` call.
const DEFAULT_BATCH_SIZE: usize = 1000;

/// Node type marker.
pub struct KafkaProducer;

/// Compression codec for produced Kafka batches.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum KafkaCompression {
    /// No compression (default).
    #[default]
    None,
    /// Gzip compression.
    Gzip,
    /// Snappy compression.
    Snappy,
    /// LZ4 compression.
    Lz4,
    /// Zstandard compression.
    Zstd,
}

impl KafkaCompression {
    /// Converts to `rskafka`'s [`Compression`].
    fn into_rskafka(self) -> Compression {
        match self {
            Self::None => Compression::NoCompression,
            Self::Gzip => Compression::Gzip,
            Self::Snappy => Compression::Snappy,
            Self::Lz4 => Compression::Lz4,
            Self::Zstd => Compression::Zstd,
        }
    }
}

/// Config of [`KafkaProducer`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct KafkaProducerConfig {
    /// Bootstrap broker addresses (`host:port`).
    pub brokers: Vec<String>,
    /// Target Kafka topic name.
    pub topic: String,
    /// Target partition index (default `0`).
    #[serde(default)]
    pub partition: i32,
    /// Optional incoming field serialized as the Kafka message key.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub key_field: Option<String>,
    /// Incoming field serialized as the Kafka message value.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub message_field: String,
    /// Compression codec for produced record batches (default `none`).
    #[serde(default)]
    pub compression: KafkaCompression,
    /// Maximum records grouped into one `produce` call (default `1000`).
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// Optional SASL credentials.
    #[serde(default)]
    pub sasl: Option<KafkaSasl>,
}

/// Default `batch_size`.
fn default_batch_size() -> usize {
    DEFAULT_BATCH_SIZE
}

impl NodeSpec for KafkaProducer {
    const TYPE: &'static str = "kafka_producer";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "send";
    const SINGLE_COPY: bool = true;
    type Config = KafkaProducerConfig;
    const DESCRIPTION: &'static str = "Publishes incoming records to an Apache Kafka topic.";
    const EXAMPLE: &'static str = r#"- id: publish_events
  type: kafka_producer
  brokers: ["localhost:9092"]
  topic: orders
  key_field: order_id
  message_field: payload
  compression: snappy
"#;

    /// Validates broker list, topic, partition, field names, and batch size.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Producer {
            spec: check(config)?,
        }))
    }
}

/// Validated configuration passed to [`Producer`].
struct Checked {
    /// Bootstrap brokers.
    brokers: Vec<String>,
    /// Target topic.
    topic: String,
    /// Target partition.
    partition: i32,
    /// Optional key field.
    key_field: Option<String>,
    /// Message payload field.
    message_field: String,
    /// Compression codec.
    compression: KafkaCompression,
    /// Records per produce call.
    batch_size: usize,
    /// Optional SASL auth.
    sasl: Option<KafkaSasl>,
}

/// Validates `config`.
fn check(config: KafkaProducerConfig) -> Result<Checked, Diagnostic> {
    kafka::check_common(&config.brokers, &config.topic, config.sasl.as_ref())?;
    if config.partition < 0 {
        return Err(Diagnostic::error("\"partition\" must be 0 or greater.")
            .at_path(KeyPath::root().key("partition")));
    }
    if config.message_field.trim().is_empty() {
        return Err(Diagnostic::error("\"message_field\" needs a field name.")
            .at_path(KeyPath::root().key("message_field")));
    }
    if let Some(ref k) = config.key_field
        && k.trim().is_empty()
    {
        return Err(Diagnostic::error("\"key_field\" can't be empty.")
            .at_path(KeyPath::root().key("key_field")));
    }
    if config.batch_size == 0 {
        return Err(Diagnostic::error("\"batch_size\" must be at least 1.")
            .at_path(KeyPath::root().key("batch_size")));
    }
    Ok(Checked {
        brokers: config.brokers,
        topic: config.topic,
        partition: config.partition,
        key_field: config.key_field,
        message_field: config.message_field,
        compression: config.compression,
        batch_size: config.batch_size,
        sasl: config.sasl,
    })
}

/// Runnable `kafka_producer` node.
struct Producer {
    /// Validated configuration.
    spec: Checked,
}

impl Node for Producer {
    /// Connects to Kafka, produces incoming records in batches, and passes them on.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let client = kafka::connect(&self.spec.brokers, self.spec.sasl.as_ref()).await?;
            let part = client
                .partition_client(
                    self.spec.topic.clone(),
                    self.spec.partition,
                    UnknownTopicHandling::Retry,
                )
                .await
                .map_err(|e| {
                    Diagnostic::error(format!(
                        "Could not open Kafka topic \"{}\" partition {}.",
                        self.spec.topic, self.spec.partition
                    ))
                    .with_detail(e.to_string())
                })?;

            let compression = self.spec.compression.into_rskafka();
            while let Some(batch) = io.input.recv().await {
                if batch.num_rows() > 0 {
                    let msg_idx = find_field(
                        batch.schema_ref(),
                        &self.spec.message_field,
                        KeyPath::root().key("message_field"),
                    )?;
                    let key_idx = match &self.spec.key_field {
                        Some(kf) => Some(find_field(
                            batch.schema_ref(),
                            kf,
                            KeyPath::root().key("key_field"),
                        )?),
                        None => None,
                    };

                    let records = encode_records(
                        batch.column(msg_idx),
                        key_idx.map(|i| batch.column(i)),
                        batch.num_rows(),
                    )?;
                    for chunk in records.chunks(self.spec.batch_size) {
                        part.produce(chunk.to_vec(), compression)
                            .await
                            .map_err(|e| {
                                Diagnostic::error(format!(
                                    "Could not publish batch to Kafka topic \"{}\".",
                                    self.spec.topic
                                ))
                                .with_detail(e.to_string())
                            })?;
                    }
                }
                if !io.output.send(batch).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

/// Encodes `rows` of `msg_col` (and optional `key_col`) into `rskafka::record::Record`s.
fn encode_records(
    msg_col: &ArrayRef,
    key_col: Option<&ArrayRef>,
    rows: usize,
) -> Result<Vec<Record>, Diagnostic> {
    let opts = FormatOptions::default();
    let msg_fmt = if matches!(
        msg_col.data_type(),
        DataType::Binary | DataType::LargeBinary
    ) {
        None
    } else {
        Some(
            ArrayFormatter::try_new(msg_col.as_ref(), &opts).map_err(|e| {
                Diagnostic::error("Could not format Kafka message column.")
                    .with_detail(e.to_string())
            })?,
        )
    };
    let key_fmt = match key_col {
        Some(kc) if !matches!(kc.data_type(), DataType::Binary | DataType::LargeBinary) => {
            Some(ArrayFormatter::try_new(kc.as_ref(), &opts).map_err(|e| {
                Diagnostic::error("Could not format Kafka key column.").with_detail(e.to_string())
            })?)
        }
        _ => None,
    };

    let now = Utc::now();
    let mut out = Vec::with_capacity(rows);
    for row in 0..rows {
        let value = bytes_at(msg_col, msg_fmt.as_ref(), row);
        let key = key_col.and_then(|kc| bytes_at(kc, key_fmt.as_ref(), row));
        out.push(Record {
            key,
            value,
            headers: BTreeMap::new(),
            timestamp: now,
        });
    }
    Ok(out)
}

/// Extracts raw bytes from `col` at `row` (`None` if null).
fn bytes_at(col: &ArrayRef, fmt: Option<&ArrayFormatter<'_>>, row: usize) -> Option<Vec<u8>> {
    if col.is_null(row) {
        return None;
    }
    match col.data_type() {
        DataType::Binary => Some(col.as_binary::<i32>().value(row).to_vec()),
        DataType::LargeBinary => Some(col.as_binary::<i64>().value(row).to_vec()),
        _ => fmt.map(|f| f.value(row).to_string().into_bytes()),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::config;

    /// Config validation catches empty brokers, blank topic/message_field, negative partition, and zero batch_size.
    #[test]
    fn checks_config() {
        for bad in [
            json!({ "brokers": [], "topic": "t", "message_field": "m" }),
            json!({ "brokers": [" "], "topic": "t", "message_field": "m" }),
            json!({ "brokers": ["localhost:9092"], "topic": "", "message_field": "m" }),
            json!({ "brokers": ["localhost:9092"], "topic": "t", "partition": -1, "message_field": "m" }),
            json!({ "brokers": ["localhost:9092"], "topic": "t", "message_field": " " }),
            json!({ "brokers": ["localhost:9092"], "topic": "t", "message_field": "m", "key_field": "" }),
            json!({ "brokers": ["localhost:9092"], "topic": "t", "message_field": "m", "batch_size": 0 }),
        ] {
            let cfg: KafkaProducerConfig = config(bad);
            assert!(KafkaProducer::build(cfg).is_err());
        }
        let ok: KafkaProducerConfig = config(json!({
            "brokers": ["localhost:9092"],
            "topic": "events",
            "key_field": "k",
            "message_field": "v",
            "compression": "zstd"
        }));
        assert!(KafkaProducer::build(ok).is_ok());
    }
}
