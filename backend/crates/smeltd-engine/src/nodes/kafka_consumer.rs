//! `kafka_consumer`: reads messages from an Apache Kafka topic into records
//! with key, message, topic, partition, offset, and timestamp columns.
//!
//! ```yaml
//! - id: read_events
//!   type: kafka_consumer
//!   brokers: ["localhost:9092"]
//!   topic: orders
//!   start_offset: earliest        # earliest (default), latest, or { offset: 100 }
//!   max_records: 10000            # optional cap; stops at high watermark when omitted
//! ```

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use rskafka::client::partition::{OffsetAt, UnknownTopicHandling};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::file_read::arrow_problem;
use super::kafka::{self, KafkaSasl};
use super::postgres::not_blank;
use crate::checkpoint::CheckpointStore;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types::TIMESTAMP_TZ;

/// Default fetch wait time in milliseconds.
const DEFAULT_MAX_WAIT_MS: i32 = 1000;
/// Default fetch max bytes (1 MiB).
const DEFAULT_MAX_BYTES: i32 = 1_048_576;

/// Node type marker.
pub struct KafkaConsumer;

/// Starting offset policy for [`KafkaConsumer`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum StartOffset {
    /// Start at the earliest retained offset (default).
    #[default]
    Earliest,
    /// Start at the current high-watermark offset.
    Latest,
    /// Start at a specific explicit offset.
    Offset(i64),
}

/// Config of [`KafkaConsumer`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct KafkaConsumerConfig {
    /// Bootstrap broker addresses (`host:port`).
    pub brokers: Vec<String>,
    /// Kafka topic to consume from.
    pub topic: String,
    /// Specific partition indices to read; leave out to read all partitions of `topic`.
    #[serde(default)]
    pub partitions: Option<Vec<i32>>,
    /// Starting offset (`earliest`, `latest`, or `{ offset: N }`).
    #[serde(default)]
    pub start_offset: StartOffset,
    /// Optional maximum total records to emit before stopping.
    #[serde(default)]
    pub max_records: Option<usize>,
    /// Maximum wait time per fetch request in milliseconds (default `1000`).
    #[serde(default = "default_max_wait_ms")]
    pub max_wait_ms: i32,
    /// Maximum bytes per fetch request (default `1048576`).
    #[serde(default = "default_max_bytes")]
    pub max_bytes: i32,
    /// Output field name for message key (default `"key"`).
    #[serde(default = "default_key_field")]
    pub key_field: String,
    /// Output field name for message payload (default `"message"`).
    #[serde(default = "default_message_field")]
    pub message_field: String,
    /// Output field name for topic (default `"topic"`).
    #[serde(default = "default_topic_field")]
    pub topic_field: String,
    /// Output field name for partition (default `"partition"`).
    #[serde(default = "default_partition_field")]
    pub partition_field: String,
    /// Output field name for offset (default `"offset"`).
    #[serde(default = "default_offset_field")]
    pub offset_field: String,
    /// Output field name for timestamp (default `"timestamp"`).
    #[serde(default = "default_timestamp_field")]
    pub timestamp_field: String,
    /// Optional SASL credentials.
    #[serde(default)]
    pub sasl: Option<KafkaSasl>,
    /// Keep polling indefinitely for new messages until cancelled or `max_records` is reached.
    #[serde(default)]
    pub continuous: bool,
    /// Optional checkpoint key for persisting and resuming per-partition offsets across restarts.
    #[serde(default)]
    pub checkpoint_key: Option<String>,
}

/// Default `max_wait_ms`.
fn default_max_wait_ms() -> i32 {
    DEFAULT_MAX_WAIT_MS
}

/// Default `max_bytes`.
fn default_max_bytes() -> i32 {
    DEFAULT_MAX_BYTES
}

/// Default `key_field`.
fn default_key_field() -> String {
    "key".to_owned()
}

/// Default `message_field`.
fn default_message_field() -> String {
    "message".to_owned()
}

/// Default `topic_field`.
fn default_topic_field() -> String {
    "topic".to_owned()
}

/// Default `partition_field`.
fn default_partition_field() -> String {
    "partition".to_owned()
}

/// Default `offset_field`.
fn default_offset_field() -> String {
    "offset".to_owned()
}

/// Default `timestamp_field`.
fn default_timestamp_field() -> String {
    "timestamp".to_owned()
}

impl NodeSpec for KafkaConsumer {
    const TYPE: &'static str = "kafka_consumer";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "radio";
    type Config = KafkaConsumerConfig;
    const DESCRIPTION: &'static str = "Reads messages from an Apache Kafka topic into records.";
    const EXAMPLE: &'static str = r#"- id: read_events
  type: kafka_consumer
  brokers: ["localhost:9092"]
  topic: orders
  start_offset: earliest
  max_records: 1000
"#;

    /// Validates broker list, topic, partitions, limits, and output field names.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Consumer {
            spec: check(config)?,
        }))
    }
}

/// Validated configuration passed to [`Consumer`].
struct Checked {
    /// Bootstrap brokers.
    brokers: Vec<String>,
    /// Topic to read.
    topic: String,
    /// Optional explicit partitions.
    partitions: Option<Vec<i32>>,
    /// Starting offset policy.
    start_offset: StartOffset,
    /// Optional total record cap.
    max_records: Option<usize>,
    /// Fetch wait time in ms.
    max_wait_ms: i32,
    /// Fetch max bytes.
    max_bytes: i32,
    /// Output field names `[key, message, topic, partition, offset, timestamp]`.
    fields: [String; 6],
    /// Optional SASL auth.
    sasl: Option<KafkaSasl>,
    /// Whether to poll continuously until cancelled.
    continuous: bool,
    /// Optional checkpoint key for durable offset resume.
    checkpoint_key: Option<String>,
}

/// Validates `config`.
fn check(config: KafkaConsumerConfig) -> Result<Checked, Diagnostic> {
    kafka::check_common(&config.brokers, &config.topic, config.sasl.as_ref())?;
    if let Some(ref ps) = config.partitions {
        if ps.is_empty() {
            return Err(Diagnostic::error(
                "\"partitions\" needs at least one partition, or leave it out for all partitions.",
            )
            .at_path(KeyPath::root().key("partitions")));
        }
        for (i, &p) in ps.iter().enumerate() {
            if p < 0 {
                return Err(Diagnostic::error("Partition index must be 0 or greater.")
                    .at_path(KeyPath::root().key("partitions").index(i)));
            }
        }
    }
    if let StartOffset::Offset(o) = config.start_offset
        && o < 0
    {
        return Err(Diagnostic::error("Start offset must be 0 or greater.")
            .at_path(KeyPath::root().key("start_offset")));
    }
    if config.max_wait_ms <= 0 {
        return Err(Diagnostic::error("\"max_wait_ms\" must be at least 1.")
            .at_path(KeyPath::root().key("max_wait_ms")));
    }
    if config.max_bytes <= 0 {
        return Err(Diagnostic::error("\"max_bytes\" must be at least 1.")
            .at_path(KeyPath::root().key("max_bytes")));
    }
    let named = [
        ("key_field", config.key_field),
        ("message_field", config.message_field),
        ("topic_field", config.topic_field),
        ("partition_field", config.partition_field),
        ("offset_field", config.offset_field),
        ("timestamp_field", config.timestamp_field),
    ];
    let mut seen = HashSet::with_capacity(6);
    for (k, v) in &named {
        not_blank(k, v)?;
        if !seen.insert(v.as_str()) {
            return Err(
                Diagnostic::error(format!("Output field \"{v}\" is listed twice."))
                    .at_path(KeyPath::root().key(*k)),
            );
        }
    }
    let [f0, f1, f2, f3, f4, f5] = named.map(|(_, v)| v);
    Ok(Checked {
        brokers: config.brokers,
        topic: config.topic,
        partitions: config.partitions,
        start_offset: config.start_offset,
        max_records: config.max_records,
        max_wait_ms: config.max_wait_ms,
        max_bytes: config.max_bytes,
        fields: [f0, f1, f2, f3, f4, f5],
        sasl: config.sasl,
        continuous: config.continuous,
        checkpoint_key: config.checkpoint_key,
    })
}

/// Runnable `kafka_consumer` node.
struct Consumer {
    /// Validated configuration.
    spec: Checked,
}

impl Node for Consumer {
    /// Connects to Kafka, resolves partitions, and streams fetched messages downstream.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let client = kafka::connect(&self.spec.brokers, self.spec.sasl.as_ref()).await?;
            let partitions = match &self.spec.partitions {
                Some(ps) => ps.clone(),
                None => {
                    let topics = client.list_topics().await.map_err(|e| {
                        Diagnostic::error("Could not list Kafka topics.").with_detail(e.to_string())
                    })?;
                    topics
                        .into_iter()
                        .find(|t| t.name == self.spec.topic)
                        .map(|t| t.partitions.into_iter().collect())
                        .ok_or_else(|| {
                            Diagnostic::error(format!(
                                "Kafka topic \"{}\" was not found.",
                                self.spec.topic
                            ))
                        })?
                }
            };

            let schema = Arc::new(Schema::new(vec![
                Field::new(&self.spec.fields[0], DataType::Utf8, true),
                Field::new(&self.spec.fields[1], DataType::Utf8, true),
                Field::new(&self.spec.fields[2], DataType::Utf8, false),
                Field::new(&self.spec.fields[3], DataType::Int64, false),
                Field::new(&self.spec.fields[4], DataType::Int64, false),
                Field::new(
                    &self.spec.fields[5],
                    DataType::Timestamp(TimeUnit::Microsecond, Some(TIMESTAMP_TZ.into())),
                    false,
                ),
            ]));

            let cp_store = CheckpointStore::from_run_context(&io.env.run);
            let mut cp_state: BTreeMap<String, serde_json::Value> = match &self.spec.checkpoint_key
            {
                Some(key) => cp_store
                    .load(key)
                    .map_err(|e| {
                        Diagnostic::error(format!("Could not load Kafka checkpoint \"{key}\"."))
                            .with_detail(e.to_string())
                    })?
                    .map(|c| c.state)
                    .unwrap_or_default(),
                None => BTreeMap::new(),
            };

            let mut part_clients = Vec::with_capacity(partitions.len());
            let mut next_offsets: BTreeMap<i32, i64> = BTreeMap::new();
            let mut high_marks: BTreeMap<i32, i64> = BTreeMap::new();

            for partition in &partitions {
                let part = client
                    .partition_client(
                        self.spec.topic.clone(),
                        *partition,
                        UnknownTopicHandling::Error,
                    )
                    .await
                    .map_err(|e| {
                        Diagnostic::error(format!(
                            "Could not open Kafka topic \"{}\" partition {partition}.",
                            self.spec.topic
                        ))
                        .with_detail(e.to_string())
                    })?;

                let high = part.get_offset(OffsetAt::Latest).await.map_err(|e| {
                    Diagnostic::error("Could not read Kafka latest offset.")
                        .with_detail(e.to_string())
                })?;
                let saved = cp_state
                    .get(&partition.to_string())
                    .and_then(serde_json::Value::as_i64);
                let start = match saved {
                    Some(o) => o,
                    None => match self.spec.start_offset {
                        StartOffset::Earliest => {
                            part.get_offset(OffsetAt::Earliest).await.map_err(|e| {
                                Diagnostic::error("Could not read Kafka earliest offset.")
                                    .with_detail(e.to_string())
                            })?
                        }
                        StartOffset::Latest => high,
                        StartOffset::Offset(o) => o,
                    },
                };
                next_offsets.insert(*partition, start);
                high_marks.insert(*partition, high);
                part_clients.push((*partition, part));
            }

            let mut total = 0usize;
            loop {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                if self.spec.max_records.is_some_and(|m| total >= m) {
                    break;
                }

                let mut any_fetched = false;
                let mut any_pending_batch = false;

                for (partition, part) in &part_clients {
                    if io.env.cancel.is_cancelled()
                        || self.spec.max_records.is_some_and(|m| total >= m)
                    {
                        break;
                    }
                    let next_offset = next_offsets.get(partition).copied().unwrap_or(0);
                    let high = high_marks.get(partition).copied().unwrap_or(0);
                    if !self.spec.continuous && next_offset >= high {
                        continue;
                    }

                    let fetch_fut = part.fetch_records(
                        next_offset,
                        1..self.spec.max_bytes,
                        self.spec.max_wait_ms,
                    );
                    let fetched = tokio::select! {
                        () = io.env.cancel.cancelled() => break,
                        res = fetch_fut => res,
                    };
                    let (mut recs, _wm) = fetched.map_err(|e| {
                        Diagnostic::error(format!(
                            "Could not fetch records from Kafka topic \"{}\".",
                            self.spec.topic
                        ))
                        .with_detail(e.to_string())
                    })?;

                    if recs.is_empty() {
                        continue;
                    }
                    any_fetched = true;

                    if let Some(limit) = self.spec.max_records {
                        let remain = limit.saturating_sub(total);
                        if remain == 0 {
                            break;
                        }
                        if recs.len() > remain {
                            recs.truncate(remain);
                        }
                    }
                    if let Some(last) = recs.last() {
                        let advanced = last.offset + 1;
                        next_offsets.insert(*partition, advanced);
                        cp_state.insert(partition.to_string(), serde_json::json!(advanced));
                        if !self.spec.continuous && advanced < high {
                            any_pending_batch = true;
                        }
                    }
                    total += recs.len();

                    let keys: Vec<Option<String>> = recs
                        .iter()
                        .map(|r| {
                            r.record
                                .key
                                .as_ref()
                                .map(|b| String::from_utf8_lossy(b).into_owned())
                        })
                        .collect();
                    let msgs: Vec<Option<String>> = recs
                        .iter()
                        .map(|r| {
                            r.record
                                .value
                                .as_ref()
                                .map(|b| String::from_utf8_lossy(b).into_owned())
                        })
                        .collect();
                    let topics = vec![self.spec.topic.as_str(); recs.len()];
                    let parts = vec![i64::from(*partition); recs.len()];
                    let offsets: Vec<i64> = recs.iter().map(|r| r.offset).collect();
                    let timestamps: Vec<i64> = recs
                        .iter()
                        .map(|r| r.record.timestamp.timestamp_micros())
                        .collect();

                    let cols: Vec<ArrayRef> = vec![
                        Arc::new(StringArray::from(keys)),
                        Arc::new(StringArray::from(msgs)),
                        Arc::new(StringArray::from(topics)),
                        Arc::new(Int64Array::from(parts)),
                        Arc::new(Int64Array::from(offsets)),
                        Arc::new(
                            TimestampMicrosecondArray::from(timestamps).with_timezone(TIMESTAMP_TZ),
                        ),
                    ];
                    let batch =
                        RecordBatch::try_new(schema.clone(), cols).map_err(arrow_problem)?;
                    if !io.output.send(batch).await {
                        if let Some(key) = &self.spec.checkpoint_key {
                            let _ = cp_store.save(key, cp_state.clone());
                        }
                        return Ok(());
                    }
                    if let Some(key) = &self.spec.checkpoint_key {
                        cp_store.save(key, cp_state.clone()).map_err(|e| {
                            Diagnostic::error(format!("Could not save Kafka checkpoint \"{key}\"."))
                                .with_detail(e.to_string())
                        })?;
                    }
                }

                if !self.spec.continuous && !any_pending_batch {
                    break;
                }
                if self.spec.continuous && !any_fetched {
                    tokio::select! {
                        () = io.env.cancel.cancelled() => break,
                        () = tokio::time::sleep(Duration::from_millis(50)) => {}
                    }
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::config;

    /// Config validation catches empty brokers, blank topic, bad partitions/offsets/limits, and duplicate fields.
    #[test]
    fn checks_config() {
        for bad in [
            json!({ "brokers": [], "topic": "t" }),
            json!({ "brokers": ["localhost:9092"], "topic": " " }),
            json!({ "brokers": ["localhost:9092"], "topic": "t", "partitions": [] }),
            json!({ "brokers": ["localhost:9092"], "topic": "t", "partitions": [-1] }),
            json!({ "brokers": ["localhost:9092"], "topic": "t", "start_offset": { "offset": -5 } }),
            json!({ "brokers": ["localhost:9092"], "topic": "t", "max_wait_ms": 0 }),
            json!({ "brokers": ["localhost:9092"], "topic": "t", "max_bytes": 0 }),
            json!({ "brokers": ["localhost:9092"], "topic": "t", "key_field": "x", "message_field": "x" }),
        ] {
            let cfg: KafkaConsumerConfig = config(bad);
            assert!(KafkaConsumer::build(cfg).is_err());
        }
        let ok: KafkaConsumerConfig = config(json!({
            "brokers": ["localhost:9092"],
            "topic": "events",
            "partitions": [0, 1],
            "start_offset": "earliest",
            "max_records": 100
        }));
        assert!(KafkaConsumer::build(ok).is_ok());
    }
}
