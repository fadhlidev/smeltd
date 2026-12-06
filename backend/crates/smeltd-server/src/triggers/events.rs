//! Event trigger pollers for S3 file-landing (`opendal`) and Kafka messages
//! (`rskafka`), backed by `smeltd_engine::checkpoint::CheckpointStore` so each
//! event fires a run at most once.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;

use globset::Glob;
use opendal::Operator;
use opendal::services::S3;
use rskafka::client::ClientBuilder;
use rskafka::client::partition::{OffsetAt, UnknownTopicHandling};
use serde_json::{Value, json};
use smeltd_engine::checkpoint::CheckpointStore;

use super::store::TriggerRule;

/// Polls an S3-compatible bucket for newly landed objects matching `rule.s3`
/// and returns one parameter map (`trigger_bucket`, `trigger_file`) per new file.
///
/// Seen object keys are persisted in [`CheckpointStore`] so repeated polls
/// never fire duplicate runs for the same file.
///
/// # Errors
/// Returns an error string if the S3 client, glob pattern, or checkpoint fails.
pub async fn poll_s3_landing(
    rule: &TriggerRule,
    project_dir: &Path,
) -> Result<Vec<BTreeMap<String, Value>>, String> {
    let cfg = rule
        .s3
        .as_ref()
        .ok_or_else(|| "trigger missing `s3` configuration".to_string())?;

    static OPENDAL_INIT: std::sync::Once = std::sync::Once::new();
    OPENDAL_INIT.call_once(opendal::install_default);

    let mut builder = S3::default().bucket(&cfg.bucket).region(&cfg.region);
    if let Some(ep) = &cfg.endpoint {
        builder = builder.endpoint(ep);
    }
    if let Some(ak) = &cfg.access_key_id {
        builder = builder.access_key_id(ak);
    }
    if let Some(sk) = &cfg.secret_access_key {
        builder = builder.secret_access_key(sk);
    }
    let op = Operator::new(builder).map_err(|e| format!("S3 trigger operator init failed: {e}"))?;

    let matcher = match &cfg.glob {
        Some(pattern) if !pattern.is_empty() => Some(
            Glob::new(pattern)
                .map_err(|e| format!("invalid S3 trigger glob `{pattern}`: {e}"))?
                .compile_matcher(),
        ),
        _ => None,
    };

    let cp_store = CheckpointStore::for_dir(project_dir);
    let cp_key = format!("trigger-s3-{}", rule.id);
    let mut seen: HashSet<String> = cp_store
        .load(&cp_key)
        .map_err(|e| format!("load S3 trigger checkpoint: {e}"))?
        .and_then(|cp| cp.state.get("seen").cloned())
        .and_then(|v| serde_json::from_value::<Vec<String>>(v).ok())
        .unwrap_or_default()
        .into_iter()
        .collect();

    let prefix = if cfg.prefix.is_empty() || cfg.prefix.ends_with('/') {
        cfg.prefix.clone()
    } else {
        format!("{}/", cfg.prefix)
    };
    let entries = op
        .list_with(&prefix)
        .recursive(true)
        .await
        .map_err(|e| format!("S3 trigger list failed: {e}"))?;

    let mut fired = Vec::new();
    for entry in entries {
        if entry.metadata().is_dir() {
            continue;
        }
        let path = entry.path().to_string();
        if seen.contains(&path) {
            continue;
        }
        if let Some(m) = &matcher {
            let file_name = Path::new(&path)
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or(&path);
            if !m.is_match(&path) && !m.is_match(file_name) {
                continue;
            }
        }
        seen.insert(path.clone());
        let mut params = rule.default_params.clone();
        params.insert(
            "trigger_bucket".to_string(),
            Value::String(cfg.bucket.clone()),
        );
        params.insert("trigger_file".to_string(), Value::String(path));
        fired.push(params);
    }

    if !fired.is_empty() {
        let mut sorted: Vec<String> = seen.into_iter().collect();
        sorted.sort();
        let mut state = BTreeMap::new();
        state.insert("seen".to_string(), json!(sorted));
        cp_store
            .save(&cp_key, state)
            .map_err(|e| format!("save S3 trigger checkpoint: {e}"))?;
    }

    Ok(fired)
}

/// Polls a Kafka topic partition for new messages past the saved checkpoint
/// offset and returns one parameter map per message (`trigger_topic`,
/// `trigger_partition`, `trigger_offset`, `trigger_key`, `trigger_message`).
///
/// # Errors
/// Returns an error string if connecting, fetching, or saving the checkpoint fails.
pub async fn poll_kafka_messages(
    rule: &TriggerRule,
    project_dir: &Path,
    max_messages: usize,
) -> Result<Vec<BTreeMap<String, Value>>, String> {
    let cfg = rule
        .kafka
        .as_ref()
        .ok_or_else(|| "trigger missing `kafka` configuration".to_string())?;

    let client = ClientBuilder::new(cfg.brokers.clone())
        .build()
        .await
        .map_err(|e| format!("Kafka trigger connect failed: {e}"))?;
    let part = client
        .partition_client(
            cfg.topic.clone(),
            cfg.partition,
            UnknownTopicHandling::Error,
        )
        .await
        .map_err(|e| format!("Kafka trigger partition open failed: {e}"))?;

    let high = part
        .get_offset(OffsetAt::Latest)
        .await
        .map_err(|e| format!("Kafka trigger latest offset failed: {e}"))?;

    let cp_store = CheckpointStore::for_dir(project_dir);
    let cp_key = format!("trigger-kafka-{}", rule.id);
    let saved_offset = cp_store
        .load(&cp_key)
        .map_err(|e| format!("load Kafka trigger checkpoint: {e}"))?
        .and_then(|cp| cp.get_i64("next_offset"));

    let mut next_offset = match saved_offset {
        Some(o) => o,
        None => part
            .get_offset(OffsetAt::Earliest)
            .await
            .map_err(|e| format!("Kafka trigger earliest offset failed: {e}"))?,
    };

    let mut fired = Vec::new();
    while next_offset < high && fired.len() < max_messages {
        let (recs, _wm) = part
            .fetch_records(next_offset, 1..1_048_576, 500)
            .await
            .map_err(|e| format!("Kafka trigger fetch failed: {e}"))?;
        if recs.is_empty() {
            break;
        }
        for rec in recs {
            if fired.len() >= max_messages {
                break;
            }
            next_offset = rec.offset + 1;
            let key = rec
                .record
                .key
                .as_ref()
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .unwrap_or_default();
            let message = rec
                .record
                .value
                .as_ref()
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .unwrap_or_default();
            let mut params = rule.default_params.clone();
            params.insert(
                "trigger_topic".to_string(),
                Value::String(cfg.topic.clone()),
            );
            params.insert("trigger_partition".to_string(), json!(cfg.partition));
            params.insert("trigger_offset".to_string(), json!(rec.offset));
            params.insert("trigger_key".to_string(), Value::String(key));
            params.insert("trigger_message".to_string(), Value::String(message));
            fired.push(params);
        }
    }

    if !fired.is_empty() {
        let mut state = BTreeMap::new();
        state.insert("next_offset".to_string(), json!(next_offset));
        cp_store
            .save(&cp_key, state)
            .map_err(|e| format!("save Kafka trigger checkpoint: {e}"))?;
    }

    Ok(fired)
}
