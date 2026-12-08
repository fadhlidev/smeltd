//! `elasticsearch_rest_bulk_insert`: streams incoming records to an
//! Elasticsearch or OpenSearch `/_bulk` endpoint in NDJSON format.
//!
//! ```yaml
//! - id: es_bulk
//!   type: elasticsearch_rest_bulk_insert
//!   url: http://localhost:9200
//!   index: orders
//!   id_field: id
//! ```

use arrow_array::{Array, BooleanArray, Float64Array, Int64Array};
use arrow_cast::display::array_value_to_string;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct ElasticsearchRestBulkInsert;

/// Config of [`ElasticsearchRestBulkInsert`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ElasticsearchRestBulkInsertConfig {
    /// Elasticsearch / OpenSearch base URL (e.g. `http://localhost:9200`).
    pub url: String,
    /// Target index name.
    pub index: String,
    /// Optional input column used as document `_id`.
    #[serde(default)]
    pub id_field: Option<String>,
    /// Number of documents per HTTP `_bulk` request (default `500`).
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// Optional HTTP Basic Auth username.
    #[serde(default)]
    pub user: Option<String>,
    /// Optional HTTP Basic Auth password (`${secret:NAME}`).
    #[serde(default)]
    pub password: Option<String>,
    /// Optional API key (`Authorization: ApiKey ...`).
    #[serde(default)]
    pub api_key: Option<String>,
}

/// Default `batch_size: 500`.
fn default_batch_size() -> usize {
    500
}

impl NodeSpec for ElasticsearchRestBulkInsert {
    const TYPE: &'static str = "elasticsearch_rest_bulk_insert";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "search";
    type Config = ElasticsearchRestBulkInsertConfig;
    const DESCRIPTION: &'static str = "Bulk-indexes incoming records into Elasticsearch or OpenSearch via the REST `/_bulk` NDJSON API.";
    const EXAMPLE: &'static str = r#"- id: es_bulk
  type: elasticsearch_rest_bulk_insert
  url: http://localhost:9200
  index: orders
  id_field: id
"#;

    /// Validates non-blank `url` and `index`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.url.trim().is_empty() {
            return Err(
                Diagnostic::error("`url` must not be blank.").at_path(KeyPath::root().key("url"))
            );
        }
        if config.index.trim().is_empty() {
            return Err(Diagnostic::error("`index` must not be blank.")
                .at_path(KeyPath::root().key("index")));
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Converts one Arrow cell into a JSON [`Value`].
fn cell_to_json(col: &dyn Array, row: usize) -> Value {
    if col.is_null(row) {
        return Value::Null;
    }
    if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        return json!(a.value(row));
    }
    if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
        return json!(a.value(row));
    }
    if let Some(a) = col.as_any().downcast_ref::<BooleanArray>() {
        return json!(a.value(row));
    }
    Value::String(array_value_to_string(col, row).unwrap_or_default())
}

/// Sends one accumulated NDJSON payload to `{url}/_bulk`.
async fn flush_bulk(
    client: &reqwest::Client,
    cfg: &ElasticsearchRestBulkInsertConfig,
    ndjson: &str,
) -> Result<(), Diagnostic> {
    if ndjson.is_empty() {
        return Ok(());
    }
    let endpoint = format!("{}/_bulk", cfg.url.trim_end_matches('/'));
    let mut req = client
        .post(&endpoint)
        .header("content-type", "application/x-ndjson")
        .body(ndjson.to_string());
    if let Some(key) = &cfg.api_key {
        req = req.header("authorization", format!("ApiKey {key}"));
    } else if let Some(u) = &cfg.user {
        req = req.basic_auth(u, cfg.password.as_deref());
    }
    let resp = req
        .send()
        .await
        .map_err(|e| Diagnostic::error(format!("Elasticsearch _bulk request failed: {e}")))?;
    if !resp.status().is_success() {
        return Err(Diagnostic::error(format!(
            "Elasticsearch _bulk returned HTTP {}",
            resp.status()
        )));
    }
    let body: Value = resp
        .json()
        .await
        .map_err(|e| Diagnostic::error(format!("Invalid Elasticsearch _bulk JSON: {e}")))?;
    if body["errors"].as_bool() == Some(true) {
        return Err(Diagnostic::error(
            "Elasticsearch _bulk reported item-level errors.",
        ));
    }
    Ok(())
}

/// Runnable `elasticsearch_rest_bulk_insert` node.
struct Runner {
    /// Validated config.
    config: ElasticsearchRestBulkInsertConfig,
}

impl Node for Runner {
    /// Buffers records into NDJSON chunks of `batch_size` and posts them to `/_bulk`.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let client = reqwest::Client::builder()
                .no_proxy()
                .build()
                .map_err(|e| Diagnostic::error(format!("HTTP client error: {e}")))?;
            let max_docs = self.config.batch_size.max(1);
            let mut ndjson = String::new();
            let mut buffered = 0usize;

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                let schema = batch.schema();
                let id_idx = match &self.config.id_field {
                    Some(name) => Some(schema.index_of(name).map_err(|_| {
                        Diagnostic::error(format!("ID column \"{name}\" not found in input."))
                    })?),
                    None => None,
                };

                for row in 0..batch.num_rows() {
                    let mut meta = Map::new();
                    meta.insert("_index".to_string(), json!(self.config.index));
                    if let Some(ii) = id_idx
                        && !batch.column(ii).is_null(row)
                    {
                        meta.insert(
                            "_id".to_string(),
                            json!(array_value_to_string(batch.column(ii), row).unwrap_or_default()),
                        );
                    }
                    let mut doc = Map::new();
                    for (ci, f) in schema.fields().iter().enumerate() {
                        doc.insert(
                            f.name().clone(),
                            cell_to_json(batch.column(ci).as_ref(), row),
                        );
                    }
                    ndjson.push_str(&json!({ "index": meta }).to_string());
                    ndjson.push('\n');
                    ndjson.push_str(&Value::Object(doc).to_string());
                    ndjson.push('\n');
                    buffered += 1;

                    if buffered >= max_docs {
                        flush_bulk(&client, &self.config, &ndjson).await?;
                        ndjson.clear();
                        buffered = 0;
                    }
                }
                let _ = io.output.send(batch).await;
            }
            flush_bulk(&client, &self.config, &ndjson).await?;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn posts_ndjson_bulk_payload_to_elasticsearch() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let srv = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut req_buf = [0u8; 2048];
                let n = sock.read(&mut req_buf).await.unwrap_or(0);
                let req_str = String::from_utf8_lossy(&req_buf[..n]).to_string();
                let body = r#"{"errors":false,"items":[]}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.shutdown().await;
                return req_str;
            }
            String::new()
        });

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("title", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringArray::from(vec!["Smeltd"])),
            ],
        )
        .expect("batch");

        let cfg: ElasticsearchRestBulkInsertConfig = config(json!({
            "url": format!("http://127.0.0.1:{port}"),
            "index": "orders",
            "id_field": "id"
        }));
        collect(
            ElasticsearchRestBulkInsert::build(cfg).expect("build"),
            vec![batch],
        )
        .await
        .expect("run");

        let captured = srv.await.expect("join");
        assert!(captured.contains("POST /_bulk"));
        assert!(captured.contains("\"_index\":\"orders\""));
        assert!(captured.contains("\"_id\":\"1\""));
    }
}
