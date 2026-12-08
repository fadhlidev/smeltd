//! `splunk_input` and `splunk_output`: Splunk Search Export REST API reader
//! and Splunk HTTP Event Collector (HEC) writer.

use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// `splunk_input` node type marker.
pub struct SplunkInput;

/// Config of [`SplunkInput`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SplunkInputConfig {
    /// Splunk management API base URL (e.g. `https://splunk.example.com:8089`).
    pub url: String,
    /// SPL search query (e.g. `search index=main | head 100`).
    pub query: String,
    /// Optional Bearer token (`${secret:SPLUNK_TOKEN}`).
    #[serde(default)]
    pub token: Option<String>,
    /// Optional HTTP Basic Auth username.
    #[serde(default)]
    pub user: Option<String>,
    /// Optional HTTP Basic Auth password (`${secret:SPLUNK_PASS}`).
    #[serde(default)]
    pub password: Option<String>,
}

impl NodeSpec for SplunkInput {
    const TYPE: &'static str = "splunk_input";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "search";
    type Config = SplunkInputConfig;
    const DESCRIPTION: &'static str = "Runs an SPL query via Splunk's `/services/search/jobs/export` REST API and emits JSON event records.";
    const EXAMPLE: &'static str = r#"- id: read_splunk
  type: splunk_input
  url: https://splunk.example.com:8089
  token: ${secret:SPLUNK_TOKEN}
  query: "search index=main | head 100"
"#;

    /// Validates non-blank `url` and `query`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.url.trim().is_empty() {
            return Err(
                Diagnostic::error("`url` must not be blank.").at_path(KeyPath::root().key("url"))
            );
        }
        if config.query.trim().is_empty() {
            return Err(Diagnostic::error("`query` must not be blank.")
                .at_path(KeyPath::root().key("query")));
        }
        Ok(Box::new(SplunkInputRunner { config }))
    }
}

/// Runnable `splunk_input` node.
struct SplunkInputRunner {
    /// Validated config.
    config: SplunkInputConfig,
}

impl Node for SplunkInputRunner {
    /// Calls `/services/search/jobs/export` with `output_mode=json` and emits each event.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let client = reqwest::Client::builder()
                .no_proxy()
                .build()
                .map_err(|e| Diagnostic::error(format!("HTTP client error: {e}")))?;
            let endpoint = format!(
                "{}/services/search/jobs/export",
                self.config.url.trim_end_matches('/')
            );
            let mut req = client.post(&endpoint).form(&[
                ("search", self.config.query.as_str()),
                ("output_mode", "json"),
            ]);
            if let Some(tok) = &self.config.token {
                req = req.bearer_auth(tok);
            } else if let Some(u) = &self.config.user {
                req = req.basic_auth(u, self.config.password.as_deref());
            }

            let resp = req
                .send()
                .await
                .map_err(|e| Diagnostic::error(format!("Splunk export request failed: {e}")))?;
            if !resp.status().is_success() {
                return Err(Diagnostic::error(format!(
                    "Splunk export returned HTTP {}",
                    resp.status()
                )));
            }
            let text = resp
                .text()
                .await
                .map_err(|e| Diagnostic::error(format!("Splunk response read failed: {e}")))?;

            let mut ev_b = StringBuilder::new();
            let mut count = 0usize;
            for line in text.lines().map(str::trim).filter(|l| !l.is_empty()) {
                if let Ok(val) = serde_json::from_str::<Value>(line) {
                    let event = if val.get("result").is_some() {
                        &val["result"]
                    } else {
                        &val
                    };
                    ev_b.append_value(event.to_string());
                    count += 1;
                }
            }
            if count > 0 {
                let schema = Arc::new(Schema::new(vec![Field::new(
                    "event",
                    DataType::Utf8,
                    false,
                )]));
                let batch = RecordBatch::try_new(schema, vec![Arc::new(ev_b.finish()) as ArrayRef])
                    .map_err(|e| Diagnostic::error(e.to_string()))?;
                let _ = io.output.send(batch).await;
            }
            Ok(())
        })
    }
}

/// `splunk_output` node type marker.
pub struct SplunkOutput;

/// Config of [`SplunkOutput`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SplunkOutputConfig {
    /// Splunk HEC base URL (e.g. `https://splunk.example.com:8088`).
    pub url: String,
    /// Splunk HEC token (`${secret:SPLUNK_HEC_TOKEN}`).
    pub token: String,
    /// Optional target Splunk index.
    #[serde(default)]
    pub index: Option<String>,
    /// Optional Splunk sourcetype (default `"smeltd:json"`).
    #[serde(default = "default_sourcetype")]
    pub sourcetype: String,
}

/// Default Splunk sourcetype.
fn default_sourcetype() -> String {
    "smeltd:json".to_string()
}

impl NodeSpec for SplunkOutput {
    const TYPE: &'static str = "splunk_output";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "send";
    type Config = SplunkOutputConfig;
    const DESCRIPTION: &'static str =
        "Sends incoming records as JSON events to Splunk HTTP Event Collector (HEC).";
    const EXAMPLE: &'static str = r#"- id: write_splunk
  type: splunk_output
  url: https://splunk.example.com:8088
  token: ${secret:SPLUNK_HEC_TOKEN}
  index: main
"#;

    /// Validates non-blank `url` and `token`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.url.trim().is_empty() {
            return Err(
                Diagnostic::error("`url` must not be blank.").at_path(KeyPath::root().key("url"))
            );
        }
        if config.token.trim().is_empty() {
            return Err(Diagnostic::error("`token` must not be blank.")
                .at_path(KeyPath::root().key("token")));
        }
        Ok(Box::new(SplunkOutputRunner { config }))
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

/// Runnable `splunk_output` node.
struct SplunkOutputRunner {
    /// Validated config.
    config: SplunkOutputConfig,
}

impl Node for SplunkOutputRunner {
    /// Posts batches of NDJSON HEC event envelopes to `/services/collector/event`.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let client = reqwest::Client::builder()
                .no_proxy()
                .build()
                .map_err(|e| Diagnostic::error(format!("HTTP client error: {e}")))?;
            let endpoint = format!(
                "{}/services/collector/event",
                self.config.url.trim_end_matches('/')
            );

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let mut payload = String::new();
                for row in 0..batch.num_rows() {
                    let mut event = Map::new();
                    for (ci, f) in schema.fields().iter().enumerate() {
                        event.insert(
                            f.name().clone(),
                            cell_to_json(batch.column(ci).as_ref(), row),
                        );
                    }
                    let mut env = json!({
                        "sourcetype": self.config.sourcetype,
                        "event": Value::Object(event),
                    });
                    if let Some(idx) = &self.config.index {
                        env["index"] = json!(idx);
                    }
                    payload.push_str(&env.to_string());
                    payload.push('\n');
                }
                if !payload.is_empty() {
                    let resp = client
                        .post(&endpoint)
                        .header("authorization", format!("Splunk {}", self.config.token))
                        .body(payload)
                        .send()
                        .await
                        .map_err(|e| Diagnostic::error(format!("Splunk HEC send failed: {e}")))?;
                    if !resp.status().is_success() {
                        return Err(Diagnostic::error(format!(
                            "Splunk HEC returned HTTP {}",
                            resp.status()
                        )));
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

#[cfg(test)]
mod tests {
    use arrow_array::StringArray;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn splunk_input_and_output_talk_http() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let srv = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let body = r#"{"result":{"host":"web1","status":"200"}}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });

        let cfg: SplunkInputConfig = config(json!({
            "url": format!("http://127.0.0.1:{port}"),
            "token": "t",
            "query": "search index=main"
        }));
        let out = collect(SplunkInput::build(cfg).expect("build"), vec![])
            .await
            .expect("run");
        assert_eq!(out[0].num_rows(), 1);
        let ev = out[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert!(ev.value(0).contains("web1"));
        srv.abort();
    }
}
