//! `check_if_webservice_is_available`: probes HTTP(S) URLs from an input
//! column and appends a boolean column indicating whether the endpoint responded
//! with a 2xx or 3xx status.
//!
//! ```yaml
//! - id: ping_api
//!   type: check_if_webservice_is_available
//!   url_field: endpoint
//!   result_field: available
//! ```

use std::sync::Arc;
use std::time::Duration;

use arrow_array::builder::BooleanBuilder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct CheckIfWebserviceIsAvailable;

/// Config of [`CheckIfWebserviceIsAvailable`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CheckIfWebserviceIsAvailableConfig {
    /// Input column containing HTTP(S) URLs to probe.
    pub url_field: String,
    /// Output boolean column name (default `"available"`).
    #[serde(default = "default_result_field")]
    pub result_field: String,
    /// Per-request timeout in milliseconds (default `5000`).
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
}

/// Default `result_field`.
fn default_result_field() -> String {
    "available".to_string()
}

/// Default `timeout_ms: 5000`.
fn default_timeout_ms() -> u64 {
    5000
}

impl NodeSpec for CheckIfWebserviceIsAvailable {
    const TYPE: &'static str = "check_if_webservice_is_available";
    const CATEGORY: Category = Category::Lookup;
    const ICON: &'static str = "globe";
    type Config = CheckIfWebserviceIsAvailableConfig;
    const DESCRIPTION: &'static str = "Probes each record's HTTP(S) URL and appends a boolean column indicating whether the service is reachable (2xx/3xx).";
    const EXAMPLE: &'static str = r#"- id: ping_api
  type: check_if_webservice_is_available
  url_field: endpoint
  result_field: available
"#;

    /// Validates non-blank `url_field` and `result_field`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.url_field.trim().is_empty() {
            return Err(Diagnostic::error("`url_field` must not be blank.")
                .at_path(KeyPath::root().key("url_field")));
        }
        if config.result_field.trim().is_empty() {
            return Err(Diagnostic::error("`result_field` must not be blank.")
                .at_path(KeyPath::root().key("result_field")));
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `check_if_webservice_is_available` node.
struct Runner {
    /// Validated config.
    config: CheckIfWebserviceIsAvailableConfig,
}

impl Node for Runner {
    /// Sends a lightweight HTTP GET/HEAD probe for each row's URL.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let client = reqwest::Client::builder()
                .timeout(Duration::from_millis(self.config.timeout_ms.max(100)))
                .no_proxy()
                .build()
                .map_err(|e| Diagnostic::error(format!("Failed building HTTP client: {e}")))?;

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let idx = schema.index_of(&self.config.url_field).map_err(|_| {
                    Diagnostic::error(format!(
                        "Column \"{}\" not found in input.",
                        self.config.url_field
                    ))
                })?;
                let col = batch.column(idx);
                let mut avail_b = BooleanBuilder::with_capacity(batch.num_rows());

                for row in 0..batch.num_rows() {
                    if io.env.cancel.is_cancelled() {
                        return Ok(());
                    }
                    if col.is_null(row) {
                        avail_b.append_value(false);
                        continue;
                    }
                    let url = array_value_to_string(col, row).unwrap_or_default();
                    let ok = match client.get(url.trim()).send().await {
                        Ok(resp) => resp.status().is_success() || resp.status().is_redirection(),
                        Err(_) => false,
                    };
                    avail_b.append_value(ok);
                }

                let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
                fields.push(Arc::new(Field::new(
                    &self.config.result_field,
                    DataType::Boolean,
                    false,
                )));
                let mut cols = batch.columns().to_vec();
                cols.push(Arc::new(avail_b.finish()) as ArrayRef);
                let out =
                    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                        Diagnostic::error("Failed to append webservice availability column.")
                            .with_detail(e.to_string())
                    })?;
                if !io.output.send(out).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{BooleanArray, StringArray};
    use serde_json::json;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn detects_live_and_unreachable_endpoints() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let srv = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut req_buf = [0u8; 512];
                let _ = sock.read(&mut req_buf).await;
                let _ = sock
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK",
                    )
                    .await;
                let _ = sock.shutdown().await;
            }
        });

        let schema = Arc::new(Schema::new(vec![Field::new("url", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![
                format!("http://127.0.0.1:{port}/health"),
                "http://127.0.0.1:1/unreachable".to_string(),
            ]))],
        )
        .expect("batch");

        let cfg: CheckIfWebserviceIsAvailableConfig = config(json!({
            "url_field": "url",
            "result_field": "ok",
            "timeout_ms": 1000
        }));
        let out = collect(
            CheckIfWebserviceIsAvailable::build(cfg).expect("build"),
            vec![batch],
        )
        .await
        .expect("run");
        let ok = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("bool");
        assert!(ok.value(0));
        assert!(!ok.value(1));
        srv.abort();
    }
}
