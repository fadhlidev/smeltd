//! `couchdb_input`: reads documents from a CouchDB view
//! (`/{database}/_design/{design_doc}/_view/{view}`) or `/_all_docs` over HTTP.
//!
//! ```yaml
//! - id: read_couch
//!   type: couchdb_input
//!   url: http://localhost:5984
//!   database: orders
//!   design_doc: reports
//!   view: by_date
//! ```

use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct CouchdbInput;

/// Config of [`CouchdbInput`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CouchdbInputConfig {
    /// Base CouchDB server URL (e.g. `http://localhost:5984`).
    pub url: String,
    /// CouchDB database name.
    pub database: String,
    /// Optional design document name (omit to query `_all_docs`).
    #[serde(default)]
    pub design_doc: Option<String>,
    /// Optional view name inside `design_doc`.
    #[serde(default)]
    pub view: Option<String>,
    /// Optional HTTP Basic Auth username.
    #[serde(default)]
    pub user: Option<String>,
    /// Optional HTTP Basic Auth password (`${secret:NAME}`).
    #[serde(default)]
    pub password: Option<String>,
    /// Include full document bodies (`include_docs=true`, default `true`).
    #[serde(default = "default_true")]
    pub include_docs: bool,
    /// Optional maximum number of rows to fetch.
    #[serde(default)]
    pub limit: Option<usize>,
}

/// Default `true`.
fn default_true() -> bool {
    true
}

impl NodeSpec for CouchdbInput {
    const TYPE: &'static str = "couchdb_input";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "database";
    type Config = CouchdbInputConfig;
    const DESCRIPTION: &'static str = "Reads documents from a CouchDB view or `_all_docs` over HTTP and emits `(id, key, value, doc)` JSON columns.";
    const EXAMPLE: &'static str = r#"- id: read_couch
  type: couchdb_input
  url: http://localhost:5984
  database: orders
  design_doc: reports
  view: by_date
"#;

    /// Validates non-blank `url` and `database`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.url.trim().is_empty() {
            return Err(
                Diagnostic::error("`url` must not be blank.").at_path(KeyPath::root().key("url"))
            );
        }
        if config.database.trim().is_empty() {
            return Err(Diagnostic::error("`database` must not be blank.")
                .at_path(KeyPath::root().key("database")));
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `couchdb_input` node.
struct Runner {
    /// Validated config.
    config: CouchdbInputConfig,
}

impl Node for Runner {
    /// Queries the CouchDB HTTP endpoint and emits one row per returned document.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let base = self.config.url.trim_end_matches('/');
            let mut endpoint = match (&self.config.design_doc, &self.config.view) {
                (Some(dd), Some(v)) if !dd.trim().is_empty() && !v.trim().is_empty() => {
                    format!("{base}/{}/_design/{dd}/_view/{v}", self.config.database)
                }
                _ => format!("{base}/{}/_all_docs", self.config.database),
            };
            let mut sep = '?';
            if self.config.include_docs {
                endpoint.push_str(&format!("{sep}include_docs=true"));
                sep = '&';
            }
            if let Some(lim) = self.config.limit {
                endpoint.push_str(&format!("{sep}limit={lim}"));
            }

            let client = reqwest::Client::builder()
                .no_proxy()
                .build()
                .map_err(|e| Diagnostic::error(format!("HTTP client error: {e}")))?;
            let mut req = client.get(&endpoint);
            if let Some(u) = &self.config.user {
                req = req.basic_auth(u, self.config.password.as_deref());
            }

            let resp = req
                .send()
                .await
                .map_err(|e| Diagnostic::error(format!("CouchDB request failed: {e}")))?;
            if !resp.status().is_success() {
                return Err(Diagnostic::error(format!(
                    "CouchDB returned HTTP {}",
                    resp.status()
                )));
            }
            let body: Value = resp
                .json()
                .await
                .map_err(|e| Diagnostic::error(format!("Invalid CouchDB JSON response: {e}")))?;
            let rows = body["rows"].as_array().cloned().unwrap_or_default();
            if rows.is_empty() {
                return Ok(());
            }

            let mut id_b = StringBuilder::new();
            let mut key_b = StringBuilder::new();
            let mut val_b = StringBuilder::new();
            let mut doc_b = StringBuilder::new();

            for r in &rows {
                id_b.append_option(r["id"].as_str());
                key_b.append_option(if r["key"].is_null() {
                    None
                } else {
                    Some(r["key"].to_string())
                });
                val_b.append_option(if r["value"].is_null() {
                    None
                } else {
                    Some(r["value"].to_string())
                });
                doc_b.append_option(if r["doc"].is_null() {
                    None
                } else {
                    Some(r["doc"].to_string())
                });
            }

            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Utf8, true),
                Field::new("key", DataType::Utf8, true),
                Field::new("value", DataType::Utf8, true),
                Field::new("doc", DataType::Utf8, true),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(id_b.finish()) as ArrayRef,
                    Arc::new(key_b.finish()) as ArrayRef,
                    Arc::new(val_b.finish()) as ArrayRef,
                    Arc::new(doc_b.finish()) as ArrayRef,
                ],
            )
            .map_err(|e| {
                Diagnostic::error("Failed building CouchDB batch.").with_detail(e.to_string())
            })?;
            let _ = io.output.send(batch).await;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::StringArray;
    use serde_json::json;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn fetches_view_rows_over_http() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let body = json!({
            "rows": [
                { "id": "doc1", "key": "2026-01", "value": 10, "doc": { "_id": "doc1", "total": 10 } }
            ]
        })
        .to_string();
        let body_clone = body.clone();
        let srv = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut req_buf = [0u8; 512];
                let _ = sock.read(&mut req_buf).await;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body_clone.len(),
                    body_clone
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });

        let cfg: CouchdbInputConfig = config(json!({
            "url": format!("http://127.0.0.1:{port}"),
            "database": "orders",
            "design_doc": "reports",
            "view": "by_date"
        }));
        let out = collect(CouchdbInput::build(cfg).expect("build"), vec![])
            .await
            .expect("run");
        assert_eq!(out[0].num_rows(), 1);
        let ids = out[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert_eq!(ids.value(0), "doc1");
        srv.abort();
    }
}
