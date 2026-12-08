//! Salesforce REST & Bulk API 2.0 connector nodes:
//! `salesforce_input`, `salesforce_insert`, `salesforce_update`,
//! `salesforce_upsert`, `salesforce_delete`, and `salesforce_bulk_operation`.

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

/// Default Salesforce REST API version (`v60.0`).
fn default_api_version() -> String {
    "v60.0".to_string()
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

/// Builds a no-proxy HTTP client for Salesforce REST calls.
fn http_client() -> Result<reqwest::Client, Diagnostic> {
    reqwest::Client::builder()
        .no_proxy()
        .build()
        .map_err(|e| Diagnostic::error(format!("HTTP client error: {e}")))
}

/// `salesforce_input`: executes a SOQL query against Salesforce REST API.
pub struct SalesforceInput;

/// Config of [`SalesforceInput`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SalesforceInputConfig {
    /// Salesforce instance base URL (e.g. `https://myorg.my.salesforce.com`).
    pub instance_url: String,
    /// OAuth 2.0 Bearer access token (`${secret:SF_TOKEN}`).
    pub access_token: String,
    /// SOQL query string (e.g. `SELECT Id, Name FROM Account`).
    pub query: String,
    /// Salesforce REST API version (default `"v60.0"`).
    #[serde(default = "default_api_version")]
    pub api_version: String,
    /// Optional explicit output column names (defaults to keys of the first returned record).
    #[serde(default)]
    pub fields: Vec<String>,
}

impl NodeSpec for SalesforceInput {
    const TYPE: &'static str = "salesforce_input";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "cloud-download";
    type Config = SalesforceInputConfig;
    const DESCRIPTION: &'static str = "Executes a SOQL query against the Salesforce REST API (handling pagination) and emits matching SObject records.";
    const EXAMPLE: &'static str = r#"- id: sf_read
  type: salesforce_input
  instance_url: https://myorg.my.salesforce.com
  access_token: ${secret:SF_TOKEN}
  query: "SELECT Id, Name FROM Account LIMIT 100"
"#;

    /// Validates non-blank `instance_url`, `access_token`, and `query`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        for (k, v) in [
            ("instance_url", &config.instance_url),
            ("access_token", &config.access_token),
            ("query", &config.query),
        ] {
            if v.trim().is_empty() {
                return Err(Diagnostic::error(format!("`{k}` must not be blank."))
                    .at_path(KeyPath::root().key(k)));
            }
        }
        Ok(Box::new(SalesforceInputRunner { config }))
    }
}

/// Runnable `salesforce_input` node.
struct SalesforceInputRunner {
    /// Validated config.
    config: SalesforceInputConfig,
}

impl Node for SalesforceInputRunner {
    /// Pages through Salesforce SOQL query results and emits a single Arrow batch.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let client = http_client()?;
            let base = self.config.instance_url.trim_end_matches('/');
            let mut next_url = Some(format!(
                "{base}/services/data/{}/query",
                self.config.api_version
            ));
            let mut first_page = true;
            let mut records: Vec<Map<String, Value>> = Vec::new();

            while let Some(url) = next_url.take() {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                let mut req = client.get(&url).bearer_auth(&self.config.access_token);
                if first_page {
                    req = req.query(&[("q", &self.config.query)]);
                    first_page = false;
                }
                let resp = req
                    .send()
                    .await
                    .map_err(|e| Diagnostic::error(format!("Salesforce query failed: {e}")))?;
                if !resp.status().is_success() {
                    return Err(Diagnostic::error(format!(
                        "Salesforce query returned HTTP {}",
                        resp.status()
                    )));
                }
                let body: Value = resp
                    .json()
                    .await
                    .map_err(|e| Diagnostic::error(format!("Invalid Salesforce JSON: {e}")))?;
                if let Some(arr) = body["records"].as_array() {
                    for rec in arr {
                        if let Some(obj) = rec.as_object() {
                            records.push(obj.clone());
                        }
                    }
                }
                if let Some(next_path) = body["nextRecordsUrl"].as_str() {
                    next_url = Some(format!("{base}{next_path}"));
                }
            }

            if records.is_empty() {
                return Ok(());
            }

            let col_names: Vec<String> = if self.config.fields.is_empty() {
                records[0]
                    .keys()
                    .filter(|k| k.as_str() != "attributes")
                    .cloned()
                    .collect()
            } else {
                self.config.fields.clone()
            };

            let mut fields = Vec::with_capacity(col_names.len());
            let mut cols: Vec<ArrayRef> = Vec::with_capacity(col_names.len());
            for name in &col_names {
                fields.push(Field::new(name, DataType::Utf8, true));
                let mut b = StringBuilder::new();
                for rec in &records {
                    match rec.get(name) {
                        None | Some(Value::Null) => b.append_null(),
                        Some(Value::String(s)) => b.append_value(s),
                        Some(other) => b.append_value(other.to_string()),
                    }
                }
                cols.push(Arc::new(b.finish()));
            }
            let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                Diagnostic::error("Failed building Salesforce batch.").with_detail(e.to_string())
            })?;
            let _ = io.output.send(batch).await;
            Ok(())
        })
    }
}

/// Shared config for Salesforce SObject write nodes (`insert`, `update`, `upsert`, `delete`).
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SalesforceWriteConfig {
    /// Salesforce instance base URL.
    pub instance_url: String,
    /// OAuth 2.0 Bearer access token (`${secret:SF_TOKEN}`).
    pub access_token: String,
    /// Target SObject module name (e.g. `Account`, `Contact`).
    pub module: String,
    /// Salesforce REST API version (default `"v60.0"`).
    #[serde(default = "default_api_version")]
    pub api_version: String,
    /// Input column holding the Salesforce record `Id` (required for `update`/`delete`).
    #[serde(default)]
    pub id_field: Option<String>,
    /// External ID field name on the SObject (required for `upsert`).
    #[serde(default)]
    pub external_id_field: Option<String>,
}

/// Kind of Salesforce REST mutation.
#[derive(Clone, Copy)]
enum SfWriteOp {
    /// `POST /sobjects/{module}`.
    Insert,
    /// `PATCH /sobjects/{module}/{id}`.
    Update,
    /// `PATCH /sobjects/{module}/{ext_field}/{ext_val}`.
    Upsert,
    /// `DELETE /sobjects/{module}/{id}`.
    Delete,
}

/// Validates [`SalesforceWriteConfig`] for `op`.
fn validate_sf_write(c: &SalesforceWriteConfig, op: SfWriteOp) -> Result<(), Diagnostic> {
    for (k, v) in [
        ("instance_url", &c.instance_url),
        ("access_token", &c.access_token),
        ("module", &c.module),
    ] {
        if v.trim().is_empty() {
            return Err(Diagnostic::error(format!("`{k}` must not be blank."))
                .at_path(KeyPath::root().key(k)));
        }
    }
    match op {
        SfWriteOp::Update | SfWriteOp::Delete => {
            if c.id_field.as_deref().is_none_or(|s| s.trim().is_empty()) {
                return Err(Diagnostic::error("`id_field` is required.")
                    .at_path(KeyPath::root().key("id_field")));
            }
        }
        SfWriteOp::Upsert => {
            if c.external_id_field
                .as_deref()
                .is_none_or(|s| s.trim().is_empty())
            {
                return Err(Diagnostic::error("`external_id_field` is required.")
                    .at_path(KeyPath::root().key("external_id_field")));
            }
        }
        SfWriteOp::Insert => {}
    }
    Ok(())
}

/// Runnable Salesforce SObject writer for `insert`, `update`, `upsert`, and `delete`.
struct SfWriteRunner {
    /// Validated config.
    config: SalesforceWriteConfig,
    /// Mutation operation.
    op: SfWriteOp,
}

impl Node for SfWriteRunner {
    /// Sends one REST mutation per incoming record and forwards batches downstream.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let client = http_client()?;
            let base = self.config.instance_url.trim_end_matches('/');

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                for row in 0..batch.num_rows() {
                    let mut body = Map::new();
                    for (ci, f) in schema.fields().iter().enumerate() {
                        body.insert(
                            f.name().clone(),
                            cell_to_json(batch.column(ci).as_ref(), row),
                        );
                    }

                    let resp = match self.op {
                        SfWriteOp::Insert => {
                            let url = format!(
                                "{base}/services/data/{}/sobjects/{}",
                                self.config.api_version, self.config.module
                            );
                            client
                                .post(&url)
                                .bearer_auth(&self.config.access_token)
                                .json(&Value::Object(body))
                                .send()
                                .await
                        }
                        SfWriteOp::Update => {
                            let id_col = self.config.id_field.as_deref().unwrap_or("Id");
                            let idx = schema.index_of(id_col).map_err(|_| {
                                Diagnostic::error(format!("ID column \"{id_col}\" not found."))
                            })?;
                            let id =
                                array_value_to_string(batch.column(idx), row).unwrap_or_default();
                            body.remove(id_col);
                            let url = format!(
                                "{base}/services/data/{}/sobjects/{}/{id}",
                                self.config.api_version, self.config.module
                            );
                            client
                                .patch(&url)
                                .bearer_auth(&self.config.access_token)
                                .json(&Value::Object(body))
                                .send()
                                .await
                        }
                        SfWriteOp::Upsert => {
                            let ext_col = self
                                .config
                                .external_id_field
                                .as_deref()
                                .unwrap_or("ExternalId__c");
                            let idx = schema.index_of(ext_col).map_err(|_| {
                                Diagnostic::error(format!(
                                    "External ID column \"{ext_col}\" not found."
                                ))
                            })?;
                            let val =
                                array_value_to_string(batch.column(idx), row).unwrap_or_default();
                            body.remove(ext_col);
                            let url = format!(
                                "{base}/services/data/{}/sobjects/{}/{ext_col}/{val}",
                                self.config.api_version, self.config.module
                            );
                            client
                                .patch(&url)
                                .bearer_auth(&self.config.access_token)
                                .json(&Value::Object(body))
                                .send()
                                .await
                        }
                        SfWriteOp::Delete => {
                            let id_col = self.config.id_field.as_deref().unwrap_or("Id");
                            let idx = schema.index_of(id_col).map_err(|_| {
                                Diagnostic::error(format!("ID column \"{id_col}\" not found."))
                            })?;
                            let id =
                                array_value_to_string(batch.column(idx), row).unwrap_or_default();
                            let url = format!(
                                "{base}/services/data/{}/sobjects/{}/{id}",
                                self.config.api_version, self.config.module
                            );
                            client
                                .delete(&url)
                                .bearer_auth(&self.config.access_token)
                                .send()
                                .await
                        }
                    }
                    .map_err(|e| Diagnostic::error(format!("Salesforce write failed: {e}")))?;

                    if !resp.status().is_success() {
                        return Err(Diagnostic::error(format!(
                            "Salesforce write returned HTTP {}",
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

/// `salesforce_insert` node type marker.
pub struct SalesforceInsert;

impl NodeSpec for SalesforceInsert {
    const TYPE: &'static str = "salesforce_insert";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "cloud-upload";
    type Config = SalesforceWriteConfig;
    const DESCRIPTION: &'static str =
        "Inserts incoming records into a Salesforce SObject module via the REST API.";
    const EXAMPLE: &'static str = r#"- id: sf_ins
  type: salesforce_insert
  instance_url: https://myorg.my.salesforce.com
  access_token: ${secret:SF_TOKEN}
  module: Account
"#;

    /// Validates config and builds the insert runner.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        validate_sf_write(&config, SfWriteOp::Insert)?;
        Ok(Box::new(SfWriteRunner {
            config,
            op: SfWriteOp::Insert,
        }))
    }
}

/// `salesforce_update` node type marker.
pub struct SalesforceUpdate;

impl NodeSpec for SalesforceUpdate {
    const TYPE: &'static str = "salesforce_update";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "cloud-upload";
    type Config = SalesforceWriteConfig;
    const DESCRIPTION: &'static str =
        "Updates Salesforce SObject records keyed by `id_field` via the REST API.";
    const EXAMPLE: &'static str = r#"- id: sf_upd
  type: salesforce_update
  instance_url: https://myorg.my.salesforce.com
  access_token: ${secret:SF_TOKEN}
  module: Account
  id_field: Id
"#;

    /// Validates config and builds the update runner.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        validate_sf_write(&config, SfWriteOp::Update)?;
        Ok(Box::new(SfWriteRunner {
            config,
            op: SfWriteOp::Update,
        }))
    }
}

/// `salesforce_upsert` node type marker.
pub struct SalesforceUpsert;

impl NodeSpec for SalesforceUpsert {
    const TYPE: &'static str = "salesforce_upsert";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "cloud-upload";
    type Config = SalesforceWriteConfig;
    const DESCRIPTION: &'static str =
        "Upserts Salesforce SObject records by `external_id_field` via the REST API.";
    const EXAMPLE: &'static str = r#"- id: sf_ups
  type: salesforce_upsert
  instance_url: https://myorg.my.salesforce.com
  access_token: ${secret:SF_TOKEN}
  module: Account
  external_id_field: External_Id__c
"#;

    /// Validates config and builds the upsert runner.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        validate_sf_write(&config, SfWriteOp::Upsert)?;
        Ok(Box::new(SfWriteRunner {
            config,
            op: SfWriteOp::Upsert,
        }))
    }
}

/// `salesforce_delete` node type marker.
pub struct SalesforceDelete;

impl NodeSpec for SalesforceDelete {
    const TYPE: &'static str = "salesforce_delete";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "trash-2";
    type Config = SalesforceWriteConfig;
    const DESCRIPTION: &'static str =
        "Deletes Salesforce SObject records keyed by `id_field` via the REST API.";
    const EXAMPLE: &'static str = r#"- id: sf_del
  type: salesforce_delete
  instance_url: https://myorg.my.salesforce.com
  access_token: ${secret:SF_TOKEN}
  module: Account
  id_field: Id
"#;

    /// Validates config and builds the delete runner.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        validate_sf_write(&config, SfWriteOp::Delete)?;
        Ok(Box::new(SfWriteRunner {
            config,
            op: SfWriteOp::Delete,
        }))
    }
}

/// `salesforce_bulk_operation`: Salesforce Bulk API 2.0 ingest job node.
pub struct SalesforceBulkOperation;

/// Config of [`SalesforceBulkOperation`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SalesforceBulkOperationConfig {
    /// Salesforce instance base URL.
    pub instance_url: String,
    /// OAuth 2.0 Bearer access token (`${secret:SF_TOKEN}`).
    pub access_token: String,
    /// Target SObject name (e.g. `Account`).
    pub object: String,
    /// Bulk API 2.0 operation (`insert`, `update`, `upsert`, or `delete`; default `"insert"`).
    #[serde(default = "default_bulk_op")]
    pub operation: String,
    /// External ID field name (required when `operation` is `"upsert"`).
    #[serde(default)]
    pub external_id_field_name: Option<String>,
    /// Salesforce REST API version (default `"v60.0"`).
    #[serde(default = "default_api_version")]
    pub api_version: String,
}

/// Default Bulk API operation `"insert"`.
fn default_bulk_op() -> String {
    "insert".to_string()
}

impl NodeSpec for SalesforceBulkOperation {
    const TYPE: &'static str = "salesforce_bulk_operation";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "layers";
    type Config = SalesforceBulkOperationConfig;
    const DESCRIPTION: &'static str =
        "Performs high-volume insert, update, upsert, or delete jobs via Salesforce Bulk API 2.0.";
    const EXAMPLE: &'static str = r#"- id: sf_bulk
  type: salesforce_bulk_operation
  instance_url: https://myorg.my.salesforce.com
  access_token: ${secret:SF_TOKEN}
  object: Account
  operation: insert
"#;

    /// Validates non-blank `instance_url`, `access_token`, and `object`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        for (k, v) in [
            ("instance_url", &config.instance_url),
            ("access_token", &config.access_token),
            ("object", &config.object),
        ] {
            if v.trim().is_empty() {
                return Err(Diagnostic::error(format!("`{k}` must not be blank."))
                    .at_path(KeyPath::root().key(k)));
            }
        }
        Ok(Box::new(SfBulkRunner { config }))
    }
}

/// Runnable `salesforce_bulk_operation` node.
struct SfBulkRunner {
    /// Validated config.
    config: SalesforceBulkOperationConfig,
}

impl Node for SfBulkRunner {
    /// Creates a Bulk API 2.0 ingest job, uploads CSV payload, and marks it `UploadComplete`.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut csv_buf = String::new();
            let mut header_written = false;
            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                if !header_written {
                    let schema = batch.schema();
                    let hdr: Vec<&str> =
                        schema.fields().iter().map(|f| f.name().as_str()).collect();
                    csv_buf.push_str(&hdr.join(","));
                    csv_buf.push('\n');
                    header_written = true;
                }
                for row in 0..batch.num_rows() {
                    let vals: Vec<String> = batch
                        .columns()
                        .iter()
                        .map(|c| {
                            if c.is_null(row) {
                                String::new()
                            } else {
                                let s = array_value_to_string(c, row).unwrap_or_default();
                                if s.contains(',') || s.contains('"') || s.contains('\n') {
                                    format!("\"{}\"", s.replace('"', "\"\""))
                                } else {
                                    s
                                }
                            }
                        })
                        .collect();
                    csv_buf.push_str(&vals.join(","));
                    csv_buf.push('\n');
                }
                let _ = io.output.send(batch).await;
            }
            if csv_buf.is_empty() {
                return Ok(());
            }

            let client = http_client()?;
            let base = self.config.instance_url.trim_end_matches('/');
            let jobs_url = format!(
                "{base}/services/data/{}/jobs/ingest",
                self.config.api_version
            );
            let mut job_req = json!({
                "object": self.config.object,
                "operation": self.config.operation,
                "contentType": "CSV",
                "lineEnding": "LF"
            });
            if let Some(ext) = &self.config.external_id_field_name {
                job_req["externalIdFieldName"] = json!(ext);
            }

            let create_resp = client
                .post(&jobs_url)
                .bearer_auth(&self.config.access_token)
                .json(&job_req)
                .send()
                .await
                .map_err(|e| {
                    Diagnostic::error(format!("Salesforce Bulk create job failed: {e}"))
                })?;
            if !create_resp.status().is_success() {
                return Err(Diagnostic::error(format!(
                    "Salesforce Bulk create job returned HTTP {}",
                    create_resp.status()
                )));
            }
            let created: Value = create_resp
                .json()
                .await
                .map_err(|e| Diagnostic::error(format!("Invalid Bulk job JSON: {e}")))?;
            let job_id = created["id"]
                .as_str()
                .ok_or_else(|| Diagnostic::error("Salesforce Bulk response missing job `id`."))?;

            let put_resp = client
                .put(format!("{jobs_url}/{job_id}/batches"))
                .bearer_auth(&self.config.access_token)
                .header("content-type", "text/csv")
                .body(csv_buf)
                .send()
                .await
                .map_err(|e| Diagnostic::error(format!("Salesforce Bulk upload failed: {e}")))?;
            if !put_resp.status().is_success() {
                return Err(Diagnostic::error(format!(
                    "Salesforce Bulk upload returned HTTP {}",
                    put_resp.status()
                )));
            }

            let close_resp = client
                .patch(format!("{jobs_url}/{job_id}"))
                .bearer_auth(&self.config.access_token)
                .json(&json!({ "state": "UploadComplete" }))
                .send()
                .await
                .map_err(|e| Diagnostic::error(format!("Salesforce Bulk close failed: {e}")))?;
            if !close_resp.status().is_success() {
                return Err(Diagnostic::error(format!(
                    "Salesforce Bulk close returned HTTP {}",
                    close_resp.status()
                )));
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
    async fn salesforce_input_queries_rest_api() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let body = json!({
            "done": true,
            "records": [{ "attributes": { "type": "Account" }, "Id": "001A", "Name": "Acme" }]
        })
        .to_string();
        let body_c = body.clone();
        let srv = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body_c.len(),
                    body_c
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });

        let cfg: SalesforceInputConfig = config(json!({
            "instance_url": format!("http://127.0.0.1:{port}"),
            "access_token": "tok",
            "query": "SELECT Id, Name FROM Account",
            "fields": ["Id", "Name"]
        }));
        let out = collect(SalesforceInput::build(cfg).expect("build"), vec![])
            .await
            .expect("run");
        assert_eq!(out[0].num_rows(), 1);
        let names = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert_eq!(names.value(0), "Acme");
        srv.abort();
    }
}
