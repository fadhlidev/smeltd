//! Cloud data warehouse REST bulk load workflow tasks:
//! `bulk_load_into_databricks` and `google_bigquery_loader`.

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::handed_on;
use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// Validates that a required config field is non-blank.
fn require_non_blank(val: &str, field: &str) -> Result<(), Diagnostic> {
    if val.trim().is_empty() {
        return Err(Diagnostic::error(format!("`{field}` must not be blank."))
            .at_path(KeyPath::root().key(field)));
    }
    Ok(())
}

/// Builds a shared `reqwest::Client` without ambient proxy interference.
fn http_client() -> Result<reqwest::Client, Diagnostic> {
    reqwest::Client::builder()
        .no_proxy()
        .build()
        .map_err(|e| Diagnostic::error(format!("failed to create HTTP client: {e}")))
}

/// Default Databricks file format `"PARQUET"`.
fn default_parquet() -> String {
    "PARQUET".to_string()
}

/// Default BigQuery API base URL.
fn default_bq_base_url() -> String {
    "https://bigquery.googleapis.com".to_string()
}

/// Default BigQuery source format `"CSV"`.
fn default_bq_format() -> String {
    "CSV".to_string()
}

/// Default BigQuery write disposition `"WRITE_APPEND"`.
fn default_write_disposition() -> String {
    "WRITE_APPEND".to_string()
}

// =========================================================================
// 1. bulk_load_into_databricks
// =========================================================================

/// `bulk_load_into_databricks`: executes a Databricks SQL `COPY INTO` statement via the Statement Execution REST API.
pub struct BulkLoadIntoDatabricks;

/// Config of [`BulkLoadIntoDatabricks`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BulkLoadIntoDatabricksConfig {
    /// Databricks workspace base URL (e.g. `https://adb-123456.azuredatabricks.net`).
    pub host: String,
    /// Personal access token or OAuth bearer token (prefer `${secret:DATABRICKS_TOKEN}`).
    pub token: String,
    /// SQL Warehouse ID that executes the `COPY INTO` statement.
    pub warehouse_id: String,
    /// Target Unity Catalog / Hive table (e.g. `main.analytics.orders`).
    pub table: String,
    /// Cloud storage source URI (e.g. `s3://bucket/orders/` or `abfss://...`).
    pub source_uri: String,
    /// File format (`PARQUET`, `CSV`, `JSON`, `AVRO`, `ORC`; default `"PARQUET"`).
    #[serde(default = "default_parquet")]
    pub file_format: String,
    /// Optional `FORMAT_OPTIONS` key-value pairs (e.g. `header = 'true'`).
    #[serde(default)]
    pub format_options: std::collections::BTreeMap<String, String>,
}

/// Builds the Databricks SQL `COPY INTO` statement.
pub(crate) fn build_databricks_copy_sql(c: &BulkLoadIntoDatabricksConfig) -> String {
    let uri = c.source_uri.trim().replace('\'', "''");
    let fmt = c.file_format.trim().to_uppercase();
    let opts = if c.format_options.is_empty() {
        String::new()
    } else {
        let pairs: Vec<String> = c
            .format_options
            .iter()
            .map(|(k, v)| format!("'{}' = '{}'", k.replace('\'', "''"), v.replace('\'', "''")))
            .collect();
        format!(" FORMAT_OPTIONS ({})", pairs.join(", "))
    };
    format!(
        "COPY INTO {} FROM '{uri}' FILEFORMAT = {fmt}{opts}",
        c.table.trim()
    )
}

impl TaskSpec for BulkLoadIntoDatabricks {
    const TYPE: &'static str = "bulk_load_into_databricks";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "cloud-upload";
    type Config = BulkLoadIntoDatabricksConfig;
    const DESCRIPTION: &'static str = "Bulk-loads cloud storage files into a Databricks table using the SQL Statement Execution API (COPY INTO).";
    const EXAMPLE: &'static str = r#"- id: load_databricks
  type: bulk_load_into_databricks
  host: https://adb-123456.azuredatabricks.net
  token: ${secret:DATABRICKS_TOKEN}
  warehouse_id: abcdef0123456789
  table: main.analytics.orders
  source_uri: s3://my-bucket/orders/
  file_format: PARQUET
"#;

    /// Validates required Databricks fields.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        require_non_blank(&c.host, "host")?;
        require_non_blank(&c.token, "token")?;
        require_non_blank(&c.warehouse_id, "warehouse_id")?;
        require_non_blank(&c.table, "table")?;
        require_non_blank(&c.source_uri, "source_uri")?;
        Ok(Box::new(DatabricksRunner(c)))
    }
}

/// Runnable form of [`BulkLoadIntoDatabricks`].
struct DatabricksRunner(BulkLoadIntoDatabricksConfig);

impl Task for DatabricksRunner {
    /// Posts the `COPY INTO` statement to `/api/2.0/sql/statements`.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            let client = http_client()?;
            let url = format!(
                "{}/api/2.0/sql/statements",
                cfg.host.trim().trim_end_matches('/')
            );
            let statement = build_databricks_copy_sql(&cfg);
            let body = serde_json::json!({
                "warehouse_id": cfg.warehouse_id.trim(),
                "statement": statement,
                "wait_timeout": "30s",
            });
            let resp = client
                .post(&url)
                .bearer_auth(cfg.token.trim())
                .json(&body)
                .send()
                .await
                .map_err(|e| Diagnostic::error(format!("Databricks request failed: {e}")))?;
            if !resp.status().is_success() {
                let status = resp.status();
                let txt = resp.text().await.unwrap_or_default();
                return Err(Diagnostic::error(format!(
                    "Databricks COPY INTO failed ({status}): {txt}"
                )));
            }
            let payload: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
            if let Some(state) = payload.pointer("/status/state").and_then(|v| v.as_str())
                && matches!(state, "FAILED" | "CANCELED")
            {
                let msg = payload
                    .pointer("/status/error/message")
                    .and_then(|v| v.as_str())
                    .unwrap_or("statement failed");
                return Err(Diagnostic::error(format!(
                    "Databricks statement {state}: {msg}"
                )));
            }
            Ok(handed_on(&cx))
        })
    }
}

// =========================================================================
// 2. google_bigquery_loader
// =========================================================================

/// `google_bigquery_loader`: submits a Google BigQuery load job from GCS URIs via the BigQuery REST API.
pub struct GoogleBigqueryLoader;

/// Config of [`GoogleBigqueryLoader`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GoogleBigqueryLoaderConfig {
    /// Google Cloud project ID.
    pub project_id: String,
    /// Target BigQuery dataset ID.
    pub dataset_id: String,
    /// Target BigQuery table ID.
    pub table_id: String,
    /// One or more Google Cloud Storage source URIs (e.g. `gs://bucket/file*.csv`).
    pub source_uris: Vec<String>,
    /// OAuth2 Bearer access token (prefer `${secret:GCP_ACCESS_TOKEN}`).
    pub access_token: String,
    /// Source format (`CSV`, `NEWLINE_DELIMITED_JSON`, `AVRO`, `PARQUET`, `ORC`; default `"CSV"`).
    #[serde(default = "default_bq_format")]
    pub source_format: String,
    /// Write disposition (`WRITE_APPEND`, `WRITE_TRUNCATE`, `WRITE_EMPTY`; default `"WRITE_APPEND"`).
    #[serde(default = "default_write_disposition")]
    pub write_disposition: String,
    /// Auto-detect schema when loading CSV or JSON (default `true`).
    #[serde(default = "default_true")]
    pub autodetect: bool,
    /// BigQuery REST API base URL (defaults to `https://bigquery.googleapis.com`).
    #[serde(default = "default_bq_base_url")]
    pub base_url: String,
}

/// Default `true`.
fn default_true() -> bool {
    true
}

impl TaskSpec for GoogleBigqueryLoader {
    const TYPE: &'static str = "google_bigquery_loader";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "cloud-upload";
    type Config = GoogleBigqueryLoaderConfig;
    const DESCRIPTION: &'static str = "Submits a Google BigQuery load job to bulk-load Cloud Storage files into a BigQuery table.";
    const EXAMPLE: &'static str = r#"- id: load_bq
  type: google_bigquery_loader
  project_id: my-gcp-project
  dataset_id: analytics
  table_id: orders
  source_uris:
    - gs://my-bucket/orders/*.parquet
  source_format: PARQUET
  access_token: ${secret:GCP_ACCESS_TOKEN}
"#;

    /// Validates required BigQuery load job fields.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        require_non_blank(&c.project_id, "project_id")?;
        require_non_blank(&c.dataset_id, "dataset_id")?;
        require_non_blank(&c.table_id, "table_id")?;
        require_non_blank(&c.access_token, "access_token")?;
        if c.source_uris.is_empty() || c.source_uris.iter().any(|u| u.trim().is_empty()) {
            return Err(Diagnostic::error(
                "`source_uris` must contain at least one non-blank URI.",
            )
            .at_path(KeyPath::root().key("source_uris")));
        }
        Ok(Box::new(BigqueryRunner(c)))
    }
}

/// Runnable form of [`GoogleBigqueryLoader`].
struct BigqueryRunner(GoogleBigqueryLoaderConfig);

impl Task for BigqueryRunner {
    /// Posts the BigQuery load job configuration to `/bigquery/v2/projects/{project_id}/jobs`.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            let client = http_client()?;
            let url = format!(
                "{}/bigquery/v2/projects/{}/jobs",
                cfg.base_url.trim().trim_end_matches('/'),
                cfg.project_id.trim(),
            );
            let body = serde_json::json!({
                "configuration": {
                    "load": {
                        "sourceUris": cfg.source_uris,
                        "destinationTable": {
                            "projectId": cfg.project_id.trim(),
                            "datasetId": cfg.dataset_id.trim(),
                            "tableId": cfg.table_id.trim(),
                        },
                        "sourceFormat": cfg.source_format.trim().to_uppercase(),
                        "writeDisposition": cfg.write_disposition.trim().to_uppercase(),
                        "autodetect": cfg.autodetect,
                    }
                }
            });
            let resp = client
                .post(&url)
                .bearer_auth(cfg.access_token.trim())
                .json(&body)
                .send()
                .await
                .map_err(|e| Diagnostic::error(format!("BigQuery request failed: {e}")))?;
            if !resp.status().is_success() {
                let status = resp.status();
                let txt = resp.text().await.unwrap_or_default();
                return Err(Diagnostic::error(format!(
                    "BigQuery load job failed ({status}): {txt}"
                )));
            }
            let payload: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
            if let Some(err) = payload
                .pointer("/status/errorResult/message")
                .and_then(|v| v.as_str())
            {
                return Err(Diagnostic::error(format!("BigQuery job error: {err}")));
            }
            Ok(handed_on(&cx))
        })
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;
    use crate::report::RunStatus;
    use crate::tasks::testing::run;

    /// Spawns a one-shot mock HTTP server returning `response_body`.
    async fn spawn_mock_post(response_body: &'static str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 8192];
                let _ = sock.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    response_body.len(),
                    response_body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn databricks_bulk_load_posts_copy_into() {
        let host =
            spawn_mock_post(r#"{"statement_id":"stmt-1","status":{"state":"SUCCEEDED"}}"#).await;
        let dir = tempfile::tempdir().expect("tmp");
        let yaml = format!(
            "{{ id: t, type: bulk_load_into_databricks, host: \"{host}\", token: tok, warehouse_id: wh1, table: main.sales.orders, source_uri: \"s3://b/orders/\", file_format: PARQUET }}"
        );
        let report = run(dir.path(), &yaml).await;
        assert_eq!(report.status, RunStatus::Succeeded);
    }

    #[tokio::test]
    async fn bigquery_loader_submits_load_job() {
        let base_url = spawn_mock_post(r#"{"id":"proj:job-1","status":{"state":"DONE"}}"#).await;
        let dir = tempfile::tempdir().expect("tmp");
        let yaml = format!(
            "{{ id: t, type: google_bigquery_loader, project_id: my-proj, dataset_id: analytics, table_id: orders, source_uris: [\"gs://b/orders.csv\"], access_token: tok, base_url: \"{base_url}\" }}"
        );
        let report = run(dir.path(), &yaml).await;
        assert_eq!(report.status, RunStatus::Succeeded);
    }

    #[test]
    fn validation_rejects_empty_uris() {
        assert!(
            GoogleBigqueryLoader::build(GoogleBigqueryLoaderConfig {
                project_id: "p".into(),
                dataset_id: "d".into(),
                table_id: "t".into(),
                source_uris: vec![],
                access_token: "tok".into(),
                source_format: "CSV".into(),
                write_disposition: "WRITE_APPEND".into(),
                autodetect: true,
                base_url: default_bq_base_url(),
            })
            .is_err()
        );
    }
}
