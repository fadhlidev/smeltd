//! `google_analytics_v4`: fetches dimension/metric reports from the Google
//! Analytics 4 Data API (`properties/{property_id}:runReport`).
//!
//! ```yaml
//! - id: ga4_traffic
//!   type: google_analytics_v4
//!   property_id: "123456789"
//!   access_token: ${secret:GA4_TOKEN}
//!   start_date: 7daysAgo
//!   end_date: today
//!   dimensions: [country]
//!   metrics: [activeUsers]
//! ```

use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Default GA4 Data API base URL.
fn default_base_url() -> String {
    "https://analyticsdata.googleapis.com".to_string()
}

/// Node type marker.
pub struct GoogleAnalyticsV4;

/// Config of [`GoogleAnalyticsV4`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GoogleAnalyticsV4Config {
    /// GA4 numeric property ID.
    pub property_id: String,
    /// OAuth 2.0 Bearer access token (`${secret:GA4_TOKEN}`).
    pub access_token: String,
    /// Report start date (`YYYY-MM-DD`, `"today"`, `"yesterday"`, or `"7daysAgo"`).
    pub start_date: String,
    /// Report end date (`YYYY-MM-DD` or `"today"`).
    pub end_date: String,
    /// Dimension names (e.g. `["country", "date"]`).
    #[serde(default)]
    pub dimensions: Vec<String>,
    /// Metric names (e.g. `["activeUsers", "sessions"]`).
    pub metrics: Vec<String>,
    /// Optional base URL override (defaults to `https://analyticsdata.googleapis.com`).
    #[serde(default = "default_base_url")]
    pub base_url: String,
    /// Optional row limit.
    #[serde(default)]
    pub limit: Option<u64>,
}

impl NodeSpec for GoogleAnalyticsV4 {
    const TYPE: &'static str = "google_analytics_v4";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "bar-chart-2";
    type Config = GoogleAnalyticsV4Config;
    const DESCRIPTION: &'static str =
        "Fetches dimension and metric reports from the Google Analytics 4 Data API (`runReport`).";
    const EXAMPLE: &'static str = r#"- id: ga4_traffic
  type: google_analytics_v4
  property_id: "123456789"
  access_token: ${secret:GA4_TOKEN}
  start_date: 7daysAgo
  end_date: today
  dimensions: [country]
  metrics: [activeUsers]
"#;

    /// Validates required property ID, token, dates, and non-empty metrics.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        for (k, v) in [
            ("property_id", &config.property_id),
            ("access_token", &config.access_token),
            ("start_date", &config.start_date),
            ("end_date", &config.end_date),
        ] {
            if v.trim().is_empty() {
                return Err(Diagnostic::error(format!("`{k}` must not be blank."))
                    .at_path(KeyPath::root().key(k)));
            }
        }
        if config.metrics.is_empty() {
            return Err(
                Diagnostic::error("`metrics` must contain at least one GA4 metric.")
                    .at_path(KeyPath::root().key("metrics")),
            );
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `google_analytics_v4` node.
struct Runner {
    /// Validated config.
    config: GoogleAnalyticsV4Config,
}

impl Node for Runner {
    /// Posts a `runReport` request to GA4 Data API and emits one record per report row.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let client = reqwest::Client::builder()
                .no_proxy()
                .build()
                .map_err(|e| Diagnostic::error(format!("HTTP client error: {e}")))?;
            let url = format!(
                "{}/v1beta/properties/{}:runReport",
                self.config.base_url.trim_end_matches('/'),
                self.config.property_id.trim()
            );

            let dims: Vec<Value> = self
                .config
                .dimensions
                .iter()
                .map(|d| json!({ "name": d }))
                .collect();
            let mets: Vec<Value> = self
                .config
                .metrics
                .iter()
                .map(|m| json!({ "name": m }))
                .collect();
            let mut body = json!({
                "dateRanges": [{ "startDate": self.config.start_date, "endDate": self.config.end_date }],
                "dimensions": dims,
                "metrics": mets,
            });
            if let Some(lim) = self.config.limit {
                body["limit"] = json!(lim.to_string());
            }

            let resp = client
                .post(&url)
                .bearer_auth(&self.config.access_token)
                .json(&body)
                .send()
                .await
                .map_err(|e| Diagnostic::error(format!("GA4 runReport failed: {e}")))?;
            if !resp.status().is_success() {
                return Err(Diagnostic::error(format!(
                    "GA4 runReport returned HTTP {}",
                    resp.status()
                )));
            }
            let data: Value = resp
                .json()
                .await
                .map_err(|e| Diagnostic::error(format!("Invalid GA4 JSON: {e}")))?;
            let rows = data["rows"].as_array().cloned().unwrap_or_default();
            if rows.is_empty() {
                return Ok(());
            }

            let mut fields = Vec::new();
            let mut cols: Vec<ArrayRef> = Vec::new();
            for (di, name) in self.config.dimensions.iter().enumerate() {
                fields.push(Field::new(name, DataType::Utf8, true));
                let mut b = StringBuilder::new();
                for r in &rows {
                    b.append_option(r["dimensionValues"][di]["value"].as_str());
                }
                cols.push(Arc::new(b.finish()));
            }
            for (mi, name) in self.config.metrics.iter().enumerate() {
                fields.push(Field::new(name, DataType::Utf8, true));
                let mut b = StringBuilder::new();
                for r in &rows {
                    b.append_option(r["metricValues"][mi]["value"].as_str());
                }
                cols.push(Arc::new(b.finish()));
            }

            let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                Diagnostic::error("Failed building GA4 batch.").with_detail(e.to_string())
            })?;
            let _ = io.output.send(batch).await;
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
    async fn fetches_ga4_report_rows() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let body = json!({
            "rows": [{
                "dimensionValues": [{ "value": "ID" }],
                "metricValues": [{ "value": "420" }]
            }]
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

        let cfg: GoogleAnalyticsV4Config = config(json!({
            "property_id": "123",
            "access_token": "tok",
            "start_date": "7daysAgo",
            "end_date": "today",
            "dimensions": ["country"],
            "metrics": ["activeUsers"],
            "base_url": format!("http://127.0.0.1:{port}")
        }));
        let out = collect(GoogleAnalyticsV4::build(cfg).expect("build"), vec![])
            .await
            .expect("run");
        assert_eq!(out[0].num_rows(), 1);
        let country = out[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        let users = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert_eq!(country.value(0), "ID");
        assert_eq!(users.value(0), "420");
        srv.abort();
    }
}
