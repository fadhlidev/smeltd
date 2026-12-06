//! OpenTelemetry OTLP/HTTP JSON exporter for run traces (root run span +
//! child node/task spans) and run/step metrics.
//!
//! Configured via standard OpenTelemetry environment variables:
//! - `OTEL_EXPORTER_OTLP_ENDPOINT` (or `SMELTD_OTLP_ENDPOINT`): base collector URL
//!   (e.g. `http://127.0.0.1:4318`); disabled when unset.
//! - `OTEL_SERVICE_NAME`: service name resource attribute (default `"smeltd"`).
//! - `OTEL_EXPORTER_OTLP_HEADERS`: optional comma-separated `key=value` headers
//!   (e.g. `Authorization=Bearer ...`).

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use chrono::DateTime;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};

use crate::runs::{Detail, OnFinish};

/// Environment variable selecting the OTLP/HTTP collector base URL.
pub const OTLP_ENDPOINT_ENV: &str = "OTEL_EXPORTER_OTLP_ENDPOINT";

/// Fallback Smeltd-prefixed env var for the OTLP/HTTP collector base URL.
pub const SMELTD_OTLP_ENDPOINT_ENV: &str = "SMELTD_OTLP_ENDPOINT";

/// Configuration for [`OtlpExporter`]. `Debug` redacts custom header values.
#[derive(Clone)]
pub struct OtlpConfig {
    /// Base OTLP/HTTP endpoint (no trailing slash), e.g. `http://127.0.0.1:4318`.
    pub endpoint: String,
    /// OpenTelemetry `service.name` resource attribute.
    pub service_name: String,
    /// Extra HTTP headers sent to the collector (e.g. auth tokens).
    pub headers: BTreeMap<String, String>,
}

impl fmt::Debug for OtlpConfig {
    /// Masks header values so auth tokens never appear in logs.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let keys: Vec<&str> = self.headers.keys().map(String::as_str).collect();
        f.debug_struct("OtlpConfig")
            .field("endpoint", &self.endpoint)
            .field("service_name", &self.service_name)
            .field("header_keys", &keys)
            .finish()
    }
}

impl OtlpConfig {
    /// Reads OTLP settings from environment variables, returning `None` when
    /// neither `OTEL_EXPORTER_OTLP_ENDPOINT` nor `SMELTD_OTLP_ENDPOINT` is set.
    pub fn from_env() -> Option<Self> {
        let endpoint = env_opt(OTLP_ENDPOINT_ENV).or_else(|| env_opt(SMELTD_OTLP_ENDPOINT_ENV))?;
        let service_name = env_opt("OTEL_SERVICE_NAME").unwrap_or_else(|| "smeltd".to_owned());
        let headers = env_opt("OTEL_EXPORTER_OTLP_HEADERS")
            .map(|raw| parse_headers(&raw))
            .unwrap_or_default();
        Some(Self {
            endpoint: endpoint.trim_end_matches('/').to_owned(),
            service_name,
            headers,
        })
    }
}

/// Exports finished run traces and metrics to an OTLP/HTTP JSON collector.
pub struct OtlpExporter {
    /// Collector configuration.
    config: OtlpConfig,
    /// Reusable async HTTP client.
    http: reqwest::Client,
}

impl fmt::Debug for OtlpExporter {
    /// Delegates to [`OtlpConfig`]'s redacted `Debug` impl.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OtlpExporter")
            .field("config", &self.config)
            .finish()
    }
}

impl OtlpExporter {
    /// Creates an [`OtlpExporter`] from explicit `config`.
    pub fn new(mut config: OtlpConfig) -> Self {
        config.endpoint = config.endpoint.trim_end_matches('/').to_owned();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self { config, http }
    }

    /// Creates an [`OtlpExporter`] from environment variables if configured.
    pub fn from_env() -> Option<Arc<Self>> {
        OtlpConfig::from_env().map(|c| Arc::new(Self::new(c)))
    }

    /// Returns an [`OnFinish`] hook that spawns background OTLP trace + metric
    /// export for every finished run without blocking run completion.
    pub fn hook(self: &Arc<Self>) -> OnFinish {
        let me = Arc::clone(self);
        Arc::new(move |detail: &Detail| {
            let traces = me.build_traces_payload(detail);
            let metrics = me.build_metrics_payload(detail);
            let me = Arc::clone(&me);
            let run_id = detail.summary.run_id.clone();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    if let Err(e) = me.post_json("/v1/traces", &traces).await {
                        tracing::warn!(run_id = %run_id, error = %e, "OTLP trace export failed");
                    }
                    if let Err(e) = me.post_json("/v1/metrics", &metrics).await {
                        tracing::warn!(run_id = %run_id, error = %e, "OTLP metric export failed");
                    }
                });
            }
        })
    }

    /// Directly exports both traces and metrics for `detail` (awaitable, useful
    /// in tests and synchronous callers).
    ///
    /// # Errors
    /// Either OTLP HTTP POST fails or returns a non-2xx status.
    pub async fn export_run(&self, detail: &Detail) -> Result<(), String> {
        let traces = self.build_traces_payload(detail);
        let metrics = self.build_metrics_payload(detail);
        self.post_json("/v1/traces", &traces).await?;
        self.post_json("/v1/metrics", &metrics).await?;
        Ok(())
    }

    /// Directly exports only traces for `detail`.
    ///
    /// # Errors
    /// OTLP `/v1/traces` HTTP POST fails or returns a non-2xx status.
    pub async fn export_traces(&self, detail: &Detail) -> Result<(), String> {
        let traces = self.build_traces_payload(detail);
        self.post_json("/v1/traces", &traces).await
    }

    /// Builds an OTLP/HTTP JSON `ExportTraceServiceRequest` containing one root
    /// run span and one child span per executed node/task.
    pub fn build_traces_payload(&self, detail: &Detail) -> Value {
        let trace_id = trace_id_for(&detail.summary.run_id);
        let root_span_id = span_id_for(&detail.summary.run_id, "run");
        let start_ns = parse_unix_nanos(&detail.summary.started_at);
        let duration_ns = detail
            .summary
            .duration_ms
            .unwrap_or(1)
            .saturating_mul(1_000_000);
        let end_ns = detail
            .summary
            .finished_at
            .as_deref()
            .map(parse_unix_nanos)
            .filter(|&e| e > start_ns)
            .unwrap_or_else(|| start_ns.saturating_add(duration_ns));

        let run_failed = matches!(detail.summary.status.as_str(), "failed" | "error");
        let root_status = if run_failed {
            json!({
                "code": 2,
                "message": detail.error.as_deref().unwrap_or("run failed")
            })
        } else {
            json!({ "code": 1 })
        };

        let mut root_attrs = vec![
            kv_str("smeltd.run.id", &detail.summary.run_id),
            kv_str("smeltd.run.name", &detail.summary.name),
            kv_str("smeltd.run.kind", &detail.summary.kind),
            kv_str("smeltd.run.status", &detail.summary.status),
            kv_int(
                "smeltd.duration_ms",
                detail.summary.duration_ms.unwrap_or(0) as i64,
            ),
        ];
        if let Some(path) = &detail.summary.path {
            root_attrs.push(kv_str("smeltd.run.path", path));
        }
        if let Some(env) = &detail.asked.env {
            root_attrs.push(kv_str("smeltd.run.env", env));
        }

        let mut spans = Vec::with_capacity(1 + detail.steps.len());
        spans.push(json!({
            "traceId": trace_id,
            "spanId": root_span_id,
            "name": format!("smeltd.run.{}", detail.summary.name),
            "kind": 1,
            "startTimeUnixNano": start_ns.to_string(),
            "endTimeUnixNano": end_ns.to_string(),
            "attributes": root_attrs,
            "status": root_status
        }));

        let mut cursor_ns = start_ns;
        for step in &detail.steps {
            let step_dur_ns = step.duration_ms.max(1).saturating_mul(1_000_000);
            let step_end = cursor_ns
                .saturating_add(step_dur_ns)
                .min(end_ns)
                .max(cursor_ns + 1);
            let step_status = if let Some(err) = &step.error {
                json!({ "code": 2, "message": err.summary })
            } else {
                json!({ "code": 1 })
            };
            let mut attrs = vec![
                kv_str("smeltd.step.id", &step.id),
                kv_str("smeltd.step.type", &step.step_type),
                kv_str("smeltd.step.status", step.status.as_str()),
                kv_int("smeltd.records.in", step.records_in as i64),
                kv_int("smeltd.records.out", step.records_out as i64),
                kv_int("smeltd.records.error", step.records_error as i64),
                kv_int("smeltd.duration_ms", step.duration_ms as i64),
            ];
            if let Some(err) = &step.error {
                attrs.push(kv_str("error.message", &err.summary));
            }
            spans.push(json!({
                "traceId": trace_id,
                "spanId": span_id_for(&detail.summary.run_id, &step.id),
                "parentSpanId": root_span_id,
                "name": format!("smeltd.step.{}", step.step_type),
                "kind": 1,
                "startTimeUnixNano": cursor_ns.to_string(),
                "endTimeUnixNano": step_end.to_string(),
                "attributes": attrs,
                "status": step_status
            }));
            cursor_ns = step_end.min(end_ns);
        }

        json!({
            "resourceSpans": [{
                "resource": {
                    "attributes": [
                        kv_str("service.name", &self.config.service_name),
                        kv_str("service.version", env!("CARGO_PKG_VERSION")),
                    ]
                },
                "scopeSpans": [{
                    "scope": { "name": "smeltd", "version": env!("CARGO_PKG_VERSION") },
                    "spans": spans
                }]
            }]
        })
    }

    /// Builds an OTLP/HTTP JSON `ExportMetricsServiceRequest` for `detail`.
    pub fn build_metrics_payload(&self, detail: &Detail) -> Value {
        let now_ns = detail
            .summary
            .finished_at
            .as_deref()
            .map(parse_unix_nanos)
            .unwrap_or_else(|| parse_unix_nanos(&detail.summary.started_at));
        let start_ns = parse_unix_nanos(&detail.summary.started_at);

        let run_attrs = vec![
            kv_str("smeltd.run.kind", &detail.summary.kind),
            kv_str("smeltd.run.status", &detail.summary.status),
            kv_str("smeltd.run.name", &detail.summary.name),
        ];

        let mut record_points = Vec::new();
        for step in &detail.steps {
            for (dir, count) in [
                ("in", step.records_in),
                ("out", step.records_out),
                ("error", step.records_error),
            ] {
                record_points.push(json!({
                    "attributes": [
                        kv_str("smeltd.step.type", &step.step_type),
                        kv_str("direction", dir),
                    ],
                    "startTimeUnixNano": start_ns.to_string(),
                    "timeUnixNano": now_ns.to_string(),
                    "asInt": count.to_string()
                }));
            }
        }

        let mut metrics = vec![
            json!({
                "name": "smeltd.runs.total",
                "unit": "1",
                "sum": {
                    "aggregationTemporality": 1,
                    "isMonotonic": true,
                    "dataPoints": [{
                        "attributes": run_attrs,
                        "startTimeUnixNano": start_ns.to_string(),
                        "timeUnixNano": now_ns.to_string(),
                        "asInt": "1"
                    }]
                }
            }),
            json!({
                "name": "smeltd.run.duration_ms",
                "unit": "ms",
                "gauge": {
                    "dataPoints": [{
                        "attributes": run_attrs,
                        "timeUnixNano": now_ns.to_string(),
                        "asDouble": detail.summary.duration_ms.unwrap_or(0) as f64
                    }]
                }
            }),
        ];
        if !record_points.is_empty() {
            metrics.push(json!({
                "name": "smeltd.step.records",
                "unit": "1",
                "sum": {
                    "aggregationTemporality": 1,
                    "isMonotonic": true,
                    "dataPoints": record_points
                }
            }));
        }

        json!({
            "resourceMetrics": [{
                "resource": {
                    "attributes": [
                        kv_str("service.name", &self.config.service_name),
                        kv_str("service.version", env!("CARGO_PKG_VERSION")),
                    ]
                },
                "scopeMetrics": [{
                    "scope": { "name": "smeltd", "version": env!("CARGO_PKG_VERSION") },
                    "metrics": metrics
                }]
            }]
        })
    }

    /// Sends an OTLP/HTTP JSON POST to `{endpoint}{path}`.
    async fn post_json(&self, path: &str, payload: &Value) -> Result<(), String> {
        let url = format!("{}{path}", self.config.endpoint);
        let mut req = self.http.post(&url).json(payload);
        for (k, v) in &self.config.headers {
            req = req.header(k.as_str(), v.as_str());
        }
        let resp = req
            .send()
            .await
            .map_err(|e| format!("OTLP POST {url} failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!(
                "OTLP POST {url} returned HTTP {}",
                resp.status().as_u16()
            ));
        }
        Ok(())
    }
}

/// OTLP string attribute helper.
fn kv_str(key: &str, val: &str) -> Value {
    json!({ "key": key, "value": { "stringValue": val } })
}

/// OTLP int64 attribute helper (encoded as string per OTLP JSON spec).
fn kv_int(key: &str, val: i64) -> Value {
    json!({ "key": key, "value": { "intValue": val.to_string() } })
}

/// Deterministic 16-byte (32 hex char) OTLP trace ID from `run_id`.
fn trace_id_for(run_id: &str) -> String {
    let digest = Sha256::digest(run_id.as_bytes());
    digest[..16].iter().map(|b| format!("{b:02x}")).collect()
}

/// Deterministic 8-byte (16 hex char) OTLP span ID from `(run_id, step_id)`.
fn span_id_for(run_id: &str, step_id: &str) -> String {
    let mut h = Sha256::new();
    h.update(run_id.as_bytes());
    h.update(b":");
    h.update(step_id.as_bytes());
    let digest = h.finalize();
    digest[..8].iter().map(|b| format!("{b:02x}")).collect()
}

/// Parses an RFC 3339 timestamp into Unix epoch nanoseconds (falling back to now).
fn parse_unix_nanos(ts: &str) -> u64 {
    DateTime::parse_from_rfc3339(ts)
        .ok()
        .and_then(|dt| dt.timestamp_nanos_opt())
        .and_then(|n| u64::try_from(n).ok())
        .unwrap_or_else(|| {
            u64::try_from(chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)).unwrap_or(0)
        })
}

/// Parses `OTEL_EXPORTER_OTLP_HEADERS` (`k1=v1,k2=v2`).
fn parse_headers(raw: &str) -> BTreeMap<String, String> {
    raw.split(',')
        .filter_map(|pair| {
            let (k, v) = pair.split_once('=')?;
            let k = k.trim();
            let v = v.trim();
            (!k.is_empty()).then(|| (k.to_owned(), v.to_owned()))
        })
        .collect()
}

/// Reads an optional non-empty env var.
fn env_opt(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
}
