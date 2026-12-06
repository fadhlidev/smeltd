//! `check_webservice_availability` task: checks that an HTTP/HTTPS endpoint is
//! reachable and returns an expected status code.
//!
//! ```yaml
//! - id: api_up
//!   type: check_webservice_availability
//!   url: https://api.example.com/health
//!   method: get                   # get (default) or head
//!   timeout_ms: 5000
//!   expected_status: [200, 204]   # optional; default any 2xx
//! ```

use std::collections::BTreeMap;
use std::time::Duration;

use reqwest::Method;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::handed_on;
use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// Default request timeout in milliseconds.
const DEFAULT_TIMEOUT_MS: u64 = 10_000;

/// `check_webservice_availability`: checks HTTP endpoint reachability.
pub struct CheckWebserviceAvailability;

/// HTTP method used for the availability probe.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum HttpCheckMethod {
    /// HTTP GET (default).
    #[default]
    Get,
    /// HTTP HEAD.
    Head,
}

/// Config of [`CheckWebserviceAvailability`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CheckWebserviceAvailabilityConfig {
    /// Endpoint URL (`http://` or `https://`).
    pub url: String,
    /// HTTP method (`get` or `head`, default `get`).
    #[serde(default)]
    pub method: HttpCheckMethod,
    /// Request timeout in milliseconds (default `10000`).
    #[serde(default = "default_timeout")]
    pub timeout_ms: u64,
    /// Explicit acceptable HTTP status codes. When omitted, any 2xx succeeds.
    #[serde(default)]
    pub expected_status: Option<Vec<u16>>,
    /// Optional request headers.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
}

/// Default `timeout_ms`.
fn default_timeout() -> u64 {
    DEFAULT_TIMEOUT_MS
}

impl TaskSpec for CheckWebserviceAvailability {
    const TYPE: &'static str = "check_webservice_availability";
    const CATEGORY: Category = Category::Conditions;
    const ICON: &'static str = "globe";
    type Config = CheckWebserviceAvailabilityConfig;
    const DESCRIPTION: &'static str =
        "Checks that an HTTP/HTTPS endpoint is reachable and returns an expected status code.";
    const EXAMPLE: &'static str = r#"- id: api_up
  type: check_webservice_availability
  url: https://api.example.com/health
  timeout_ms: 5000
"#;

    /// Validates URL, timeout, and expected status codes.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        let u = c.url.trim();
        if u.is_empty() || (!u.starts_with("http://") && !u.starts_with("https://")) {
            return Err(
                Diagnostic::error("\"url\" must start with \"http://\" or \"https://\".")
                    .at_path(KeyPath::root().key("url")),
            );
        }
        if c.timeout_ms == 0 {
            return Err(Diagnostic::error("\"timeout_ms\" must be at least 1.")
                .at_path(KeyPath::root().key("timeout_ms")));
        }
        if let Some(ref codes) = c.expected_status
            && codes.is_empty()
        {
            return Err(Diagnostic::error(
                "\"expected_status\" needs at least one status code, or leave it out for any 2xx.",
            )
            .at_path(KeyPath::root().key("expected_status")));
        }
        Ok(Box::new(Prober(c)))
    }
}

/// Runnable [`CheckWebserviceAvailability`].
struct Prober(CheckWebserviceAvailabilityConfig);

impl Task for Prober {
    /// Sends the probe request and succeeds only when the response status matches.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let url = self.0.url.clone();
        let method = match self.0.method {
            HttpCheckMethod::Get => Method::GET,
            HttpCheckMethod::Head => Method::HEAD,
        };
        let timeout = Duration::from_millis(self.0.timeout_ms);
        let expected = self.0.expected_status.clone();
        let headers = self.0.headers.clone();

        Box::pin(async move {
            let client = reqwest::Client::builder()
                .timeout(timeout)
                .build()
                .map_err(|e| {
                    Diagnostic::error("Could not build HTTP client.").with_detail(e.to_string())
                })?;
            let mut req = client.request(method, &url);
            for (k, v) in &headers {
                req = req.header(k.as_str(), v.as_str());
            }
            let resp = req.send().await.map_err(|e| {
                Diagnostic::error(format!("Endpoint \"{url}\" is not reachable."))
                    .with_detail(e.to_string())
            })?;
            let code = resp.status().as_u16();
            let ok = match &expected {
                Some(list) => list.contains(&code),
                None => (200..300).contains(&code),
            };
            if !ok {
                return Err(Diagnostic::error(format!(
                    "Endpoint \"{url}\" returned unexpected HTTP status {code}."
                )));
            }
            Ok(handed_on(&cx))
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::report::RunStatus;
    use crate::tasks::testing::{error, project, run};

    /// Config validation catches bad URL, zero timeout, and empty `expected_status`.
    #[test]
    fn checks_config() {
        let (_, p) = error::<CheckWebserviceAvailability>(json!({ "url": "ftp://x" }));
        assert_eq!(p, "url");
        let (_, p) = error::<CheckWebserviceAvailability>(json!({
            "url": "http://localhost", "timeout_ms": 0
        }));
        assert_eq!(p, "timeout_ms");
        let (_, p) = error::<CheckWebserviceAvailability>(json!({
            "url": "http://localhost", "expected_status": []
        }));
        assert_eq!(p, "expected_status");
    }

    /// Probes a local loopback HTTP server for 200 (success) and 503 (failure).
    #[tokio::test]
    async fn probes_loopback_http_server() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move {
            for resp in [
                "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok",
                "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n",
            ] {
                if let Ok((mut sock, _)) = listener.accept().await {
                    let mut buf = [0u8; 1024];
                    let _ = sock.read(&mut buf).await;
                    let _ = sock.write_all(resp.as_bytes()).await;
                }
            }
        });

        let dir = project("ws_avail", &[]);
        let task = format!(
            "{{ id: t, type: check_webservice_availability, url: 'http://{addr}/health' }}"
        );
        let r1 = run(&dir, &task).await;
        assert_eq!(r1.status, RunStatus::Succeeded);
        let r2 = run(&dir, &task).await;
        assert_eq!(r2.status, RunStatus::Failed);
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
