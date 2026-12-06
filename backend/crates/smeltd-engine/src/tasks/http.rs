//! `http` workflow task: downloads a URL to a local file or uploads a local
//! file to an HTTP/HTTPS endpoint.
//!
//! ```yaml
//! - id: fetch_csv
//!   type: http
//!   url: https://example.com/daily.csv
//!   target_file: in/daily.csv
//!   timeout_ms: 30000
//! ```

use std::collections::BTreeMap;
use std::time::Duration;

use reqwest::Method;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::file_mgmt::resolve_local;
use super::handed_on;
use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// Default HTTP request timeout in milliseconds (30s).
const DEFAULT_TIMEOUT_MS: u64 = 30_000;

/// `http` task: downloads or uploads a file over HTTP(S).
pub struct HttpTask;

/// HTTP method for [`HttpTask`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum HttpTaskMethod {
    /// HTTP GET (default for downloads).
    #[default]
    Get,
    /// HTTP POST (default when `upload_file` is set).
    Post,
    /// HTTP PUT.
    Put,
}

/// Config of [`HttpTask`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HttpTaskConfig {
    /// Target URL (`http://` or `https://`).
    pub url: String,
    /// Optional HTTP method (`get`, `post`, `put`). Defaults to `post` when
    /// `upload_file` is given, else `get`.
    #[serde(default)]
    pub method: Option<HttpTaskMethod>,
    /// Local file path to save the response body to (download mode).
    #[serde(default)]
    pub target_file: Option<String>,
    /// Local file path to send as the request body (upload mode).
    #[serde(default)]
    pub upload_file: Option<String>,
    /// Optional HTTP request headers.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// Request timeout in milliseconds (default `30000`).
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    /// Append `target_file` to the workflow's result files (default `false`).
    #[serde(default)]
    pub add_filename_to_result: bool,
}

/// Default `timeout_ms`.
fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}

impl TaskSpec for HttpTask {
    const TYPE: &'static str = "http";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "download";
    type Config = HttpTaskConfig;
    const DESCRIPTION: &'static str =
        "Downloads a URL to a local file or uploads a local file over HTTP(S).";
    const EXAMPLE: &'static str = r#"- id: fetch_csv
  type: http
  url: https://example.com/daily.csv
  target_file: in/daily.csv
"#;

    /// Validates `url`, `timeout_ms`, and ensures at least one of `target_file`/`upload_file` is valid.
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
        if c.target_file.is_none() && c.upload_file.is_none() {
            return Err(Diagnostic::error(
                "Give \"target_file\" (download), \"upload_file\" (upload), or both.",
            )
            .at_path(KeyPath::root().key("target_file")));
        }
        if let Some(ref f) = c.target_file
            && f.trim().is_empty()
        {
            return Err(Diagnostic::error("\"target_file\" can't be empty.")
                .at_path(KeyPath::root().key("target_file")));
        }
        if let Some(ref f) = c.upload_file
            && f.trim().is_empty()
        {
            return Err(Diagnostic::error("\"upload_file\" can't be empty.")
                .at_path(KeyPath::root().key("upload_file")));
        }
        Ok(Box::new(Runner(c)))
    }
}

/// Runnable [`HttpTask`].
struct Runner(HttpTaskConfig);

impl Task for Runner {
    /// Executes the HTTP upload/download request and writes `target_file` when configured.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let url = self.0.url.clone();
        let method = match self.0.method {
            Some(HttpTaskMethod::Get) => Method::GET,
            Some(HttpTaskMethod::Post) => Method::POST,
            Some(HttpTaskMethod::Put) => Method::PUT,
            None => {
                if self.0.upload_file.is_some() {
                    Method::POST
                } else {
                    Method::GET
                }
            }
        };
        let target_file = self.0.target_file.clone();
        let upload_file = self.0.upload_file.clone();
        let headers = self.0.headers.clone();
        let timeout = Duration::from_millis(self.0.timeout_ms);
        let add_result = self.0.add_filename_to_result;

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
            if let Some(ref up) = upload_file {
                let p = resolve_local(&cx, up, "upload_file")?;
                let bytes = std::fs::read(&p).map_err(|e| {
                    Diagnostic::error(format!("Could not read upload file \"{up}\"."))
                        .with_detail(e.to_string())
                })?;
                req = req.body(bytes);
            }
            let resp = req.send().await.map_err(|e| {
                Diagnostic::error(format!("HTTP request to \"{url}\" failed."))
                    .with_detail(e.to_string())
            })?;
            let status = resp.status();
            if !status.is_success() {
                return Err(Diagnostic::error(format!(
                    "HTTP request to \"{url}\" returned status {}.",
                    status.as_u16()
                )));
            }
            let mut out = handed_on(&cx);
            if let Some(ref tf) = target_file {
                let bytes = resp.bytes().await.map_err(|e| {
                    Diagnostic::error(format!("Could not read HTTP response body from \"{url}\"."))
                        .with_detail(e.to_string())
                })?;
                let p = resolve_local(&cx, tf, "target_file")?;
                if let Some(parent) = p.parent() {
                    std::fs::create_dir_all(parent).map_err(|e| {
                        Diagnostic::error(format!("Could not create folder for \"{tf}\"."))
                            .with_detail(e.to_string())
                    })?;
                }
                std::fs::write(&p, &bytes).map_err(|e| {
                    Diagnostic::error(format!("Could not write \"{tf}\"."))
                        .with_detail(e.to_string())
                })?;
                if add_result {
                    out.files.push(p);
                }
            }
            Ok(out)
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::report::RunStatus;
    use crate::tasks::testing::{error, project, run};

    /// Config validation catches bad URL, zero timeout, and missing target/upload file.
    #[test]
    fn checks_config() {
        assert_eq!(error::<HttpTask>(json!({ "url": "bad" })).1, "url");
        assert_eq!(
            error::<HttpTask>(json!({ "url": "http://x", "timeout_ms": 0, "target_file": "a" })).1,
            "timeout_ms"
        );
        assert_eq!(
            error::<HttpTask>(json!({ "url": "http://x" })).1,
            "target_file"
        );
    }

    /// Downloads a file from a local loopback HTTP server.
    #[tokio::test]
    async fn downloads_from_loopback_server() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let srv = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let _ = sock
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\n\r\npayload")
                    .await;
            }
        });

        let dir = project("http_task", &[]);
        let task = format!(
            "{{ id: t, type: http, url: 'http://{addr}/data.txt', target_file: out/data.txt }}"
        );
        let r = run(&dir, &task).await;
        assert_eq!(r.status, RunStatus::Succeeded);
        assert_eq!(
            std::fs::read_to_string(dir.join("out/data.txt")).expect("read"),
            "payload"
        );
        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
