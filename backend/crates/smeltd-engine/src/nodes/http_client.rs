//! `http_client`: calls a web service with HTTP GET for each incoming record,
//! passing query parameters and headers from stream fields.
//!
//! ```yaml
//! - id: fetch_user
//!   type: http_client
//!   url: https://api.example.com/users
//!   query:
//!     - { field: user_id, name: id }
//!   headers:
//!     - { name: Accept, value: application/json }
//!   result_field: body
//!   status_field: status
//! ```

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use super::http::{
    BodySource, FieldParam, HeaderSpec, HttpAuth, HttpMethod, HttpRunner, HttpSpec, MethodSource,
    check_auth, check_headers, check_outputs_and_opts, check_params, check_url,
    default_concurrency, default_connect_timeout_ms, default_result_field, default_timeout_ms,
    default_true,
};
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct HttpClient;

/// Config of [`HttpClient`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HttpClientConfig {
    /// Static target URL (mutually exclusive with `url_field`).
    #[serde(default)]
    pub url: Option<String>,
    /// Incoming field supplying the URL per record (mutually exclusive with `url`).
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub url_field: Option<String>,
    /// Incoming fields appended as URL query parameters.
    #[serde(default)]
    pub query: Vec<FieldParam>,
    /// Static or field-driven request headers.
    #[serde(default)]
    pub headers: Vec<HeaderSpec>,
    /// Optional request authentication.
    #[serde(default)]
    pub auth: Option<HttpAuth>,
    /// Output field holding the response body text (default `"result"`).
    #[serde(default = "default_result_field")]
    pub result_field: String,
    /// Optional output field holding the HTTP status code.
    #[serde(default)]
    pub status_field: Option<String>,
    /// Optional output field holding the response time in milliseconds.
    #[serde(default)]
    pub response_time_field: Option<String>,
    /// Optional output field holding response headers as a JSON object string.
    #[serde(default)]
    pub response_headers_field: Option<String>,
    /// Total request timeout in milliseconds (default 30 000).
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    /// Connection timeout in milliseconds (default 10 000).
    #[serde(default = "default_connect_timeout_ms")]
    pub connect_timeout_ms: u64,
    /// Max concurrent in-flight requests per batch (default 1).
    #[serde(default = "default_concurrency")]
    pub concurrency: usize,
    /// When true, non-2xx responses reject the record (`http_status`).
    #[serde(default)]
    pub fail_on_status: bool,
    /// Follow HTTP redirects (default true).
    #[serde(default = "default_true")]
    pub follow_redirects: bool,
}

impl NodeSpec for HttpClient {
    const TYPE: &'static str = "http_client";
    const CATEGORY: Category = Category::Lookup;
    const ICON: &'static str = "globe";
    type Config = HttpClientConfig;
    const DESCRIPTION: &'static str = "Calls a web service with HTTP GET for each incoming record, attaching the response body and optional status, timing, and headers.";
    const EXAMPLE: &'static str = r#"- id: fetch_user
  type: http_client
  url: https://api.example.com/users
  query:
    - { field: user_id, name: id }
  result_field: body
  status_field: status
"#;

    /// Validates the URL, query params, headers, auth, outputs, and timeouts.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let url = check_url(config.url, config.url_field)?;
        check_params(&config.query, "query")?;
        check_headers(&config.headers)?;
        check_auth(config.auth.as_ref())?;
        check_outputs_and_opts(
            &config.result_field,
            config.status_field.as_deref(),
            config.response_time_field.as_deref(),
            config.response_headers_field.as_deref(),
            config.timeout_ms,
            config.connect_timeout_ms,
            config.concurrency,
        )?;
        Ok(Box::new(HttpRunner::new(HttpSpec {
            method: MethodSource::Static(HttpMethod::Get),
            url,
            body: BodySource::None,
            query: config.query,
            headers: config.headers,
            auth: config.auth,
            result_field: config.result_field,
            status_field: config.status_field,
            response_time_field: config.response_time_field,
            response_headers_field: config.response_headers_field,
            timeout_ms: config.timeout_ms,
            connect_timeout_ms: config.connect_timeout_ms,
            concurrency: config.concurrency,
            fail_on_status: config.fail_on_status,
            follow_redirects: config.follow_redirects,
        })))
    }
}
