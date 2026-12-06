//! `http_post`: sends an HTTP POST request for each incoming record with a
//! raw body field or URL-encoded form parameters.
//!
//! ```yaml
//! - id: push_event
//!   type: http_post
//!   url: https://api.example.com/events
//!   body_field: payload
//!   content_type: application/json
//!   result_field: response
//!   status_field: status
//! ```

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::http::{
    BodySource, FieldParam, HeaderSpec, HttpAuth, HttpMethod, HttpRunner, HttpSpec, MethodSource,
    check_auth, check_headers, check_outputs_and_opts, check_params, check_url,
    default_concurrency, default_connect_timeout_ms, default_result_field, default_timeout_ms,
    default_true,
};
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct HttpPost;

/// Config of [`HttpPost`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HttpPostConfig {
    /// Static target URL (mutually exclusive with `url_field`).
    #[serde(default)]
    pub url: Option<String>,
    /// Incoming field supplying the URL per record (mutually exclusive with `url`).
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub url_field: Option<String>,
    /// Incoming field sent as the raw request body (mutually exclusive with `form`).
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub body_field: Option<String>,
    /// `Content-Type` header sent with `body_field` (default `"application/json"`).
    #[serde(default)]
    pub content_type: Option<String>,
    /// Incoming fields sent as `application/x-www-form-urlencoded` body
    /// (mutually exclusive with `body_field`).
    #[serde(default)]
    pub form: Vec<FieldParam>,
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

impl NodeSpec for HttpPost {
    const TYPE: &'static str = "http_post";
    const CATEGORY: Category = Category::Lookup;
    const ICON: &'static str = "send";
    type Config = HttpPostConfig;
    const DESCRIPTION: &'static str = "Sends an HTTP POST request for each incoming record with a body field or form parameters, attaching the response.";
    const EXAMPLE: &'static str = r#"- id: push_event
  type: http_post
  url: https://api.example.com/events
  body_field: payload
  content_type: application/json
  result_field: response
  status_field: status
"#;

    /// Validates URL, body/form exclusivity, params, headers, auth, outputs, and timeouts.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let url = check_url(config.url, config.url_field)?;
        check_params(&config.query, "query")?;
        check_params(&config.form, "form")?;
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
        let body = match (config.body_field, config.form.is_empty()) {
            (Some(_), false) => {
                return Err(
                    Diagnostic::error("Set either \"body_field\" or \"form\", not both.")
                        .at_path(KeyPath::root().key("form")),
                );
            }
            (Some(field), true) => {
                if field.trim().is_empty() {
                    return Err(Diagnostic::error("\"body_field\" can't be empty.")
                        .at_path(KeyPath::root().key("body_field")));
                }
                BodySource::Field {
                    field,
                    content_type: Some(
                        config
                            .content_type
                            .unwrap_or_else(|| "application/json".to_owned()),
                    ),
                }
            }
            (None, false) => BodySource::Form(config.form),
            (None, true) => BodySource::None,
        };
        Ok(Box::new(HttpRunner::new(HttpSpec {
            method: MethodSource::Static(HttpMethod::Post),
            url,
            body,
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
