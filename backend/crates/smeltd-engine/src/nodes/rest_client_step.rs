//! `rest_client_step`: consumes a RESTful HTTP service for each incoming
//! record using any HTTP method (static or from a stream field).
//!
//! ```yaml
//! - id: call_api
//!   type: rest_client_step
//!   method: PUT
//!   url_field: endpoint
//!   body_field: payload
//!   headers:
//!     - { name: Accept, value: application/json }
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
pub struct RestClientStep;

/// Config of [`RestClientStep`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RestClientStepConfig {
    /// Static HTTP method (`GET`, `POST`, `PUT`, `PATCH`, `DELETE`, `HEAD`,
    /// `OPTIONS`). Defaults to `GET` when neither `method` nor `method_field` is set.
    #[serde(default)]
    pub method: Option<HttpMethod>,
    /// Incoming field supplying the HTTP method per record (mutually exclusive
    /// with `method`).
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub method_field: Option<String>,
    /// Static target URL (mutually exclusive with `url_field`).
    #[serde(default)]
    pub url: Option<String>,
    /// Incoming field supplying the URL per record (mutually exclusive with `url`).
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub url_field: Option<String>,
    /// Optional incoming field sent as the raw request body.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub body_field: Option<String>,
    /// `Content-Type` header sent with `body_field` (default `"application/json"`).
    #[serde(default)]
    pub content_type: Option<String>,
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

impl NodeSpec for RestClientStep {
    const TYPE: &'static str = "rest_client_step";
    const CATEGORY: Category = Category::Lookup;
    const ICON: &'static str = "webhook";
    type Config = RestClientStepConfig;
    const DESCRIPTION: &'static str = "Consumes a RESTful web service for each incoming record with any HTTP method (static or from a field), headers, auth, and body.";
    const EXAMPLE: &'static str = r#"- id: call_api
  type: rest_client_step
  method: PUT
  url_field: endpoint
  body_field: payload
  headers:
    - { name: Accept, value: application/json }
  result_field: response
  status_field: status
"#;

    /// Validates method, URL, body, query, headers, auth, outputs, and timeouts.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let method = match (config.method, config.method_field) {
            (Some(_), Some(_)) => {
                return Err(Diagnostic::error(
                    "Set either \"method\" or \"method_field\", not both.",
                )
                .at_path(KeyPath::root().key("method_field")));
            }
            (Some(m), None) => MethodSource::Static(m),
            (None, None) => MethodSource::Static(HttpMethod::Get),
            (None, Some(f)) => {
                if f.trim().is_empty() {
                    return Err(Diagnostic::error("\"method_field\" can't be empty.")
                        .at_path(KeyPath::root().key("method_field")));
                }
                MethodSource::Field(f)
            }
        };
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
        let body = match config.body_field {
            Some(field) => {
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
            None => BodySource::None,
        };
        Ok(Box::new(HttpRunner::new(HttpSpec {
            method,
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
