//! Shared HTTP request configuration, validation, and execution for
//! `http_client`, `http_post`, and `rest_client_step`.

mod exec;
#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

pub(crate) use exec::HttpRunner;

/// Default request timeout in milliseconds (30 seconds).
pub(crate) const DEFAULT_TIMEOUT_MS: u64 = 30_000;
/// Default connection timeout in milliseconds (10 seconds).
pub(crate) const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 10_000;
/// Default in-flight request concurrency per batch.
pub(crate) const DEFAULT_CONCURRENCY: usize = 1;

/// Supported HTTP methods.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "UPPERCASE")]
pub enum HttpMethod {
    /// HTTP GET.
    #[default]
    Get,
    /// HTTP POST.
    Post,
    /// HTTP PUT.
    Put,
    /// HTTP PATCH.
    Patch,
    /// HTTP DELETE.
    Delete,
    /// HTTP HEAD.
    Head,
    /// HTTP OPTIONS.
    Options,
}

impl HttpMethod {
    /// Converts to a `reqwest::Method`.
    pub(crate) fn as_reqwest(self) -> reqwest::Method {
        match self {
            Self::Get => reqwest::Method::GET,
            Self::Post => reqwest::Method::POST,
            Self::Put => reqwest::Method::PUT,
            Self::Patch => reqwest::Method::PATCH,
            Self::Delete => reqwest::Method::DELETE,
            Self::Head => reqwest::Method::HEAD,
            Self::Options => reqwest::Method::OPTIONS,
        }
    }

    /// Parses an HTTP method name (case-insensitive) from a stream field.
    pub(crate) fn parse(s: &str) -> Result<Self, String> {
        match s.trim().to_ascii_uppercase().as_str() {
            "GET" => Ok(Self::Get),
            "POST" => Ok(Self::Post),
            "PUT" => Ok(Self::Put),
            "PATCH" => Ok(Self::Patch),
            "DELETE" => Ok(Self::Delete),
            "HEAD" => Ok(Self::Head),
            "OPTIONS" => Ok(Self::Options),
            other => Err(format!("Unsupported HTTP method \"{other}\".")),
        }
    }
}

/// Authentication attached to every request. Secrets are masked in `Debug`.
#[derive(Clone, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum HttpAuth {
    /// HTTP Basic authentication (`Authorization: Basic ...`).
    Basic {
        /// Username.
        user: String,
        /// Password (use `${secret:NAME}`).
        #[serde(default)]
        password: Option<String>,
    },
    /// Bearer token (`Authorization: Bearer <token>`).
    Bearer {
        /// Token value (use `${secret:NAME}`).
        token: String,
    },
    /// Custom API key / auth header.
    Header {
        /// Header name (e.g. `X-API-Key`).
        name: String,
        /// Header value (use `${secret:NAME}`).
        value: String,
    },
}

impl std::fmt::Debug for HttpAuth {
    /// Masks passwords, tokens, and header values.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Basic { user, password } => f
                .debug_struct("Basic")
                .field("user", user)
                .field("password", &password.as_ref().map(|_| "***"))
                .finish(),
            Self::Bearer { .. } => f.debug_struct("Bearer").field("token", &"***").finish(),
            Self::Header { name, .. } => f
                .debug_struct("Header")
                .field("name", name)
                .field("value", &"***")
                .finish(),
        }
    }
}

/// Incoming field mapped to a query or form parameter.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FieldParam {
    /// Incoming record field providing the parameter value.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub field: String,
    /// Parameter name sent over HTTP; defaults to `field`.
    #[serde(default)]
    pub name: Option<String>,
}

impl FieldParam {
    /// Parameter name sent on the wire.
    pub(crate) fn wire_name(&self) -> &str {
        self.name.as_deref().unwrap_or(&self.field)
    }
}

/// Request header sourced either from a static `value` or an incoming `field`.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HeaderSpec {
    /// HTTP header name.
    pub name: String,
    /// Static header value (mutually exclusive with `field`).
    #[serde(default)]
    pub value: Option<String>,
    /// Incoming field supplying the header value (mutually exclusive with `value`).
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub field: Option<String>,
}

/// How the HTTP method is chosen per record.
#[derive(Debug, Clone)]
pub(crate) enum MethodSource {
    /// Fixed method for every record.
    Static(HttpMethod),
    /// Method read from an incoming string field.
    Field(String),
}

/// How the URL is chosen per record.
#[derive(Debug, Clone)]
pub(crate) enum UrlSource {
    /// Fixed URL for every record.
    Static(String),
    /// URL read from an incoming string field.
    Field(String),
}

/// How the request body is built per record.
#[derive(Debug, Clone, Default)]
pub(crate) enum BodySource {
    /// No request body.
    #[default]
    None,
    /// Raw text body taken from an incoming field.
    Field {
        /// Incoming field holding the body.
        field: String,
        /// Optional `Content-Type` header.
        content_type: Option<String>,
    },
    /// `application/x-www-form-urlencoded` body built from incoming fields.
    Form(Vec<FieldParam>),
}

/// Validated, unified runtime specification for all three HTTP lookup nodes.
#[derive(Debug, Clone)]
pub(crate) struct HttpSpec {
    /// Request method source.
    pub(crate) method: MethodSource,
    /// Request URL source.
    pub(crate) url: UrlSource,
    /// Request body source.
    pub(crate) body: BodySource,
    /// Query parameters appended to the URL.
    pub(crate) query: Vec<FieldParam>,
    /// Request headers (static or field-driven).
    pub(crate) headers: Vec<HeaderSpec>,
    /// Optional authentication.
    pub(crate) auth: Option<HttpAuth>,
    /// Output field holding the response body text.
    pub(crate) result_field: String,
    /// Optional output field holding the numeric HTTP status code.
    pub(crate) status_field: Option<String>,
    /// Optional output field holding the response time in milliseconds.
    pub(crate) response_time_field: Option<String>,
    /// Optional output field holding response headers as a JSON object string.
    pub(crate) response_headers_field: Option<String>,
    /// Total request timeout in milliseconds.
    pub(crate) timeout_ms: u64,
    /// Connection timeout in milliseconds.
    pub(crate) connect_timeout_ms: u64,
    /// Max concurrent in-flight requests per batch (preserves record order).
    pub(crate) concurrency: usize,
    /// When true, non-2xx responses reject the record (`http_status`).
    pub(crate) fail_on_status: bool,
    /// Follow HTTP redirects.
    pub(crate) follow_redirects: bool,
}

/// Serde default for `result_field`.
pub(crate) fn default_result_field() -> String {
    "result".into()
}

/// Serde default for `timeout_ms`.
pub(crate) fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}

/// Serde default for `connect_timeout_ms`.
pub(crate) fn default_connect_timeout_ms() -> u64 {
    DEFAULT_CONNECT_TIMEOUT_MS
}

/// Serde default for `concurrency`.
pub(crate) fn default_concurrency() -> usize {
    DEFAULT_CONCURRENCY
}

/// Serde default `true`.
pub(crate) fn default_true() -> bool {
    true
}

/// Checks that exactly one of `url` or `url_field` is provided and non-blank.
pub(crate) fn check_url(
    url: Option<String>,
    url_field: Option<String>,
) -> Result<UrlSource, Diagnostic> {
    match (url, url_field) {
        (Some(_), Some(_)) => Err(Diagnostic::error(
            "Set either \"url\" or \"url_field\", not both.",
        )
        .at_path(KeyPath::root().key("url_field"))),
        (None, None) => {
            Err(Diagnostic::error("Set \"url\" or \"url_field\".")
                .at_path(KeyPath::root().key("url")))
        }
        (Some(u), None) => {
            if u.trim().is_empty() {
                return Err(Diagnostic::error("\"url\" can't be empty.")
                    .at_path(KeyPath::root().key("url")));
            }
            Ok(UrlSource::Static(u))
        }
        (None, Some(f)) => {
            if f.trim().is_empty() {
                return Err(Diagnostic::error("\"url_field\" can't be empty.")
                    .at_path(KeyPath::root().key("url_field")));
            }
            Ok(UrlSource::Field(f))
        }
    }
}

/// Checks `FieldParam` entries under config key `key`.
pub(crate) fn check_params(params: &[FieldParam], key: &str) -> Result<(), Diagnostic> {
    for (i, p) in params.iter().enumerate() {
        let base = KeyPath::root().key(key).index(i);
        if p.field.trim().is_empty() {
            return Err(
                Diagnostic::error("The field name can't be empty.").at_path(base.key("field"))
            );
        }
        if p.name.as_deref().is_some_and(|n| n.trim().is_empty()) {
            return Err(
                Diagnostic::error("The parameter name can't be empty.").at_path(base.key("name"))
            );
        }
    }
    Ok(())
}

/// Checks `HeaderSpec` entries: non-blank name, and exactly one of `value` or `field`.
pub(crate) fn check_headers(headers: &[HeaderSpec]) -> Result<(), Diagnostic> {
    for (i, h) in headers.iter().enumerate() {
        let base = KeyPath::root().key("headers").index(i);
        if h.name.trim().is_empty() {
            return Err(
                Diagnostic::error("The header name can't be empty.").at_path(base.key("name"))
            );
        }
        match (&h.value, &h.field) {
            (Some(_), Some(_)) => {
                return Err(Diagnostic::error(
                    "Set either \"value\" or \"field\" on a header, not both.",
                )
                .at_path(base.key("field")));
            }
            (None, None) => {
                return Err(
                    Diagnostic::error("Set \"value\" or \"field\" on each header.")
                        .at_path(base.key("value")),
                );
            }
            (None, Some(f)) if f.trim().is_empty() => {
                return Err(Diagnostic::error("The header field name can't be empty.")
                    .at_path(base.key("field")));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Checks auth configuration for blank required fields.
pub(crate) fn check_auth(auth: Option<&HttpAuth>) -> Result<(), Diagnostic> {
    let Some(auth) = auth else { return Ok(()) };
    let base = KeyPath::root().key("auth");
    match auth {
        HttpAuth::Basic { user, .. } if user.trim().is_empty() => {
            Err(Diagnostic::error("\"user\" can't be empty.").at_path(base.key("user")))
        }
        HttpAuth::Bearer { token } if token.trim().is_empty() => {
            Err(Diagnostic::error("\"token\" can't be empty.").at_path(base.key("token")))
        }
        HttpAuth::Header { name, .. } if name.trim().is_empty() => {
            Err(Diagnostic::error("\"name\" can't be empty.").at_path(base.key("name")))
        }
        _ => Ok(()),
    }
}

/// Checks output field names (non-blank and distinct) and client numeric options.
pub(crate) fn check_outputs_and_opts(
    result_field: &str,
    status_field: Option<&str>,
    response_time_field: Option<&str>,
    response_headers_field: Option<&str>,
    timeout_ms: u64,
    connect_timeout_ms: u64,
    concurrency: usize,
) -> Result<(), Diagnostic> {
    if result_field.trim().is_empty() {
        return Err(Diagnostic::error("\"result_field\" can't be empty.")
            .at_path(KeyPath::root().key("result_field")));
    }
    let mut names = vec![("result_field", result_field)];
    for (key, val) in [
        ("status_field", status_field),
        ("response_time_field", response_time_field),
        ("response_headers_field", response_headers_field),
    ] {
        if let Some(v) = val {
            if v.trim().is_empty() {
                return Err(Diagnostic::error(format!("\"{key}\" can't be empty."))
                    .at_path(KeyPath::root().key(key)));
            }
            if names.iter().any(|(_, existing)| *existing == v) {
                return Err(Diagnostic::error(format!(
                    "Output field \"{v}\" is used twice. Pick a distinct name for \"{key}\"."
                ))
                .at_path(KeyPath::root().key(key)));
            }
            names.push((key, v));
        }
    }
    if timeout_ms == 0 {
        return Err(Diagnostic::error("\"timeout_ms\" must be at least 1.")
            .at_path(KeyPath::root().key("timeout_ms")));
    }
    if connect_timeout_ms == 0 {
        return Err(
            Diagnostic::error("\"connect_timeout_ms\" must be at least 1.")
                .at_path(KeyPath::root().key("connect_timeout_ms")),
        );
    }
    if concurrency == 0 {
        return Err(Diagnostic::error("\"concurrency\" must be at least 1.")
            .at_path(KeyPath::root().key("concurrency")));
    }
    Ok(())
}
