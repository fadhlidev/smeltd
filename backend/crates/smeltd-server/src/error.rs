//! Uniform API error body:
//! `{ "error": { "code": "...", "message": "...", "issues": [ ... ] } }`.
//!
//! `message` is one plain sentence a person can act on. `issues` lists every
//! problem found in a definition (summary, detail, location), so Studio can
//! mark each one in place. It is omitted for errors that aren't about a file.
//! Studio's axios interceptor normalises this shape into `SmeltdApiError`.

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use smeltd_core::Diagnostics;
use utoipa::ToSchema;

/// An error ready to send over HTTP: status, stable machine `code`, human message.
#[derive(Debug)]
pub struct ApiError {
    /// HTTP status sent to the client.
    pub status: StatusCode,
    /// Stable snake_case code that clients branch on.
    pub code: &'static str,
    /// Human-readable summary.
    pub message: String,
    /// Every problem in the submitted definition, if that is what failed.
    pub issues: Option<Diagnostics>,
}

/// Body of every error answer.
#[derive(Debug, Serialize, ToSchema)]
pub struct ErrorBody {
    /// What went wrong.
    pub error: ErrorDetail,
}

/// The error inside [`ErrorBody`].
#[derive(Debug, Serialize, ToSchema)]
pub struct ErrorDetail {
    /// Stable snake_case code that clients branch on.
    pub code: &'static str,
    /// One plain sentence a person can act on.
    pub message: String,
    /// Every problem found in a definition, when that is what failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub issues: Option<Diagnostics>,
}

impl IntoResponse for ApiError {
    /// Renders the error as JSON with its status code.
    fn into_response(self) -> Response {
        let body = ErrorBody {
            error: ErrorDetail {
                code: self.code,
                message: self.message,
                issues: self.issues,
            },
        };
        (self.status, Json(body)).into_response()
    }
}

impl From<smeltd_core::Error> for ApiError {
    /// Maps domain errors to HTTP: bad input is 422, unimplemented is 501,
    /// and anything else is 500.
    fn from(e: smeltd_core::Error) -> Self {
        use smeltd_core::Error as E;
        let message = e.to_string();
        let (status, code, issues) = match e {
            E::InvalidDefinition(ds) => (
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_definition",
                Some(ds),
            ),
            E::NotImplemented(_) => (StatusCode::NOT_IMPLEMENTED, "not_implemented", None),
            E::Io(_) => (StatusCode::INTERNAL_SERVER_ERROR, "internal", None),
        };
        Self {
            status,
            code,
            message,
            issues,
        }
    }
}

#[cfg(test)]
mod tests {
    use http_body_util::BodyExt;
    use serde_json::json;
    use smeltd_core::{Diagnostic, KeyPath};

    use super::*;

    /// Renders an error and returns its status and JSON body.
    async fn render(e: ApiError) -> (StatusCode, serde_json::Value) {
        let response = e.into_response();
        let status = response.status();
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        (status, serde_json::from_slice(&bytes).expect("json"))
    }

    /// Every domain error variant maps to the documented status and code.
    #[test]
    fn maps_every_domain_error() {
        use smeltd_core::Error as E;
        let cases = [
            (E::from(Diagnostic::error("x")), 422, "invalid_definition"),
            (E::NotImplemented("x"), 501, "not_implemented"),
            (E::Io(std::io::Error::other("disk")), 500, "internal"),
        ];
        for (err, status, code) in cases {
            let msg = err.to_string();
            let api = ApiError::from(err);
            assert_eq!((api.status.as_u16(), api.code), (status, code));
            assert_eq!(api.message, msg);
        }
    }

    /// Definition errors carry every issue, with summary first and location.
    #[tokio::test]
    async fn renders_issues() {
        let d = Diagnostic::error("Missing \"name\".")
            .with_detail("missing field `name`")
            .at_path(KeyPath::root().key("name"))
            .at_line_col(1, 1);
        let (status, body) = render(ApiError::from(smeltd_core::Error::from(d))).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            body,
            json!({ "error": {
                "code": "invalid_definition",
                "message": "Missing \"name\".",
                "issues": [{
                    "severity": "error",
                    "summary": "Missing \"name\".",
                    "detail": "missing field `name`",
                    "location": { "path": "name", "line": 1, "column": 1 }
                }]
            } })
        );
    }

    /// Errors that aren't about a file have no `issues` key.
    #[tokio::test]
    async fn renders_plain_envelope() {
        let (status, body) = render(ApiError {
            status: StatusCode::NOT_IMPLEMENTED,
            code: "not_implemented",
            message: "bad".into(),
            issues: None,
        })
        .await;
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
        assert_eq!(
            body,
            json!({ "error": { "code": "not_implemented", "message": "bad" } })
        );
    }
}
