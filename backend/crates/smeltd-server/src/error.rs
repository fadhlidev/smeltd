//! Uniform API error body: `{ "error": { "code": "...", "message": "..." } }`.
//!
//! Studio's axios interceptor normalises this shape into `SmeltdApiError`.

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde_json::json;

/// An error ready to send over HTTP: status, stable machine `code`, human message.
#[derive(Debug)]
pub struct ApiError {
    /// HTTP status sent to the client.
    pub status: StatusCode,
    /// Stable snake_case code that clients branch on.
    pub code: &'static str,
    /// Human-readable detail.
    pub message: String,
}

impl IntoResponse for ApiError {
    /// Renders the error as JSON with its status code.
    fn into_response(self) -> Response {
        let body = json!({ "error": { "code": self.code, "message": self.message } });
        (self.status, Json(body)).into_response()
    }
}

impl From<smeltd_core::Error> for ApiError {
    /// Maps domain errors to HTTP: bad input is 422, unimplemented is 501,
    /// and anything else is 500.
    fn from(e: smeltd_core::Error) -> Self {
        use smeltd_core::Error as E;
        let (status, code) = match &e {
            E::InvalidDefinition(_) | E::UnknownNodeType(_) => {
                (StatusCode::UNPROCESSABLE_ENTITY, "invalid_definition")
            }
            E::NotImplemented(_) => (StatusCode::NOT_IMPLEMENTED, "not_implemented"),
            E::Io(_) => (StatusCode::INTERNAL_SERVER_ERROR, "internal"),
        };
        Self {
            status,
            code,
            message: e.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use http_body_util::BodyExt;

    use super::*;

    /// Every domain error variant maps to the documented status and code.
    #[test]
    fn maps_every_domain_error() {
        use smeltd_core::Error as E;
        let cases = [
            (E::InvalidDefinition("x".into()), 422, "invalid_definition"),
            (E::UnknownNodeType("x".into()), 422, "invalid_definition"),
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

    /// The response body has the exact envelope Studio expects.
    #[tokio::test]
    async fn renders_json_envelope() {
        let response = ApiError {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            code: "invalid_definition",
            message: "bad".into(),
        }
        .into_response();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(
            json,
            json!({ "error": { "code": "invalid_definition", "message": "bad" } })
        );
    }
}
