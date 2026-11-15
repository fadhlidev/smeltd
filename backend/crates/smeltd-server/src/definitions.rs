//! Definition checks without running anything. Studio calls these while editing.

use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::json;
use smeltd_spec::Definition;

use crate::error::ApiError;

/// Parses and validates the YAML body, and returns its name on success.
async fn validate(body: String) -> Result<Json<serde_json::Value>, ApiError> {
    let def = Definition::from_yaml(&body)?;
    Ok(Json(json!({ "valid": true, "name": def.name() })))
}

/// Returns the JSON Schema of the file format. Studio builds node config forms from it.
async fn schema() -> Json<serde_json::Value> {
    Json(smeltd_engine::Registry::builtin().json_schema())
}

/// Routes mounted under `/api/v1`.
pub fn routes() -> Router {
    Router::new()
        .route("/validate", post(validate))
        .route("/schema", get(schema))
}

#[cfg(test)]
mod tests {
    use axum::http::{Method, StatusCode};
    use serde_json::json;

    use crate::test_util::{PIPELINE, call};

    /// A valid document returns `valid: true` and its name.
    #[tokio::test]
    async fn accepts_valid_definition() {
        let (status, body) = call(Method::POST, "/api/v1/validate", PIPELINE).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({ "valid": true, "name": "demo" }));
    }

    /// The schema endpoint serves the same document as `smeltd schema`.
    #[tokio::test]
    async fn serves_schema() {
        let (status, body) = call(Method::GET, "/api/v1/schema", "").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, smeltd_engine::Registry::builtin().json_schema());
    }

    /// Invalid or empty bodies return 422 with the error envelope.
    #[tokio::test]
    async fn rejects_invalid_definition() {
        for bad in ["", "kind: Nope", &PIPELINE.replace("smeltd/v1", "v0")] {
            let (status, body) = call(Method::POST, "/api/v1/validate", bad).await;
            assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{bad}");
            assert_eq!(body["error"]["code"], "invalid_definition");
        }
    }
}
