//! Liveness and build info: endpoints that load balancers and Studio's status badge hit.

use axum::routing::get;
use axum::{Json, Router};
use serde::Serialize;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

/// Body of `GET /healthz`.
#[derive(Serialize)]
struct Health {
    /// Always `"ok"` while the process can serve requests.
    status: &'static str,
}

/// Liveness probe for container HEALTHCHECK and load balancers.
/// It has no dependencies on purpose, so it never flaps when a downstream is down.
async fn healthz() -> Json<Health> {
    Json(Health { status: "ok" })
}

/// Body of `GET /version`.
#[derive(Debug, Serialize, ToSchema)]
pub struct Version {
    /// Always `"smeltd"`.
    pub name: &'static str,
    /// Version of the running binary.
    pub version: &'static str,
}

/// Reports the product name and binary version (Studio shows it in the status badge).
#[utoipa::path(get, path = "/version", tag = "system", operation_id = "get_version",
    responses((status = 200, body = Version)))]
async fn version() -> Json<Version> {
    Json(Version {
        name: "smeltd",
        version: smeltd_core::VERSION,
    })
}

/// Routes mounted at the root (outside `/api/v1`).
pub fn root_routes() -> Router {
    Router::new().route("/healthz", get(healthz))
}

/// Routes mounted under `/api/v1`.
pub fn api_routes() -> OpenApiRouter {
    OpenApiRouter::new().routes(routes!(version))
}

#[cfg(test)]
mod tests {
    use axum::http::{Method, StatusCode};
    use serde_json::json;

    use crate::test_util::call;

    /// `/healthz` answers 200 with `{status: ok}`.
    #[tokio::test]
    async fn healthz_ok() {
        let (status, body) = call(Method::GET, "/healthz", "").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({ "status": "ok" }));
    }

    /// `/api/v1/version` reports the crate version.
    #[tokio::test]
    async fn version_reports_crate_version() {
        let (status, body) = call(Method::GET, "/api/v1/version", "").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            json!({ "name": "smeltd", "version": smeltd_core::VERSION })
        );
    }
}
