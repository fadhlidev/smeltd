//! HTTP API for Smeltd Studio and remote workers.
//!
//! Routes (one module per feature):
//! - [`system`]: `GET /healthz` (liveness) and `GET /api/v1/version`
//! - [`definitions`]: `POST /api/v1/validate` (body = YAML definition)
//! - [`runs`]: `POST /api/v1/runs` (body = YAML definition, run by the shared engine)
//!
//! Errors from every route go through [`error::ApiError`].

pub mod definitions;
pub mod error;
pub mod runs;
pub mod shutdown;
pub mod system;

use std::net::SocketAddr;

use axum::Router;
use smeltd_engine::secrets::StoreLocation;
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;

pub use error::ApiError;

/// Runtime settings for [`serve`].
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// Socket address to listen on (env `SMELTD_BIND`).
    pub bind: SocketAddr,
    /// Secret store used by runs (env `SMELTD_SECRETS_FILE`,
    /// `SMELTD_MASTER_KEY`, `SMELTD_MASTER_KEY_FILE`).
    pub secrets: StoreLocation,
}

/// Builds the full application router. It is kept separate from [`serve`] so
/// tests can drive it in-process without opening a socket. Runs read
/// `${secret:NAME}` from the store at `secrets`.
pub fn router(secrets: StoreLocation) -> Router {
    let api = Router::new()
        .merge(system::api_routes())
        .merge(definitions::routes())
        .merge(runs::routes(secrets));

    Router::new()
        .merge(system::root_routes())
        .nest("/api/v1", api)
        // Studio is a separate origin in dev. Tighten via config before Phase 2 auth lands.
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http())
}

/// Serves the API until SIGINT or SIGTERM, then drains in-flight requests
/// so `podman stop` / `docker stop` shuts down cleanly.
///
/// # Errors
/// Returns the I/O error if the address can't be bound or the server fails.
pub async fn serve(cfg: ServerConfig) -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind(cfg.bind).await?;
    tracing::info!(addr = %cfg.bind, "smeltd API listening");
    axum::serve(listener, router(cfg.secrets))
        .with_graceful_shutdown(shutdown::signal())
        .await
}

/// In-process request helpers shared by the route modules' tests.
#[cfg(test)]
pub(crate) mod test_util {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    /// Sends one request through [`crate::router`] (with an empty secret
    /// store) and returns the status and JSON body.
    pub async fn call(method: Method, uri: &str, body: &str) -> (StatusCode, serde_json::Value) {
        let dir = std::env::temp_dir().join(format!("smeltd-api-empty-{}", std::process::id()));
        let empty = smeltd_engine::secrets::StoreLocation {
            file: dir.join("none.json"),
            key_file: dir.join("none.key"),
            key: None,
        };
        call_with(crate::router(empty), method, uri, body).await
    }

    /// Sends one request through `app` and returns the status and JSON body.
    pub async fn call_with(
        app: axum::Router,
        method: Method,
        uri: &str,
        body: &str,
    ) -> (StatusCode, serde_json::Value) {
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .body(Body::from(body.to_owned()))
            .expect("request builds");
        let response = app.oneshot(request).await.expect("infallible");
        let status = response.status();
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        (status, json)
    }

    /// Minimal valid pipeline document.
    pub const PIPELINE: &str = "apiVersion: smeltd/v1\nkind: Pipeline\nname: demo\nnodes:\n  - { id: gen, type: generate_records, limit: 3 }\n  - { id: log, type: write_to_log }\nlinks:\n  - { from: gen, to: log }\n";
}

#[cfg(test)]
mod tests {
    use axum::http::{Method, StatusCode};

    use crate::test_util::call;

    /// Unknown paths return 404, and the API is only mounted under `/api/v1`.
    #[tokio::test]
    async fn unknown_routes_are_404() {
        assert_eq!(
            call(Method::GET, "/nope", "").await.0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            call(Method::GET, "/version", "").await.0,
            StatusCode::NOT_FOUND
        );
    }

    /// The wrong method on a known path returns 405.
    #[tokio::test]
    async fn wrong_method_is_405() {
        assert_eq!(
            call(Method::GET, "/api/v1/runs", "").await.0,
            StatusCode::METHOD_NOT_ALLOWED
        );
    }
}
