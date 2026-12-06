//! Project bundle export & import HTTP API (`/api/v1/bundles/...`).
//!
//! Routes under `/api/v1`:
//! - `POST /bundles/export`: packages the served project as a base64 ZIP + manifest
//! - `POST /bundles/import`: verifies SHA-256 checksums and imports a base64 ZIP

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use smeltd_engine::bundle::{
    BundleError, ExportOptions, ImportOptions, export_bundle_bytes, import_bundle_bytes,
};
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ApiError;
use crate::project::Project;

/// Maps [`BundleError`] to an HTTP [`ApiError`].
fn map_err(e: BundleError) -> ApiError {
    let (status, code) = match &e {
        BundleError::EmptyVersion
        | BundleError::InvalidArchive(_)
        | BundleError::UnsafePath(_)
        | BundleError::ChecksumMismatch { .. } => (StatusCode::BAD_REQUEST, "invalid_bundle"),
        BundleError::MissingProject(_) | BundleError::Io(_) => {
            (StatusCode::INTERNAL_SERVER_ERROR, "bundle_io")
        }
    };
    ApiError {
        status,
        code,
        message: e.to_string(),
        issues: None,
    }
}

/// Request body of `POST /api/v1/bundles/export`.
#[derive(Debug, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ExportBundleRequest {
    /// Bundle version label (defaults to `"0.1.0"`).
    #[serde(default)]
    pub version: Option<String>,
    /// Optional per-stage environment overrides embedded in `manifest.json`.
    #[serde(default)]
    pub env_overrides: BTreeMap<String, BTreeMap<String, Value>>,
}

/// File entry in [`ExportBundleResponse`].
#[derive(Debug, Serialize, ToSchema)]
pub struct BundleEntryDto {
    /// Relative path inside the project.
    pub path: String,
    /// File size in bytes.
    pub size: u64,
    /// Lowercase hex SHA-256 digest.
    pub sha256: String,
}

/// Response body of `POST /api/v1/bundles/export`.
#[derive(Debug, Serialize, ToSchema)]
pub struct ExportBundleResponse {
    /// Bundle version label.
    pub version: String,
    /// Source project name.
    pub project_name: String,
    /// UTC creation timestamp (RFC 3339).
    pub created_at: String,
    /// Packaged file entries with SHA-256 checksums.
    pub entries: Vec<BundleEntryDto>,
    /// Base64-encoded ZIP archive bytes.
    pub bundle_base64: String,
}

/// Request body of `POST /api/v1/bundles/import`.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ImportBundleRequest {
    /// Base64-encoded ZIP archive bytes.
    pub bundle_base64: String,
    /// Optional stage name whose overrides are applied into `env/<stage>.yaml`.
    #[serde(default)]
    pub target_env: Option<String>,
    /// Overwrite existing files (default `false`).
    #[serde(default)]
    pub overwrite: bool,
    /// Verify and preview without writing files (default `false`).
    #[serde(default)]
    pub dry_run: bool,
}

/// Response body of `POST /api/v1/bundles/import`.
#[derive(Debug, Serialize, ToSchema)]
pub struct ImportBundleResponse {
    /// Imported bundle version.
    pub version: String,
    /// Source project name.
    pub project_name: String,
    /// Relative paths written (or planned in `dry_run` mode).
    pub files_written: Vec<String>,
    /// Relative paths skipped because they already exist.
    pub files_skipped: Vec<String>,
    /// Environment name whose overrides were applied, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub env_applied: Option<String>,
    /// Whether this was a dry run.
    pub dry_run: bool,
}

/// `POST /bundles/export`: exports the served project as a verified ZIP bundle.
#[utoipa::path(post, path = "/bundles/export", tag = "bundles", operation_id = "export_bundle",
    request_body = ExportBundleRequest,
    responses((status = 200, body = ExportBundleResponse)))]
async fn export(
    State(project): State<Arc<Project>>,
    Json(body): Json<ExportBundleRequest>,
) -> Result<Json<ExportBundleResponse>, ApiError> {
    let dir = project.dir.clone();
    let opts = ExportOptions {
        version: body.version.unwrap_or_else(|| "0.1.0".to_owned()),
        env_overrides: body.env_overrides,
    };
    let (bytes, manifest) = tokio::task::spawn_blocking(move || export_bundle_bytes(&dir, opts))
        .await
        .map_err(|e| ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "internal",
            message: format!("Bundle export task failed: {e}"),
            issues: None,
        })?
        .map_err(map_err)?;

    Ok(Json(ExportBundleResponse {
        version: manifest.version,
        project_name: manifest.project_name,
        created_at: manifest.created_at,
        entries: manifest
            .entries
            .into_iter()
            .map(|e| BundleEntryDto {
                path: e.path,
                size: e.size,
                sha256: e.sha256,
            })
            .collect(),
        bundle_base64: BASE64.encode(bytes),
    }))
}

/// `POST /bundles/import`: verifies and imports a base64 ZIP bundle into the project.
#[utoipa::path(post, path = "/bundles/import", tag = "bundles", operation_id = "import_bundle",
    request_body = ImportBundleRequest,
    responses((status = 200, body = ImportBundleResponse),
        (status = 400, description = "Invalid base64, corrupt archive, or checksum mismatch.")))]
async fn import(
    State(project): State<Arc<Project>>,
    Json(body): Json<ImportBundleRequest>,
) -> Result<Json<ImportBundleResponse>, ApiError> {
    let bytes = BASE64
        .decode(body.bundle_base64.trim())
        .map_err(|e| ApiError {
            status: StatusCode::BAD_REQUEST,
            code: "invalid_base64",
            message: format!("Invalid base64 bundle payload: {e}"),
            issues: None,
        })?;
    let dir = project.dir.clone();
    let opts = ImportOptions {
        target_env: body.target_env,
        overwrite: body.overwrite,
        dry_run: body.dry_run,
    };
    let report = tokio::task::spawn_blocking(move || import_bundle_bytes(&bytes, &dir, &opts))
        .await
        .map_err(|e| ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "internal",
            message: format!("Bundle import task failed: {e}"),
            issues: None,
        })?
        .map_err(map_err)?;

    Ok(Json(ImportBundleResponse {
        version: report.version,
        project_name: report.project_name,
        files_written: report.files_written,
        files_skipped: report.files_skipped,
        env_applied: report.env_applied,
        dry_run: report.dry_run,
    }))
}

/// Bundle export/import routes mounted under `/api/v1`.
pub fn routes(project: Arc<Project>) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(export))
        .routes(routes!(import))
        .with_state(project)
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode, header};
    use http_body_util::BodyExt as _;
    use serde_json::{Value, json};
    use tower::ServiceExt as _;

    use crate::test_util::{PIPELINE, app_in, temp_dir};

    /// Sends a JSON POST request to `app`.
    async fn post_json(app: axum::Router, uri: &str, body: Value) -> (StatusCode, Value) {
        let req = Request::builder()
            .method(Method::POST)
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .expect("request");
        let resp = app.oneshot(req).await.expect("oneshot");
        let st = resp.status();
        let bytes = resp.into_body().collect().await.expect("body").to_bytes();
        let val = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (st, val)
    }

    /// HTTP round-trip: export from project A, import into project B with env override.
    #[tokio::test]
    async fn bundle_export_and_import_api() {
        let a = temp_dir("bundle-a");
        let b = temp_dir("bundle-b");
        std::fs::write(a.join("demo.pipeline.yaml"), PIPELINE).expect("write");

        let (st, exported) = post_json(
            app_in(&a),
            "/api/v1/bundles/export",
            json!({
                "version": "1.0.0",
                "env_overrides": { "prod": { "TARGET": "prod-db" } }
            }),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{exported}");
        let b64 = exported["bundle_base64"].as_str().expect("b64");

        let (st, imported) = post_json(
            app_in(&b),
            "/api/v1/bundles/import",
            json!({
                "bundle_base64": b64,
                "target_env": "prod",
                "overwrite": true
            }),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{imported}");
        assert_eq!(imported["version"], "1.0.0");
        assert_eq!(imported["env_applied"], "prod");
        assert!(b.join("demo.pipeline.yaml").exists());
        assert!(
            std::fs::read_to_string(b.join("env/prod.yaml"))
                .expect("prod env")
                .contains("prod-db")
        );

        let _ = std::fs::remove_dir_all(&a);
        let _ = std::fs::remove_dir_all(&b);
    }
}
