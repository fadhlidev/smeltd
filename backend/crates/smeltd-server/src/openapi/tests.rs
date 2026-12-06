//! The served document: complete, well-formed and in step with the router.

use std::collections::BTreeSet;

use axum::http::{Method, StatusCode};
use serde_json::Value;

use super::{DOC_PATH, OpenApiDoc, UI_PATH, base, template_paths};
use crate::test_util::call;

/// Operations the API serves, as `METHOD /path` with OpenAPI templates.
/// Adding a route without annotating it makes this list (and the test
/// below) disagree with the document.
const ROUTES: &[&str] = &[
    "GET /api/v1/version",
    "GET /api/v1/auth/me",
    "GET /api/v1/auth/providers",
    "GET /api/v1/auth/oidc/start",
    "GET /api/v1/auth/oidc/callback",
    "POST /api/v1/auth/login",
    "POST /api/v1/auth/logout",
    "POST /api/v1/auth/ticket",
    "GET /api/v1/auth/tokens",
    "POST /api/v1/auth/tokens",
    "DELETE /api/v1/auth/tokens/{id}",
    "GET /api/v1/auth/policies",
    "PUT /api/v1/auth/policies",
    "GET /api/v1/audit",
    "GET /api/v1/audit/export",
    "GET /api/v1/tenants",
    "POST /api/v1/tenants",
    "GET /api/v1/tenants/{id}",
    "DELETE /api/v1/tenants/{id}",
    "GET /api/v1/nodes",
    "GET /api/v1/nodes/{type}",
    "GET /api/v1/tasks",
    "GET /api/v1/tasks/{type}",
    "POST /api/v1/validate",
    "GET /api/v1/schema",
    "GET /api/v1/project",
    "POST /api/v1/bundles/export",
    "POST /api/v1/bundles/import",
    "GET /api/v1/releases",
    "POST /api/v1/releases",
    "POST /api/v1/promotions",
    "GET /api/v1/approvals",
    "GET /api/v1/approvals/{id}",
    "POST /api/v1/approvals/{id}/approve",
    "POST /api/v1/approvals/{id}/reject",
    "GET /api/v1/alerts",
    "POST /api/v1/alerts",
    "PUT /api/v1/alerts/{id}",
    "DELETE /api/v1/alerts/{id}",
    "GET /api/v1/alerts/events",
    "GET /api/v1/files",
    "GET /api/v1/files/{path}",
    "PUT /api/v1/files/{path}",
    "DELETE /api/v1/files/{path}",
    "PATCH /api/v1/files/{path}",
    "GET /api/v1/history/{path}",
    "GET /api/v1/diff/{path}",
    "POST /api/v1/restore/{path}",
    "GET /api/v1/git/status",
    "GET /api/v1/git/branches",
    "POST /api/v1/git/branches",
    "GET /api/v1/git/log",
    "GET /api/v1/git/diff/{path}",
    "POST /api/v1/git/commit",
    "POST /api/v1/git/pull",
    "POST /api/v1/git/push",
    "POST /api/v1/git/switch",
    "GET /api/v1/environments",
    "GET /api/v1/environments/{name}",
    "PUT /api/v1/environments/{name}",
    "DELETE /api/v1/environments/{name}",
    "GET /api/v1/storages",
    "POST /api/v1/import/preview",
    "POST /api/v1/import/apply",
    "GET /api/v1/secrets",
    "PUT /api/v1/secrets/{name}",
    "DELETE /api/v1/secrets/{name}",
    "GET /api/v1/schedules",
    "POST /api/v1/schedules/preview",
    "GET /api/v1/schedules/{name}",
    "PUT /api/v1/schedules/{name}",
    "DELETE /api/v1/schedules/{name}",
    "GET /api/v1/notifications",
    "POST /api/v1/notifications/test",
    "GET /api/v1/notifications/{name}",
    "PUT /api/v1/notifications/{name}",
    "DELETE /api/v1/notifications/{name}",
    "GET /api/v1/workers",
    "POST /api/v1/workers",
    "DELETE /api/v1/workers/{id}",
    "POST /api/v1/workers/{id}/heartbeat",
    "POST /api/v1/workers/{id}/claim",
    "POST /api/v1/workers/{id}/runs/{run}/events",
    "POST /api/v1/workers/{id}/runs/{run}/finish",
    "GET /api/v1/connections",
    "POST /api/v1/connections/test",
    "GET /api/v1/connections/{name}",
    "PUT /api/v1/connections/{name}",
    "DELETE /api/v1/connections/{name}",
    "POST /api/v1/connections/{name}/tables",
    "POST /api/v1/connections/{name}/preview",
    "GET /api/v1/runs",
    "POST /api/v1/runs",
    "GET /api/v1/runs/{id}",
    "GET /api/v1/runs/{id}/lineage",
    "POST /api/v1/runs/{id}/cancel",
    "POST /api/v1/runs/{id}/rerun",
    "POST /api/v1/runs/{id}/resume",
    "GET /api/v1/runs/{id}/logs",
    "GET /api/v1/runs/{id}/definition",
    "GET /api/v1/runs/{id}/events",
    "POST /api/v1/preview",
    "POST /api/v1/fields",
    "GET /api/v1/ops/summary",
    "GET /api/v1/cluster/status",
    "GET /api/v1/plugins",
    "POST /api/v1/plugins/install",
    "GET /api/v1/plugins/catalog",
    "PATCH /api/v1/plugins/{id}",
    "DELETE /api/v1/plugins/{id}",
    "GET /api/v1/triggers",
    "POST /api/v1/triggers",
    "POST /api/v1/triggers/{id}",
    "DELETE /api/v1/triggers/{id}",
    "GET /api/v1/data-services",
    "POST /api/v1/data-services",
    "GET /api/v1/data-services/{id}",
    "DELETE /api/v1/data-services/{id}",
    "GET /api/v1/data-services/{id}/query",
    "POST /api/v1/data-services/{id}/sql",
    "POST /api/v1/quality/profile",
    "GET /api/v1/quality/rules",
    "POST /api/v1/quality/rules",
    "DELETE /api/v1/quality/rules/{id}",
    "POST /api/v1/quality/evaluate",
    "GET /api/v1/quality/reports",
    "POST /api/v1/ai/generate-pipeline",
    "POST /api/v1/ai/explain-error",
    "POST /api/v1/ai/suggest-mapping",
];

/// The served document.
async fn doc() -> Value {
    let (status, body) = call(Method::GET, DOC_PATH, "").await;
    assert_eq!(status, StatusCode::OK);
    body
}

/// Every `METHOD /path` the document describes.
fn operations(doc: &Value) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for (path, item) in doc["paths"].as_object().expect("paths") {
        for method in item.as_object().expect("path item").keys() {
            if method != "parameters" {
                out.insert(format!("{} {path}", method.to_uppercase()));
            }
        }
    }
    out
}

/// The document is OpenAPI 3.1 with the API's title, version and licence.
#[tokio::test]
async fn doc_is_openapi_31() {
    let d = doc().await;
    assert_eq!(d["openapi"], "3.1.0");
    assert_eq!(d["info"]["title"], "Smeltd API");
    assert_eq!(d["info"]["version"], smeltd_core::VERSION);
    assert_eq!(d["info"]["license"]["identifier"], "Apache-2.0");
}

/// It describes exactly the routes the server serves.
#[tokio::test]
async fn doc_lists_every_route() {
    let want: BTreeSet<String> = ROUTES.iter().map(|r| (*r).to_owned()).collect();
    assert_eq!(operations(&doc().await), want);
}

/// Every operation has a unique id and a known tag, which clients
/// generated from the document rely on.
#[tokio::test]
async fn operations_have_unique_ids_and_known_tags() {
    let d = doc().await;
    let tags: BTreeSet<&str> = d["tags"]
        .as_array()
        .expect("tags")
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    let mut ids = BTreeSet::new();
    for item in d["paths"].as_object().expect("paths").values() {
        for op in item.as_object().expect("item").values() {
            let id = op["operationId"].as_str().expect("operationId");
            assert!(ids.insert(id.to_owned()), "duplicate id {id}");
            let tag = op["tags"][0].as_str().expect("tag");
            assert!(tags.contains(tag), "{id} has unknown tag {tag}");
        }
    }
    assert_eq!(ids.len(), ROUTES.len());
}

/// Every schema reference points at a schema in `components`.
#[tokio::test]
async fn schema_refs_resolve() {
    let d = doc().await;
    let text = d.to_string();
    let schemas = d["components"]["schemas"].as_object().expect("schemas");
    let prefix = "\"#/components/schemas/";
    let mut seen = 0;
    for part in text.split(prefix).skip(1) {
        let name = part.split('"').next().expect("name");
        assert!(schemas.contains_key(name), "missing schema {name}");
        seen += 1;
    }
    assert!(seen > 0);
}

/// Path templates name their parameters plainly, never as router
/// wildcards.
#[tokio::test]
async fn paths_have_no_wildcards() {
    let d = doc().await;
    let paths = d["paths"].as_object().expect("paths");
    assert!(paths.keys().all(|p| !p.contains('*')));
    let files = &paths["/api/v1/files/{path}"]["get"]["parameters"][0];
    assert_eq!(files["name"], "path");
    assert_eq!(files["in"], "path");
}

/// `template_paths` strips the `*` and leaves the order and plain
/// templates alone; an empty document stays empty.
#[test]
fn template_paths_rewrites_only_wildcards() {
    let mut empty = OpenApiDoc::default();
    template_paths(&mut empty);
    assert!(empty.paths.paths.is_empty());

    let dir = crate::test_util::temp_dir("oa-tpl");
    let files = crate::files::Files::open(&dir).expect("files");
    let mut d = base()
        .nest("/x", crate::files::routes(std::sync::Arc::new(files)))
        .into_openapi();
    let before: Vec<String> = d.paths.paths.keys().cloned().collect();
    template_paths(&mut d);
    let after: Vec<String> = d.paths.paths.keys().cloned().collect();
    assert_eq!(after.len(), before.len());
    for (b, a) in before.iter().zip(&after) {
        assert_eq!(*a, b.replace("{*", "{"));
    }
    assert!(after.contains(&"/x/files".to_owned()));
}

/// The browser page is served, and the bare path redirects to it.
#[tokio::test]
async fn ui_is_served() {
    let app = crate::test_util::app_in(std::path::Path::new("."));
    let (status, _) =
        crate::test_util::call_with(app, Method::GET, &format!("{UI_PATH}/"), "").await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = call(Method::GET, UI_PATH, "").await;
    assert!(status.is_redirection(), "{status}");
}

/// Committed copy of the document, read by Studio's type generator.
const SNAPSHOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/openapi.json");

/// The committed copy matches the served document, so Studio's generated
/// types can't drift from the API. Set `SMELTD_UPDATE_OPENAPI=1` to rewrite
/// it after changing a route, then run `bun run gen:api` in `frontend/`.
#[tokio::test]
async fn snapshot_is_current() {
    let want = serde_json::to_string_pretty(&doc().await).expect("json") + "\n";
    if std::env::var_os("SMELTD_UPDATE_OPENAPI").is_some() {
        std::fs::write(SNAPSHOT, &want).expect("write snapshot");
    }
    let have = std::fs::read_to_string(SNAPSHOT).unwrap_or_default();
    assert!(
        have == want,
        "{SNAPSHOT} is stale: run `SMELTD_UPDATE_OPENAPI=1 cargo test -p smeltd-server snapshot_is_current`, then `bun run gen:api` in frontend/"
    );
}
