//! Step catalog: what node and task types this build can run, for Studio's
//! palette and config forms.
//!
//! `GET /api/v1/nodes` and `GET /api/v1/tasks` list every type with its
//! category, icon, summary, ports and config JSON Schema;
//! `GET /api/v1/nodes/{type}` and `GET /api/v1/tasks/{type}` return one.
//! Everything comes from the engine registry, so the catalog can't drift
//! from what the engine accepts. The registry is fixed per build, so each
//! list is built once and served from memory.

use std::sync::LazyLock;

use axum::Json;
use axum::extract::Path;
use axum::http::StatusCode;
use serde::Serialize;
use smeltd_engine::Registry;
use smeltd_engine::registry::{StepInfo, StepKind};
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ApiError;

/// One catalog entry: the registry's description of a type plus its
/// one-line summary and category title.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct CatalogEntry {
    /// Everything the registry knows about the type.
    #[serde(flatten)]
    pub info: StepInfo,
    /// First sentence of the description, for palette rows.
    pub summary: &'static str,
    /// Title of the category, as shown above the palette group.
    pub category_label: &'static str,
}

impl From<StepInfo> for CatalogEntry {
    /// Adds the derived summary and category title.
    fn from(info: StepInfo) -> Self {
        Self {
            summary: info.summary(),
            category_label: info.category.label(),
            info,
        }
    }
}

/// Every node type, sorted by id.
static NODES: LazyLock<Vec<CatalogEntry>> = LazyLock::new(|| catalog(StepKind::Node));

/// Every task type, sorted by id.
static TASKS: LazyLock<Vec<CatalogEntry>> = LazyLock::new(|| catalog(StepKind::Task));

/// The catalog of `kind` from the built-in registry.
fn catalog(kind: StepKind) -> Vec<CatalogEntry> {
    Registry::builtin()
        .describe_all(kind)
        .into_iter()
        .map(CatalogEntry::from)
        .collect()
}

/// The cached catalog of `kind`.
fn entries(kind: StepKind) -> &'static [CatalogEntry] {
    match kind {
        StepKind::Node => &NODES,
        StepKind::Task => &TASKS,
    }
}

/// `GET /nodes`.
#[utoipa::path(get, path = "/nodes", tag = "catalog", operation_id = "list_nodes",
    responses((status = 200, body = [CatalogEntry])))]
async fn list_nodes() -> Json<&'static [CatalogEntry]> {
    Json(entries(StepKind::Node))
}

/// `GET /tasks`.
#[utoipa::path(get, path = "/tasks", tag = "catalog", operation_id = "list_tasks",
    responses((status = 200, body = [CatalogEntry])))]
async fn list_tasks() -> Json<&'static [CatalogEntry]> {
    Json(entries(StepKind::Task))
}

/// `GET /nodes/{type}`.
#[utoipa::path(get, path = "/nodes/{type}", tag = "catalog", operation_id = "get_node",
    params(("type" = String, Path, description = "Node type id.")),
    responses((status = 200, body = CatalogEntry)))]
async fn get_node(Path(type_id): Path<String>) -> Result<Json<&'static CatalogEntry>, ApiError> {
    find(StepKind::Node, &type_id).map(Json)
}

/// `GET /tasks/{type}`.
#[utoipa::path(get, path = "/tasks/{type}", tag = "catalog", operation_id = "get_task",
    params(("type" = String, Path, description = "Task type id.")),
    responses((status = 200, body = CatalogEntry)))]
async fn get_task(Path(type_id): Path<String>) -> Result<Json<&'static CatalogEntry>, ApiError> {
    find(StepKind::Task, &type_id).map(Json)
}

/// The entry of `type_id` in `kind`, or 404 `step_type_not_found` with a
/// "did you mean" hint.
fn find(kind: StepKind, type_id: &str) -> Result<&'static CatalogEntry, ApiError> {
    let all = entries(kind);
    all.iter()
        .find(|e| e.info.type_id == type_id)
        .ok_or_else(|| ApiError {
            status: StatusCode::NOT_FOUND,
            code: "step_type_not_found",
            message: format!(
                "There is no {} type \"{type_id}\".{}",
                kind.as_str(),
                smeltd_spec::suggest::hint(type_id, all.iter().map(|e| e.info.type_id))
            ),
            issues: None,
        })
}

/// Routes mounted under `/api/v1`.
pub fn routes() -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(list_nodes))
        .routes(routes!(get_node))
        .routes(routes!(list_tasks))
        .routes(routes!(get_task))
}

#[cfg(test)]
mod tests {
    use axum::http::{Method, StatusCode};
    use serde_json::Value;

    use crate::test_util::call;

    /// Every built-in node is listed once, sorted, with the fields Studio's
    /// palette and forms read.
    #[tokio::test]
    async fn lists_nodes() {
        let (status, body) = call(Method::GET, "/api/v1/nodes", "").await;
        assert_eq!(status, StatusCode::OK);
        let list = body.as_array().expect("array");
        let ids: Vec<_> = list.iter().filter_map(|e| e["type"].as_str()).collect();
        let want: Vec<_> = smeltd_engine::Registry::builtin().node_types().collect();
        assert_eq!(ids, want);
        for e in list {
            assert_eq!(e["kind"], "node", "{e}");
            for key in [
                "category",
                "category_label",
                "icon",
                "summary",
                "description",
            ] {
                assert!(
                    e[key].as_str().is_some_and(|s| !s.is_empty()),
                    "{key} of {e}"
                );
            }
            assert!(e["config_schema"].is_object(), "{e}");
            assert!(e["inputs"].is_array() && e["outputs"].is_array(), "{e}");
        }
        let csv = list
            .iter()
            .find(|e| e["type"] == "csv_file_input")
            .expect("csv_file_input");
        assert_eq!(
            (&csv["category"], &csv["category_label"], &csv["icon"]),
            (
                &Value::from("input"),
                &Value::from("Input"),
                &Value::from("file-text")
            )
        );
    }

    /// Tasks have their own list; `start` sits in General.
    #[tokio::test]
    async fn lists_tasks() {
        let (status, body) = call(Method::GET, "/api/v1/tasks", "").await;
        assert_eq!(status, StatusCode::OK);
        let list = body.as_array().expect("array");
        let ids: Vec<_> = list.iter().filter_map(|e| e["type"].as_str()).collect();
        let want: Vec<_> = smeltd_engine::Registry::builtin().task_types().collect();
        assert_eq!(ids, want);
        assert!(list.iter().all(|e| e["kind"] == "task"));
        let start = list.iter().find(|e| e["type"] == "start").expect("start");
        assert_eq!(start["category"], "general");
        assert_eq!(start["icon"], "play");
    }

    /// One type comes back with its config schema; the namespaces stay apart.
    #[tokio::test]
    async fn gets_one_type() {
        let (status, body) = call(Method::GET, "/api/v1/nodes/sort", "").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["type"], "sort");
        assert!(body["config_schema"]["properties"].is_object(), "{body}");

        let (status, body) = call(Method::GET, "/api/v1/tasks/shell", "").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            (&body["type"], &body["kind"]),
            (&"shell".into(), &"task".into())
        );
    }

    /// An unknown type is 404 with a hint; a task id is unknown as a node.
    #[tokio::test]
    async fn unknown_type_is_404() {
        let (status, body) = call(Method::GET, "/api/v1/nodes/srot", "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"]["code"], "step_type_not_found");
        assert_eq!(
            body["error"]["message"],
            "There is no node type \"srot\". Did you mean \"sort\"?"
        );
        let (status, body) = call(Method::GET, "/api/v1/nodes/start", "").await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        let (status, _) = call(Method::GET, "/api/v1/tasks/sort", "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }
}
