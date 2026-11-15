//! Definition checks without running anything. Studio calls these while editing.

use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::json;
use smeltd_engine::Registry;
use smeltd_spec::Definition;

/// Checks the YAML body (structure, graph, node types and configs) and lists
/// every problem, each with summary, detail and location. Always 200: a broken
/// file is the expected input here, and `valid` says whether it can run
/// (warnings don't block).
async fn validate(body: String) -> Json<serde_json::Value> {
    let (def, issues) = Registry::builtin().check_source(&body);
    Json(json!({
        "valid": !issues.has_errors(),
        "name": def.as_ref().map(Definition::name),
        "issues": issues,
    }))
}

/// Returns the JSON Schema of the file format. Studio builds node config forms from it.
async fn schema() -> Json<serde_json::Value> {
    Json(Registry::builtin().json_schema())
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

    /// A valid document returns `valid: true`, its name and no issues.
    #[tokio::test]
    async fn accepts_valid_definition() {
        let (status, body) = call(Method::POST, "/api/v1/validate", PIPELINE).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({ "valid": true, "name": "demo", "issues": [] }));
    }

    /// The schema endpoint serves the same document as `smeltd schema`.
    #[tokio::test]
    async fn serves_schema() {
        let (status, body) = call(Method::GET, "/api/v1/schema", "").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, smeltd_engine::Registry::builtin().json_schema());
    }

    /// Broken documents list their issues with a position in the file.
    #[tokio::test]
    async fn lists_issues() {
        let bad = PIPELINE
            .replace("smeltd/v1", "v0")
            .replace("links:", "  - { id: log, type: write_to_log }\nlinks:");
        let (status, body) = call(Method::POST, "/api/v1/validate", &bad).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["valid"], false);
        assert_eq!(body["name"], "demo", "still parses");
        let issues = body["issues"].as_array().expect("issues");
        assert_eq!(issues.len(), 2, "{issues:?}");
        // An issue right in the YAML (a key set twice) is a syntax error with a position.
        let (_, syntax) = call(Method::POST, "/api/v1/validate", "a: 1\na: 2\n").await;
        assert_eq!(syntax["issues"][0]["location"]["line"], 2, "{syntax}");
        let dup = issues
            .iter()
            .find(|i| i["summary"].as_str().is_some_and(|s| s.contains("twice")))
            .expect("duplicate id issue");
        assert_eq!(dup["severity"], "error");
        assert_eq!(dup["location"]["path"], "nodes[2].id");
        assert!(dup["location"]["line"].is_u64(), "{dup}");

        let (_, body) = call(
            Method::POST,
            "/api/v1/validate",
            &PIPELINE.replace("smeltd/v1", "v0"),
        )
        .await;
        assert_eq!(
            (body["valid"].clone(), body["name"].clone()),
            (json!(false), json!("demo"))
        );
        assert_eq!(body["issues"][0]["location"]["path"], "apiVersion");

        // Node configs are checked too, so Studio can flag them while editing.
        let (_, body) = call(
            Method::POST,
            "/api/v1/validate",
            &PIPELINE.replace("type: write_to_log", "type: write_to_lgo"),
        )
        .await;
        assert_eq!(body["valid"], false);
        assert_eq!(
            body["issues"][0]["location"]["path"], "nodes[1].type",
            "{body}"
        );
        assert!(
            body["issues"][0]["summary"]
                .as_str()
                .is_some_and(|s| s.ends_with("Did you mean \"write_to_log\"?")),
            "{body}"
        );

        for empty in ["", "kind: Nope"] {
            let (_, body) = call(Method::POST, "/api/v1/validate", empty).await;
            assert_eq!(body["valid"], false, "{empty}");
        }
    }
}
