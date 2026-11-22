//! The project the server works on: one folder on disk (a plain folder or a
//! git working copy) holding `smeltd.yaml`, `pipelines/`, `workflows/`,
//! `connections/` and `env/`. Files on disk are the source of truth; the
//! server keeps no copy of them.
//!
//! Route: `GET /api/v1/project` (name, description and folder).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use serde::Serialize;
use smeltd_core::Error;
use smeltd_spec::project::{FILE, parse_project_file};
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

/// An opened project folder.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct Project {
    /// Project name: `name` in `smeltd.yaml`, else the folder name.
    pub name: String,
    /// `description` in `smeltd.yaml`, if set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Absolute path of the project folder.
    #[schema(value_type = String)]
    pub dir: PathBuf,
}

impl Project {
    /// Opens the project in `dir`: checks it is a folder and reads its
    /// `smeltd.yaml` when there is one. Read once at startup, so a broken
    /// project stops the server instead of failing every request.
    ///
    /// # Errors
    /// [`Error::Io`] when `dir` is missing, isn't a folder or the project
    /// file can't be read; [`Error::InvalidDefinition`] (with lines) when
    /// the project file has problems.
    pub fn open(dir: &Path) -> smeltd_core::Result<Self> {
        let dir = std::path::absolute(dir)?;
        let meta = std::fs::metadata(&dir).map_err(|e| {
            std::io::Error::new(
                e.kind(),
                format!("The project folder {} can't be opened: {e}", dir.display()),
            )
        })?;
        if !meta.is_dir() {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::NotADirectory,
                format!("The project {} is a file; give its folder.", dir.display()),
            )));
        }
        let file = match std::fs::read_to_string(dir.join(FILE)) {
            Ok(src) => parse_project_file(&src).map_err(Error::InvalidDefinition)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Default::default(),
            Err(e) => return Err(e.into()),
        };
        let name = file.name.unwrap_or_else(|| folder_name(&dir));
        Ok(Self {
            name,
            description: file.description,
            dir,
        })
    }
}

/// Last part of `dir`, or `project` for a root like `/`.
fn folder_name(dir: &Path) -> String {
    dir.file_name().map_or_else(
        || "project".to_owned(),
        |n| n.to_string_lossy().into_owned(),
    )
}

/// Describes the open project; Studio shows it in its header.
#[utoipa::path(get, path = "/project", tag = "project", operation_id = "get_project",
    responses((status = 200, body = Project)))]
async fn show(State(project): State<Arc<Project>>) -> Json<Arc<Project>> {
    Json(project)
}

/// Routes mounted under `/api/v1`.
pub fn routes(project: Arc<Project>) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(show))
        .with_state(project)
}

#[cfg(test)]
mod tests {
    use axum::http::{Method, StatusCode};
    use serde_json::json;

    use super::*;
    use crate::test_util::{call_with, temp_dir};

    /// Name and description come from `smeltd.yaml`.
    #[test]
    fn reads_project_file() {
        let dir = temp_dir("project-file");
        std::fs::write(dir.join(FILE), "name: shop\ndescription: nightly\n").expect("write");
        let p = Project::open(&dir).expect("open");
        assert_eq!(p.name, "shop");
        assert_eq!(p.description.as_deref(), Some("nightly"));
        assert_eq!(p.dir, dir);
    }

    /// Without a project file the folder name is used; relative folders
    /// become absolute.
    #[test]
    fn defaults_to_folder_name() {
        let dir = temp_dir("plain").join("plain-folder");
        std::fs::create_dir(&dir).expect("dir");
        let p = Project::open(&dir).expect("open");
        assert_eq!((p.name.as_str(), p.description), ("plain-folder", None));
        let here = Project::open(Path::new(".")).expect("cwd");
        assert!(here.dir.is_absolute());
        assert_eq!(folder_name(Path::new("/")), "project");
    }

    /// Missing folders, files and broken project files are errors.
    #[test]
    fn rejects_bad_projects() {
        let dir = temp_dir("bad");
        let e = Project::open(&dir.join("nope")).expect_err("missing");
        assert!(e.to_string().contains("can't be opened"), "{e}");
        std::fs::write(dir.join("f.txt"), "").expect("write");
        let e = Project::open(&dir.join("f.txt")).expect_err("file");
        assert!(e.to_string().contains("is a file"), "{e}");
        std::fs::write(dir.join(FILE), "nmae: x\n").expect("write");
        let Err(Error::InvalidDefinition(ds)) = Project::open(&dir) else {
            panic!("expected problems");
        };
        assert_eq!(ds.first_error().expect("e").location.line, Some(1));
        std::fs::remove_file(dir.join(FILE)).expect("rm");
        std::fs::create_dir(dir.join(FILE)).expect("dir as file");
        assert!(matches!(Project::open(&dir), Err(Error::Io(_))));
    }

    /// `GET /api/v1/project` describes the open project.
    #[tokio::test]
    async fn serves_project() {
        let dir = temp_dir("served");
        std::fs::write(dir.join(FILE), "name: shop\n").expect("write");
        let app = crate::test_util::app_in(&dir);
        let (status, body) = call_with(app, Method::GET, "/api/v1/project", "").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            json!({ "name": "shop", "dir": dir.to_string_lossy() })
        );
    }
}
