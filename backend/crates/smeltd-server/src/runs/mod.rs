//! Runs through the API. A run starts on its own task and the request
//! answers at once with its id; the engine is the same one `smeltd run`
//! uses, so API runs and CLI runs behave identically.
//!
//! - `POST /api/v1/runs` `{ "path" | "definition", "params"?, "env"? }`:
//!   checks the definition, values and environment like `smeltd run` does
//!   (problems are a 422 with every issue and its line), then starts the run
//!   and answers 202 with its `run_id`.

mod registry;
mod request;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use smeltd_engine::secrets::StoreLocation;

use crate::error::ApiError;
use crate::files::Files;
use crate::project::Project;
pub use registry::{Run, RunState, Runs, Started};
pub use request::RunRequest;

/// What run handlers share.
#[derive(Debug, Clone)]
pub struct RunsState {
    /// Secret store for `${secret:NAME}`.
    pub secrets: StoreLocation,
    /// Project folder: `${project.dir}`, `env/`, `connections/` and
    /// relative file names in step configs start there.
    pub project: Arc<Project>,
    /// Project files, for definitions and environments given by path.
    pub files: Arc<Files>,
    /// Runs started by this server.
    pub runs: Arc<Runs>,
}

/// `POST /runs`: checks and starts a run; 202 with its id.
async fn create_run(
    State(st): State<RunsState>,
    Json(req): Json<RunRequest>,
) -> Result<(StatusCode, Json<Started>), ApiError> {
    let prepared = request::prepare(&req, &st.files, &st.secrets, &st.project.dir).await?;
    Ok((StatusCode::ACCEPTED, Json(st.runs.start(prepared))))
}

/// Routes mounted under `/api/v1`.
pub fn routes(state: RunsState) -> Router {
    Router::new()
        .route("/runs", post(create_run))
        .with_state(state)
}
