//! Runs through the API. A run starts on its own task and the request
//! answers at once with its id; the engine is the same one `smeltd run`
//! uses, so API runs and CLI runs behave identically.
//!
//! - `POST /api/v1/runs` `{ "path" | "definition", "params"?, "env"? }`:
//!   checks the definition, values and environment like `smeltd run` does
//!   (problems are a 422 with every issue and its line), then starts the run
//!   and answers 202 with its `run_id`.
//! - `GET /api/v1/runs[?status=S&limit=N]`: runs, newest first (default
//!   100, max 1000), optionally only those with status `S`
//! - `GET /api/v1/runs/{id}`: one run with what every step did
//! - `POST /api/v1/runs/{id}/cancel`: stops a running run (202, status
//!   `cancelling` until its steps ended); 409 when it already finished
//! - `POST /api/v1/preview` `{ "path" | "definition", "node", "port"?,
//!   "errors"?, "limit"?, "params"?, "env"? }`: the first records a
//!   node sends, running only it and what feeds it (see [`preview`])
//! - `WS /api/v1/runs/{id}/events`: the run's steps, record counters, log
//!   lines and end as they happen (see [`events`])

mod events;
mod live;
mod logs;
mod preview;
mod registry;
mod request;
#[cfg(test)]
mod tests;
mod view;

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use smeltd_engine::secrets::StoreLocation;

use crate::error::ApiError;
use crate::files::Files;
use crate::project::Project;
pub use live::{Event, LogLine, NodeMetrics};
pub use logs::{RunLogs, layer as log_layer};
pub use preview::{Column, PreviewAnswer, PreviewBody};
pub use registry::{Outcome, Run, RunState, Runs, Started};
pub use request::RunRequest;
pub use view::{Detail, Summary};

/// Default number of runs in `GET /runs`.
const LIST_DEFAULT: usize = 100;
/// Most runs `GET /runs` returns.
const LIST_MAX: usize = 1000;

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

/// Query of `GET /runs`.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ListQuery {
    /// Only runs with this status (see [`Summary::status`]).
    #[serde(default)]
    status: Option<String>,
    /// How many runs at most.
    #[serde(default)]
    limit: Option<usize>,
}

/// `GET /runs`: newest first.
async fn list_runs(State(st): State<RunsState>, Query(q): Query<ListQuery>) -> Json<Vec<Summary>> {
    let limit = q.limit.unwrap_or(LIST_DEFAULT).min(LIST_MAX);
    let runs = st
        .runs
        .list()
        .iter()
        .map(|r| view::summary(r))
        .filter(|s| q.status.as_deref().is_none_or(|want| s.status == want))
        .take(limit)
        .collect();
    Json(runs)
}

/// The run `id`, or 404 `run_not_found`.
fn find(st: &RunsState, id: &str) -> Result<Arc<Run>, ApiError> {
    st.runs.get(id).ok_or_else(|| {
        let msg = format!("There is no run \"{id}\".");
        request::api_error(StatusCode::NOT_FOUND, "run_not_found", msg)
    })
}

/// `GET /runs/{id}`.
async fn get_run(
    State(st): State<RunsState>,
    Path(id): Path<String>,
) -> Result<Json<Detail>, ApiError> {
    let run = find(&st, &id)?;
    Ok(Json(view::detail(&run)))
}

/// `POST /runs/{id}/cancel`: asks every step to stop and answers at once;
/// asking again while it stops is fine. A finished run is a 409
/// `run_finished`.
async fn cancel_run(
    State(st): State<RunsState>,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<Summary>), ApiError> {
    let run = find(&st, &id)?;
    if !matches!(run.current(), RunState::Running) {
        let msg = format!("Run \"{id}\" has already finished.");
        return Err(request::api_error(
            StatusCode::CONFLICT,
            "run_finished",
            msg,
        ));
    }
    run.cancel.cancel();
    Ok((StatusCode::ACCEPTED, Json(view::summary(&run))))
}

/// Routes mounted under `/api/v1`.
pub fn routes(state: RunsState) -> Router {
    Router::new()
        .route("/runs", post(create_run).get(list_runs))
        .route("/runs/{id}", get(get_run))
        .route("/runs/{id}/cancel", post(cancel_run))
        .route("/preview", post(preview::preview))
        .route("/runs/{id}/events", get(events::events))
        .with_state(state)
}
