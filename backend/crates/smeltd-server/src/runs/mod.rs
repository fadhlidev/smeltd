//! Runs through the API. A run starts on its own task and the request
//! answers at once with its id; the engine is the same one `smeltd run`
//! uses, so API runs and CLI runs behave identically.
//!
//! - `POST /api/v1/runs` `{ "path" | "definition", "params"?, "env"? }`:
//!   checks the definition, values and environment like `smeltd run` does
//!   (problems are a 422 with every issue and its line), then starts the run
//!   and answers 202 with its `run_id`.
//! - `GET /api/v1/runs[?status=S&path=P&schedule=N&before=ID&limit=N]`:
//!   runs, newest first (default 100, max 1000), optionally only those with
//!   status `S`, of file `P`, or started by schedule `N`; `before` pages on
//!   to the runs older than run `ID`
//! - `GET /api/v1/runs/{id}`: one run with what every step did and what it
//!   was asked with (`path`, `env`, `params`)
//! - `GET /api/v1/runs/{id}/logs`: its stored log lines (JSON array)
//! - `GET /api/v1/runs/{id}/definition`: the YAML it ran, as it was then
//!
//! Runs are stored under `.smeltd/runs/` (see [`history`]) so the list and
//! the reads above survive restarts; retention drops old ones.
//! - `POST /api/v1/runs/{id}/cancel`: stops a running run (202, status
//!   `cancelling` until its steps ended); 409 when it already finished
//! - `POST /api/v1/runs/{id}/rerun`: starts run `id` again with what it
//!   was asked with and the definition as it ran then (202, like a start)
//! - `POST /api/v1/runs/{id}/resume`: lets a run held at one of its
//!   `breakpoints` go on (202); 409 when it isn't paused
//! - `POST /api/v1/preview` `{ "path" | "definition", "node", "port"?,
//!   "errors"?, "limit"?, "params"?, "env"? }`: the first records a
//!   node sends, running only it and what feeds it (see [`preview`])
//! - `WS /api/v1/runs/{id}/events`: the run's steps, record counters, log
//!   lines and end as they happen (see [`events`])

mod events;
mod execute;
mod fields;
pub mod history;
mod live;
mod logs;
mod pause;
mod preview;
mod registry;
mod request;
#[cfg(test)]
pub(crate) mod tests;
mod view;
pub(crate) use view::detail;

use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use serde::Deserialize;
use smeltd_engine::secrets::StoreLocation;
use utoipa::IntoParams;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ApiError;
use crate::files::Files;
use crate::project::Project;
pub use execute::execute;
pub use fields::{FieldsAnswer, FieldsBody};
pub use history::{History, Retention};
pub use live::{Event, Live, LogLine, NodeMetrics};
pub use logs::{RunLogs, layer as log_layer};
pub use pause::Paused;
pub(crate) use preview::preview as preview_node;
pub use preview::{Column, PreviewAnswer, PreviewBody};
pub use registry::{
    Found, HEARTBEAT, Limits, MEMORY_KEEP, NotAssigned, OnFinish, Outcome, QueueFull, Run,
    RunState, Runs, Started, TokenProblem, UnknownWorker,
};
pub(crate) use request::context as run_context;
pub(crate) use request::prepare as prepare_run;
pub use request::prepare_job;
pub use request::{Exec, Prepared, RunMeta, RunRequest};
pub use view::{Asked, Detail, Summary};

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

/// `POST /runs`: checks and starts a run (or queues it); 202 with its id.
/// A full queue is a 429 `queue_full`.
#[utoipa::path(post, path = "/runs", tag = "runs", operation_id = "start_run",
    request_body = RunRequest, responses((status = 202, body = Started)))]
async fn create_run(
    State(st): State<RunsState>,
    Json(req): Json<RunRequest>,
) -> Result<(StatusCode, Json<Started>), ApiError> {
    let prepared = request::prepare(&req, &st.files, &st.secrets, &st.project.dir).await?;
    launch(&st, prepared)
}

/// Starts `prepared` (or queues it): 202 with its id, 429 `queue_full`
/// when no run may wait.
fn launch(
    st: &RunsState,
    prepared: request::Prepared,
) -> Result<(StatusCode, Json<Started>), ApiError> {
    let started = st.runs.start(prepared).map_err(|full| {
        let msg = match full.waiting {
            0 => "No run may wait for a free slot; try again once a run has finished.".to_owned(),
            n => format!("The run queue is full ({n} waiting); try again once a run has finished."),
        };
        request::api_error(StatusCode::TOO_MANY_REQUESTS, "queue_full", msg)
    })?;
    Ok((StatusCode::ACCEPTED, Json(started)))
}

/// `POST /runs/{id}/rerun`: starts run `id` again with the same file,
/// environment, values and timeout, and the definition as it ran then (the
/// file as it is now when that wasn't stored). Checked like a new run, so
/// a secret or environment that changed since shows as a 422. 409
/// `definition_unavailable` when neither text nor file is there any more.
#[utoipa::path(post, path = "/runs/{id}/rerun", tag = "runs", operation_id = "rerun_run",
    params(("id" = String, Path, description = "Run id.")),
    responses((status = 202, body = Started)))]
async fn rerun(
    State(st): State<RunsState>,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<Started>), ApiError> {
    let meta = match find(&st, &id)? {
        Found::Live(run) => run.meta.clone(),
        // `run.json` holds the meta fields flattened; the rest is ignored.
        Found::Stored(v) => serde_json::from_value(v).unwrap_or_default(),
    };
    let definition = st.runs.history().and_then(|h| h.definition(&id));
    if definition.is_none() && meta.path.is_none() {
        let msg = format!("The definition run \"{id}\" ran wasn't kept, so it can't run again.");
        let code = "definition_unavailable";
        return Err(request::api_error(StatusCode::CONFLICT, code, msg));
    }
    let req = RunRequest {
        path: meta.path,
        definition,
        params: meta.params,
        env: meta.env,
        timeout: meta.timeout,
        breakpoints: Vec::new(),
        labels: meta.labels,
    };
    let mut prepared = request::prepare(&req, &st.files, &st.secrets, &st.project.dir).await?;
    prepared.meta.rerun_of = Some(id);
    launch(&st, prepared)
}

/// Query of `GET /runs`.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
struct ListQuery {
    /// Only runs with this status (see [`Summary::status`]).
    #[serde(default)]
    status: Option<String>,
    /// Only runs of this project file.
    #[serde(default)]
    path: Option<String>,
    /// Only runs this schedule started.
    #[serde(default)]
    schedule: Option<String>,
    /// Only runs older than the run with this id (the next page).
    #[serde(default)]
    before: Option<String>,
    /// How many runs at most.
    #[serde(default)]
    limit: Option<usize>,
}

/// `GET /runs`: newest first.
#[utoipa::path(get, path = "/runs", tag = "runs", operation_id = "list_runs",
    params(ListQuery), responses((status = 200, body = Vec<Summary>)))]
async fn list_runs(State(st): State<RunsState>, Query(q): Query<ListQuery>) -> Json<Vec<Summary>> {
    let limit = q.limit.unwrap_or(LIST_DEFAULT).min(LIST_MAX);
    let runs = st
        .runs
        .list()
        .into_iter()
        .filter(|s| q.wants(s))
        .take(limit)
        .collect();
    Json(runs)
}

impl ListQuery {
    /// Whether run `s` passes every filter given. Ids are UUID v7, so
    /// "older than `before`" is "sorts before it".
    fn wants(&self, s: &Summary) -> bool {
        /// `want` is unset or equals `have`.
        fn eq(want: Option<&str>, have: Option<&str>) -> bool {
            want.is_none_or(|w| have == Some(w))
        }
        eq(self.status.as_deref(), Some(&s.status))
            && eq(self.path.as_deref(), s.path.as_deref())
            && eq(self.schedule.as_deref(), s.schedule.as_deref())
            && self.before.as_deref().is_none_or(|b| s.run_id.as_str() < b)
    }
}

/// 404 `run_not_found` for run `id`.
fn not_found(id: &str) -> ApiError {
    let msg = format!("There is no run \"{id}\".");
    request::api_error(StatusCode::NOT_FOUND, "run_not_found", msg)
}

/// The run `id`, in memory or stored, or 404 `run_not_found`.
fn find(st: &RunsState, id: &str) -> Result<Found, ApiError> {
    st.runs.find(id).ok_or_else(|| not_found(id))
}

/// `GET /runs/{id}`.
#[utoipa::path(get, path = "/runs/{id}", tag = "runs", operation_id = "get_run",
    params(("id" = String, Path, description = "Run id.")),
    responses((status = 200, body = Detail)))]
async fn get_run(
    State(st): State<RunsState>,
    Path(id): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let detail = match find(&st, &id)? {
        Found::Live(run) => serde_json::to_value(view::detail(&run)).unwrap_or_default(),
        Found::Stored(v) => v,
    };
    Ok(Json(detail))
}

/// The history, or 404 for run `id` when runs aren't stored.
fn history<'a>(st: &'a RunsState, id: &str) -> Result<&'a History, ApiError> {
    find(st, id)?;
    st.runs.history().ok_or_else(|| not_found(id))
}

/// `GET /runs/{id}/logs`: stored log lines, oldest first; `[]` when none.
#[utoipa::path(get, path = "/runs/{id}/logs", tag = "runs", operation_id = "get_run_logs",
    params(("id" = String, Path, description = "Run id.")),
    responses((status = 200, body = Vec<LogLine>)))]
async fn get_logs(
    State(st): State<RunsState>,
    Path(id): Path<String>,
) -> Result<Json<Vec<serde_json::Value>>, ApiError> {
    Ok(Json(history(&st, &id)?.logs(&id).unwrap_or_default()))
}

/// `GET /runs/{id}/definition`: the YAML the run ran.
#[utoipa::path(get, path = "/runs/{id}/definition", tag = "runs", operation_id = "get_run_definition",
    params(("id" = String, Path, description = "Run id.")),
    responses((status = 200, body = String, content_type = "application/yaml")))]
async fn get_definition(
    State(st): State<RunsState>,
    Path(id): Path<String>,
) -> Result<([(axum::http::HeaderName, &'static str); 1], String), ApiError> {
    let src = history(&st, &id)?
        .definition(&id)
        .ok_or_else(|| not_found(&id))?;
    Ok((
        [(axum::http::header::CONTENT_TYPE, "application/yaml")],
        src,
    ))
}

/// `POST /runs/{id}/cancel`: asks every step to stop and answers at once;
/// asking again while it stops is fine. A finished run is a 409
/// `run_finished`.
#[utoipa::path(post, path = "/runs/{id}/cancel", tag = "runs", operation_id = "cancel_run",
    params(("id" = String, Path, description = "Run id.")),
    responses((status = 202, body = Summary)))]
async fn cancel_run(
    State(st): State<RunsState>,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<Summary>), ApiError> {
    let run = match find(&st, &id)? {
        Found::Live(run) => Some(run),
        Found::Stored(_) => None,
    };
    let Some(run) = run.filter(|r| matches!(r.current(), RunState::Running)) else {
        let msg = format!("Run \"{id}\" has already finished.");
        return Err(request::api_error(
            StatusCode::CONFLICT,
            "run_finished",
            msg,
        ));
    };
    run.cancel.cancel();
    Ok((StatusCode::ACCEPTED, Json(view::summary(&run))))
}

/// `POST /runs/{id}/resume`: lets a run held at a breakpoint go on; it may
/// pause again at the next match. A run that isn't paused is a 409
/// `run_not_paused`.
#[utoipa::path(post, path = "/runs/{id}/resume", tag = "runs", operation_id = "resume_run",
    params(("id" = String, Path, description = "Run id.")),
    responses((status = 202, body = Summary)))]
async fn resume_run(
    State(st): State<RunsState>,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<Summary>), ApiError> {
    let run = match find(&st, &id)? {
        Found::Live(run) => Some(run),
        Found::Stored(_) => None,
    };
    let resumed = run.filter(|r| {
        matches!(r.current(), RunState::Running) && r.debug.as_ref().is_some_and(|d| d.resume())
    });
    let Some(run) = resumed else {
        let msg = format!("Run \"{id}\" isn't paused.");
        return Err(request::api_error(
            StatusCode::CONFLICT,
            "run_not_paused",
            msg,
        ));
    };
    Ok((StatusCode::ACCEPTED, Json(view::summary(&run))))
}

/// Routes mounted under `/api/v1`.
pub fn routes(state: RunsState) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(create_run, list_runs))
        .routes(routes!(get_run))
        .routes(routes!(cancel_run))
        .routes(routes!(resume_run))
        .routes(routes!(rerun))
        .routes(routes!(get_logs))
        .routes(routes!(get_definition))
        .routes(routes!(preview::preview))
        .routes(routes!(fields::fields))
        .routes(routes!(events::events))
        .with_state(state)
}
