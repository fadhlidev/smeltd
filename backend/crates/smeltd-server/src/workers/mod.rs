//! Workers: other `smeltd serve --worker` processes that run what this
//! server hands them. A run started with `labels` waits until a worker
//! having every one of them claims it (see [`crate::runs::Runs`]).
//!
//! Every call but `GET /workers` needs `Authorization: Bearer <token>`
//! with the server's worker token (`SMELTD_WORKER_TOKEN`); without one set
//! no worker may join.
//!
//! - `POST /api/v1/workers` [`Registration`]: joins; 201 [`Registered`]
//! - `GET /api/v1/workers`: joined workers and what they run
//! - `DELETE /api/v1/workers/{id}`: leaves; its runs end as `error`
//! - `POST /api/v1/workers/{id}/heartbeat`: alive; runs to stop
//! - `POST /api/v1/workers/{id}/claim?wait_ms=N`: the next run it fits,
//!   waiting up to `N` ms (default 25 s); 204 when none came
//! - `POST /api/v1/workers/{id}/runs/{run}/events`: events of a run
//! - `POST /api/v1/workers/{id}/runs/{run}/finish` [`Finish`]: its end
//!
//! A worker that stays silent for [`STALE`] is dropped and its runs end
//! as `error`; it joins again with a new id once it is back.

pub mod agent;
mod client;
mod wire;

use std::time::Duration;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use serde::Deserialize;
use utoipa::IntoParams;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ApiError;
use crate::runs::{HEARTBEAT, NotAssigned, RunsState, TokenProblem, UnknownWorker};
pub use agent::{WorkerConfig, work};
pub use wire::{Beat, Finish, Job, Registered, Registration, Relayed, WorkerView};

/// Silence after which a worker is dropped: three missed heartbeats.
pub const STALE: Duration = Duration::from_secs(HEARTBEAT.as_secs() * 3);
/// Default and longest wait of one claim.
const CLAIM_WAIT: Duration = Duration::from_secs(25);

/// The token workers and the server share. It is never shown: `Debug`
/// hides it and only [`WorkerToken::expose`] reads it.
#[derive(Clone)]
pub struct WorkerToken(String);

impl WorkerToken {
    /// `text` as a token; `None` when empty (no token set).
    pub fn new(text: String) -> Option<Self> {
        (!text.is_empty()).then_some(Self(text))
    }

    /// The token itself, to send or compare.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for WorkerToken {
    /// Never shows the token.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WorkerToken(hidden)")
    }
}

/// An error with `status`, `code` and `message`.
fn err(status: StatusCode, code: &'static str, message: impl Into<String>) -> ApiError {
    ApiError {
        status,
        code,
        message: message.into(),
        issues: None,
    }
}

/// 401/403 unless `headers` carry the worker token.
fn authorize(st: &RunsState, headers: &HeaderMap) -> Result<(), ApiError> {
    let sent = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    st.runs.check_worker_token(sent).map_err(|p| match p {
        TokenProblem::NoneSet => err(
            StatusCode::FORBIDDEN,
            "workers_disabled",
            "This server takes no workers: start it with a worker token (SMELTD_WORKER_TOKEN).",
        ),
        TokenProblem::Wrong => err(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "The worker token is missing or wrong.",
        ),
    })
}

/// 404 `worker_not_found`: the worker should join again.
fn unknown(id: &str) -> impl FnOnce(UnknownWorker) -> ApiError + '_ {
    move |UnknownWorker| {
        let msg = format!("There is no worker \"{id}\"; join again.");
        err(StatusCode::NOT_FOUND, "worker_not_found", msg)
    }
}

/// 409 `run_not_assigned`: the run isn't (or no longer) this worker's.
fn not_assigned(run: &str) -> impl FnOnce(NotAssigned) -> ApiError + '_ {
    move |NotAssigned| {
        let msg = format!("Run \"{run}\" isn't held by this worker.");
        err(StatusCode::CONFLICT, "run_not_assigned", msg)
    }
}

/// `POST /workers`: joins; a new id every time.
#[utoipa::path(post, path = "/workers", tag = "workers", operation_id = "register_worker",
    request_body = Registration, responses((status = 201, body = Registered)))]
async fn register(
    State(st): State<RunsState>,
    headers: HeaderMap,
    Json(info): Json<Registration>,
) -> Result<(StatusCode, Json<Registered>), ApiError> {
    authorize(&st, &headers)?;
    if info.name.trim().is_empty() {
        return Err(err(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "Give the worker a \"name\".",
        ));
    }
    if let Some(bad) = info.labels.iter().find(|l| !crate::names::is_name(l)) {
        let msg = format!(
            "\"{bad}\" can't be a label. Use letters, digits, \"_\" and \"-\", not starting with \"-\"."
        );
        return Err(err(StatusCode::BAD_REQUEST, "invalid_request", msg));
    }
    Ok((StatusCode::CREATED, Json(st.runs.register(info))))
}

/// `GET /workers`: joined workers, by name.
#[utoipa::path(get, path = "/workers", tag = "workers", operation_id = "list_workers",
    responses((status = 200, body = Vec<WorkerView>)))]
async fn list(State(st): State<RunsState>) -> Json<Vec<WorkerView>> {
    Json(st.runs.workers())
}

/// `DELETE /workers/{id}`: leaves; runs it still held end as `error`.
#[utoipa::path(delete, path = "/workers/{id}", tag = "workers", operation_id = "deregister_worker",
    params(("id" = String, Path, description = "Worker id.")),
    responses((status = 204, description = "Gone.")))]
async fn deregister(
    State(st): State<RunsState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    authorize(&st, &headers)?;
    st.runs.deregister(&id).map_err(unknown(&id))?;
    Ok(StatusCode::NO_CONTENT)
}

/// `POST /workers/{id}/heartbeat`: alive; lists its runs to stop.
#[utoipa::path(post, path = "/workers/{id}/heartbeat", tag = "workers",
    operation_id = "worker_heartbeat",
    params(("id" = String, Path, description = "Worker id.")),
    responses((status = 200, body = Beat)))]
async fn heartbeat(
    State(st): State<RunsState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Beat>, ApiError> {
    authorize(&st, &headers)?;
    Ok(Json(st.runs.heartbeat(&id).map_err(unknown(&id))?))
}

/// Query of `POST /workers/{id}/claim`.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
struct ClaimQuery {
    /// Longest wait for a run in milliseconds (default and most: 25000).
    #[serde(default)]
    wait_ms: Option<u64>,
}

/// `POST /workers/{id}/claim`: the next run it fits, or 204 after the
/// wait.
#[utoipa::path(post, path = "/workers/{id}/claim", tag = "workers", operation_id = "claim_run",
    params(("id" = String, Path, description = "Worker id."), ClaimQuery),
    responses((status = 200, body = Job), (status = 204, description = "No run came.")))]
async fn claim(
    State(st): State<RunsState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<ClaimQuery>,
) -> Result<axum::response::Response, ApiError> {
    use axum::response::IntoResponse;
    authorize(&st, &headers)?;
    let wait = q
        .wait_ms
        .map_or(CLAIM_WAIT, Duration::from_millis)
        .min(CLAIM_WAIT);
    Ok(
        match st.runs.claim(&id, wait).await.map_err(unknown(&id))? {
            Some(job) => Json(job).into_response(),
            None => StatusCode::NO_CONTENT.into_response(),
        },
    )
}

/// `POST /workers/{id}/runs/{run}/events`: events of a run it holds, as
/// sent on `WS /runs/{run}/events`.
#[utoipa::path(post, path = "/workers/{id}/runs/{run}/events", tag = "workers",
    operation_id = "relay_run_events",
    params(("id" = String, Path, description = "Worker id."),
        ("run" = String, Path, description = "Run id.")),
    request_body = Vec<Object>, responses((status = 200, body = Relayed)))]
async fn events(
    State(st): State<RunsState>,
    headers: HeaderMap,
    Path((id, run)): Path<(String, String)>,
    Json(events): Json<Vec<serde_json::Value>>,
) -> Result<Json<Relayed>, ApiError> {
    authorize(&st, &headers)?;
    Ok(Json(
        st.runs
            .relay(&id, &run, &events)
            .map_err(not_assigned(&run))?,
    ))
}

/// `POST /workers/{id}/runs/{run}/finish`: a run it held ended.
#[utoipa::path(post, path = "/workers/{id}/runs/{run}/finish", tag = "workers",
    operation_id = "finish_run",
    params(("id" = String, Path, description = "Worker id."),
        ("run" = String, Path, description = "Run id.")),
    request_body = Finish, responses((status = 204, description = "Stored.")))]
async fn finish(
    State(st): State<RunsState>,
    headers: HeaderMap,
    Path((id, run)): Path<(String, String)>,
    Json(body): Json<Finish>,
) -> Result<StatusCode, ApiError> {
    authorize(&st, &headers)?;
    st.runs
        .finish_remote(&id, &run, body)
        .map_err(not_assigned(&run))?;
    Ok(StatusCode::NO_CONTENT)
}

/// Routes mounted under `/api/v1`.
pub fn routes(state: RunsState) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(register, list))
        .routes(routes!(deregister))
        .routes(routes!(heartbeat))
        .routes(routes!(claim))
        .routes(routes!(events))
        .routes(routes!(finish))
        .with_state(state)
}

/// Drops workers silent for [`STALE`], every [`HEARTBEAT`], until `stop`.
pub fn spawn_reaper(
    runs: std::sync::Arc<crate::runs::Runs>,
    stop: tokio_util::sync::CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(HEARTBEAT);
        loop {
            tokio::select! {
                _ = tick.tick() => { runs.reap(STALE); }
                () = stop.cancelled() => return,
            }
        }
    })
}

#[cfg(test)]
mod tests;
