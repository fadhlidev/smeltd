//! Schedules: `schedules/<name>.yaml` files that run a pipeline or
//! workflow on a cron pattern, in a time zone, with its own parameters,
//! environment, overlap and misfire policies (see
//! [`smeltd_spec::schedule`]).
//!
//! The routes read, write and delete those files (ETag rules of the file
//! API) and preview when a pattern fires; [`scheduler`] starts the runs.
//! [`plan`] reads patterns and time zones, [`state`] keeps what each
//! schedule last did under `.smeltd/schedules/`.

pub mod plan;
pub mod scheduler;
pub mod state;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use smeltd_core::{Diagnostic, Diagnostics, KeyPath};
use smeltd_spec::schedule::{DIR, Schedule, check_schedule, parse_schedule_file};
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ApiError;
use crate::files::{Files, precondition};
use crate::names::{checked, yaml_files};
use crate::runs::RunsState;
pub use plan::{DEFAULT_TZ, Plan};
pub use scheduler::Scheduler;
pub use state::{LastFire, States};

/// Fire times listed with a schedule.
const NEXT_RUNS: usize = 5;
/// Most fire times one preview lists.
const PREVIEW_MAX: usize = 500;

/// Project path of the schedule `name`.
fn file_of(name: &str) -> String {
    format!("{DIR}/{name}.yaml")
}

/// Names of every schedule file, sorted.
pub(crate) async fn names(files: &Arc<Files>) -> Result<Vec<String>, ApiError> {
    yaml_files(files, DIR).await
}

/// The schedule `name`: `Ok(None)` when it doesn't exist, `Err` with its
/// problems when it can't be read.
pub(crate) async fn read(files: &Arc<Files>, name: &str) -> Result<Option<Schedule>, Diagnostics> {
    let bytes = match files.read_opt(&file_of(name)).await {
        Ok(Some(b)) => b,
        Ok(None) => return Ok(None),
        Err(e) => return Err(Diagnostics::from(Diagnostic::error(e.message))),
    };
    parse_schedule_file(&String::from_utf8_lossy(&bytes)).map(Some)
}

/// The plan of `s`.
///
/// # Errors
/// Its pattern or time zone can't be used.
fn plan_of(s: &Schedule) -> Result<Plan, Diagnostics> {
    Plan::new(&s.cron, s.timezone.as_deref().unwrap_or(DEFAULT_TZ))
}

/// When a schedule fires next, as shown in the API.
#[derive(Debug, Default, Serialize, ToSchema)]
pub struct Timing {
    /// The pattern in plain English, e.g. "At 02:00".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Next fire times in the schedule's time zone (RFC 3339 with offset);
    /// empty for a disabled schedule.
    pub next_runs: Vec<String>,
}

/// [`Timing`] of `s` at `now` and the problems of its pattern.
fn timing(s: &Schedule, now: Timestamp) -> (Timing, Diagnostics) {
    match plan_of(s) {
        Ok(p) => {
            let next_runs = if s.enabled {
                p.upcoming(now, NEXT_RUNS)
            } else {
                Vec::new()
            };
            let t = Timing {
                description: Some(p.describe()),
                next_runs,
            };
            (t, Diagnostics::new())
        }
        Err(ds) => (Timing::default(), ds),
    }
}

/// One row of `GET /schedules`.
#[derive(Debug, Serialize, ToSchema)]
pub struct ScheduleSummary {
    /// Schedule name (its file is `schedules/<name>.yaml`).
    pub name: String,
    /// The schedule; `null` when the file can't be read.
    pub schedule: Option<Schedule>,
    /// When it fires next.
    #[serde(flatten)]
    pub timing: Timing,
    /// What it last did.
    pub last: LastFire,
    /// The file has no problems.
    pub ok: bool,
}

/// Answer of `GET /schedules`.
#[derive(Debug, Serialize, ToSchema)]
pub struct ScheduleList {
    /// Every schedule file, by name.
    pub schedules: Vec<ScheduleSummary>,
}

/// The summary of the schedule `name` read from `bytes`, and every
/// problem.
fn summary(
    st: &RunsState,
    name: &str,
    bytes: &[u8],
    now: Timestamp,
) -> (ScheduleSummary, Diagnostics) {
    let (schedule, timing, problems) = match parse_schedule_file(&String::from_utf8_lossy(bytes)) {
        Ok(s) => {
            let (t, ds) = timing(&s, now);
            (Some(s), t, ds)
        }
        Err(ds) => (None, Timing::default(), ds),
    };
    let last = States::new(&st.project.dir).read(name);
    let ok = problems.is_empty();
    let s = ScheduleSummary {
        name: name.to_owned(),
        schedule,
        timing,
        last,
        ok,
    };
    (s, problems)
}

/// Lists the project's schedules with their next fires and last outcome.
#[utoipa::path(get, path = "/schedules", tag = "schedules", operation_id = "list_schedules",
    responses((status = 200, body = ScheduleList)))]
async fn list(State(st): State<RunsState>) -> Result<Json<ScheduleList>, ApiError> {
    let now = Timestamp::now();
    let mut schedules = Vec::new();
    for name in names(&st.files).await? {
        // A file deleted since the listing is just left out.
        if let Some(bytes) = st.files.read_opt(&file_of(&name)).await? {
            schedules.push(summary(&st, &name, &bytes, now).0);
        }
    }
    Ok(Json(ScheduleList { schedules }))
}

/// Answer of `GET /schedules/{name}`.
#[derive(Debug, Serialize, ToSchema)]
pub struct ScheduleDetail {
    /// Name, schedule, timing and last outcome.
    #[serde(flatten)]
    pub summary: ScheduleSummary,
    /// ETag of the file; send it as `If-Match` to save or delete.
    pub etag: String,
    /// Every problem, with lines; empty when it fires as written.
    pub problems: Diagnostics,
}

/// Reads one schedule with its ETag and problems.
#[utoipa::path(get, path = "/schedules/{name}", tag = "schedules", operation_id = "get_schedule",
    params(("name" = String, Path, description = "Schedule name.")),
    responses((status = 200, body = ScheduleDetail)))]
async fn get(
    State(st): State<RunsState>,
    Path(name): Path<String>,
) -> Result<Json<ScheduleDetail>, ApiError> {
    let name = checked("schedule", &name)?;
    let (bytes, etag) = st.files.read_tagged(&file_of(name)).await?;
    let (summary, problems) = summary(&st, name, &bytes, Timestamp::now());
    Ok(Json(ScheduleDetail {
        summary,
        etag,
        problems,
    }))
}

/// Answer of `PUT /schedules/{name}`.
#[derive(Debug, Serialize, ToSchema)]
pub struct SavedSchedule {
    /// Schedule name.
    pub name: String,
    /// ETag of the new file.
    pub etag: String,
}

/// A 422 listing `problems`.
fn invalid(problems: Diagnostics) -> ApiError {
    let first = problems
        .first_error()
        .map(|d| d.summary.clone())
        .unwrap_or_default();
    ApiError {
        status: StatusCode::UNPROCESSABLE_ENTITY,
        code: "invalid_schedule",
        message: format!("The schedule can't be used: {first}"),
        issues: Some(problems),
    }
}

/// Every problem of `s` as it would be saved: its rules, pattern, time
/// zone, and a definition and environment that exist.
async fn problems(files: &Arc<Files>, s: &Schedule) -> Result<Diagnostics, ApiError> {
    let mut out = check_schedule(s);
    if !s.cron.trim().is_empty()
        && let Err(ds) = plan_of(s)
    {
        for d in ds.iter() {
            out.push(d.clone());
        }
    }
    let mut needs = vec![("path", s.path.clone(), "definition")];
    if let Some(env) = &s.env {
        needs.push(("env", format!("env/{env}.yaml"), "environment"));
    }
    for (key, path, what) in needs {
        // A path the rules already refused isn't looked up.
        let found = crate::files::check_path(&path).is_err()
            || out
                .iter()
                .any(|d| d.location.path == Some(KeyPath::root().key(key)))
            || files.read_opt(&path).await?.is_some();
        if !found {
            out.push(
                Diagnostic::error(format!("The {what} \"{path}\" doesn't exist."))
                    .at_path(KeyPath::root().key(key)),
            );
        }
    }
    Ok(out)
}

/// Creates or replaces a schedule. Replacing needs the `If-Match` ETag;
/// a schedule that can't fire as written is refused with every problem.
#[utoipa::path(put, path = "/schedules/{name}", tag = "schedules", operation_id = "save_schedule",
    params(("name" = String, Path, description = "Schedule name."),
        ("If-Match" = Option<String>, Header, description = "ETag from the last read; needed to replace.")),
    request_body = Schedule,
    responses((status = 200, body = SavedSchedule, description = "Replaced."),
        (status = 201, body = SavedSchedule, description = "Created."),
        (status = 202, body = crate::approvals::ApprovalRequest, description = "Queued for production approval.")))]
async fn save(
    State(st): State<RunsState>,
    Extension(caller): Extension<crate::auth::Caller>,
    Extension(approvals): Extension<Arc<crate::approvals::ApprovalStore>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(body): Json<Schedule>,
) -> Result<Response, ApiError> {
    let name = checked("schedule", &name)?;
    let found = problems(&st.files, &body).await?;
    if found.has_errors() {
        return Err(invalid(found));
    }
    let text = serde_saphyr::to_string(&body).map_err(|e| ApiError {
        status: StatusCode::UNPROCESSABLE_ENTITY,
        code: "invalid_schedule",
        message: format!("The schedule can't be written as YAML: {e}"),
        issues: None,
    })?;
    if body
        .env
        .as_deref()
        .is_some_and(|e| e.eq_ignore_ascii_case("prod"))
        && approvals.require_prod_approval()
    {
        let actor = if caller.user.is_empty() {
            "open".to_owned()
        } else {
            caller.user
        };
        let req = approvals
            .submit(
                crate::approvals::ApprovalKind::ScheduleProd,
                format!("Save prod schedule \"{name}\""),
                actor,
                crate::approvals::ApprovalPayload::ScheduleProd {
                    name: name.to_owned(),
                    yaml: text,
                },
            )
            .map_err(crate::approvals::map_err)?;
        return Ok((StatusCode::ACCEPTED, Json(req)).into_response());
    }
    let (created, etag) = st
        .files
        .put(&file_of(name), text.into_bytes(), precondition(&headers))
        .await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    let saved = SavedSchedule {
        name: name.to_owned(),
        etag,
    };
    Ok((status, Json(saved)).into_response())
}

/// Deletes a schedule (needs the `If-Match` ETag) and what it last did.
#[utoipa::path(delete, path = "/schedules/{name}", tag = "schedules", operation_id = "delete_schedule",
    params(("name" = String, Path, description = "Schedule name."),
        ("If-Match" = Option<String>, Header, description = "ETag from the last read.")),
    responses((status = 204, description = "Deleted.")))]
async fn remove(
    State(st): State<RunsState>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    let name = checked("schedule", &name)?;
    st.files
        .remove(&file_of(name), precondition(&headers))
        .await?;
    States::new(&st.project.dir).remove(name);
    Ok(StatusCode::NO_CONTENT)
}

/// Body of `POST /schedules/preview`.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct PreviewSchedule {
    /// Cron pattern.
    pub cron: String,
    /// IANA time zone (default `UTC`).
    #[serde(default)]
    pub timezone: Option<String>,
    /// List fires after this instant (RFC 3339; default now).
    #[serde(default)]
    pub from: Option<String>,
    /// How many fires to list (default 5, at most 500).
    #[serde(default)]
    pub count: Option<usize>,
}

/// Answer of `POST /schedules/preview`.
#[derive(Debug, Serialize, ToSchema)]
pub struct SchedulePreview {
    /// The pattern in plain English.
    pub description: String,
    /// Fire times after `from`, in the time zone (RFC 3339 with offset).
    pub next_runs: Vec<String>,
}

/// Lists when a pattern fires, without saving anything: for the editor
/// and its calendar.
#[utoipa::path(post, path = "/schedules/preview", tag = "schedules", operation_id = "preview_schedule",
    request_body = PreviewSchedule,
    responses((status = 200, body = SchedulePreview)))]
async fn preview(Json(body): Json<PreviewSchedule>) -> Result<Json<SchedulePreview>, ApiError> {
    let tz = body.timezone.as_deref().unwrap_or(DEFAULT_TZ);
    let plan = Plan::new(&body.cron, tz).map_err(invalid)?;
    let from = match body.from.as_deref() {
        None => Timestamp::now(),
        Some(t) => t.parse().map_err(|e| {
            let d = Diagnostic::error(format!(
                "\"{t}\" isn't a time. Write it as RFC 3339, e.g. \"2026-01-01T00:00:00Z\"."
            ))
            .with_detail(format!("from: {e}"))
            .at_path(KeyPath::root().key("from"));
            invalid(Diagnostics::from(d))
        })?,
    };
    let count = body.count.unwrap_or(NEXT_RUNS).min(PREVIEW_MAX);
    Ok(Json(SchedulePreview {
        description: plan.describe(),
        next_runs: plan.upcoming(from, count),
    }))
}

/// Routes of `/schedules`.
pub fn routes(state: RunsState) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(list))
        .routes(routes!(preview))
        .routes(routes!(get, save, remove))
        .with_state(state)
}
