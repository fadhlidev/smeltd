//! Notifications: `notifications/<name>.yaml` files that send a webhook
//! (Slack, Teams, a WhatsApp gateway or any HTTP service) or an email when
//! a run ends the way they ask for (see [`smeltd_spec::notification`]).
//!
//! The routes read, write and delete those files (ETag rules of the file
//! API) and send a test; [`notifier`] sends them when runs end, [`render`]
//! fills in what they say and [`state`] keeps what each last sent under
//! `.smeltd/notifications/`. Files hold only `${secret:NAME}` references,
//! so the API never shows a secret value.

pub mod notifier;
pub mod render;
pub mod state;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use smeltd_core::{Diagnostic, Diagnostics};
use smeltd_engine::secrets::Secrets;
use smeltd_spec::notification::{
    DIR, Event, Notification, check_notification, parse_notification_file,
};
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ApiError;
use crate::files::{Files, precondition};
use crate::names::{checked, yaml_files};
use crate::runs::RunsState;
pub use notifier::Notifier;
pub use render::Facts;
pub use state::{Deliveries, LastSent};

/// Project path of the notification `name`.
fn file_of(name: &str) -> String {
    format!("{DIR}/{name}.yaml")
}

/// Names of every notification file, sorted.
pub(crate) async fn names(files: &Arc<Files>) -> Result<Vec<String>, ApiError> {
    yaml_files(files, DIR).await
}

/// The notification `name`: `Ok(None)` when it doesn't exist, `Err` with
/// its problems when it can't be read.
pub(crate) async fn read(
    files: &Arc<Files>,
    name: &str,
) -> Result<Option<Notification>, Diagnostics> {
    let bytes = match files.read_opt(&file_of(name)).await {
        Ok(Some(b)) => b,
        Ok(None) => return Ok(None),
        Err(e) => return Err(Diagnostics::from(Diagnostic::error(e.message))),
    };
    parse_notification_file(&String::from_utf8_lossy(&bytes)).map(Some)
}

/// One row of `GET /notifications`.
#[derive(Debug, Serialize, ToSchema)]
pub struct NotificationSummary {
    /// Notification name (its file is `notifications/<name>.yaml`).
    pub name: String,
    /// The notification; `null` when the file can't be read.
    pub notification: Option<Notification>,
    /// What it last sent.
    pub last: LastSent,
    /// The file has no problems.
    pub ok: bool,
}

/// Answer of `GET /notifications`.
#[derive(Debug, Serialize, ToSchema)]
pub struct NotificationList {
    /// Every notification file, by name.
    pub notifications: Vec<NotificationSummary>,
}

/// The summary of notification `name` read from `bytes`, and its problems.
fn summary(st: &RunsState, name: &str, bytes: &[u8]) -> (NotificationSummary, Diagnostics) {
    let (notification, problems) = match parse_notification_file(&String::from_utf8_lossy(bytes)) {
        Ok(n) => (Some(n), Diagnostics::new()),
        Err(ds) => (None, ds),
    };
    let s = NotificationSummary {
        name: name.to_owned(),
        notification,
        last: Deliveries::new(&st.project.dir).read(name),
        ok: problems.is_empty(),
    };
    (s, problems)
}

/// Lists the project's notifications with what each last sent.
#[utoipa::path(get, path = "/notifications", tag = "notifications",
    operation_id = "list_notifications",
    responses((status = 200, body = NotificationList)))]
async fn list(State(st): State<RunsState>) -> Result<Json<NotificationList>, ApiError> {
    let mut notifications = Vec::new();
    for name in names(&st.files).await? {
        // A file deleted since the listing is just left out.
        if let Some(bytes) = st.files.read_opt(&file_of(&name)).await? {
            notifications.push(summary(&st, &name, &bytes).0);
        }
    }
    Ok(Json(NotificationList { notifications }))
}

/// Answer of `GET /notifications/{name}`.
#[derive(Debug, Serialize, ToSchema)]
pub struct NotificationDetail {
    /// Name, notification and what it last sent.
    #[serde(flatten)]
    pub summary: NotificationSummary,
    /// ETag of the file; send it as `If-Match` to save or delete.
    pub etag: String,
    /// Every problem, with lines; empty when it can be sent as written.
    pub problems: Diagnostics,
}

/// Reads one notification with its ETag and problems.
#[utoipa::path(get, path = "/notifications/{name}", tag = "notifications",
    operation_id = "get_notification",
    params(("name" = String, Path, description = "Notification name.")),
    responses((status = 200, body = NotificationDetail)))]
async fn get(
    State(st): State<RunsState>,
    Path(name): Path<String>,
) -> Result<Json<NotificationDetail>, ApiError> {
    let name = checked("notification", &name)?;
    let (bytes, etag) = st.files.read_tagged(&file_of(name)).await?;
    let (summary, problems) = summary(&st, name, &bytes);
    Ok(Json(NotificationDetail {
        summary,
        etag,
        problems,
    }))
}

/// Answer of `PUT /notifications/{name}`.
#[derive(Debug, Serialize, ToSchema)]
pub struct SavedNotification {
    /// Notification name.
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
        code: "invalid_notification",
        message: format!("The notification can't be used: {first}"),
        issues: Some(problems),
    }
}

/// Creates or replaces a notification. Replacing needs the `If-Match`
/// ETag; one that breaks a rule (e.g. a password that isn't
/// `${secret:NAME}`) is refused with every problem.
#[utoipa::path(put, path = "/notifications/{name}", tag = "notifications",
    operation_id = "save_notification",
    params(("name" = String, Path, description = "Notification name."),
        ("If-Match" = Option<String>, Header, description = "ETag from the last read; needed to replace.")),
    request_body = Notification,
    responses((status = 200, body = SavedNotification, description = "Replaced."),
        (status = 201, body = SavedNotification, description = "Created.")))]
async fn save(
    State(st): State<RunsState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(body): Json<Notification>,
) -> Result<Response, ApiError> {
    let name = checked("notification", &name)?;
    let found = check_notification(&body);
    if found.has_errors() {
        return Err(invalid(found));
    }
    let text = serde_saphyr::to_string(&body).map_err(|e| ApiError {
        status: StatusCode::UNPROCESSABLE_ENTITY,
        code: "invalid_notification",
        message: format!("The notification can't be written as YAML: {e}"),
        issues: None,
    })?;
    let (created, etag) = st
        .files
        .put(&file_of(name), text.into_bytes(), precondition(&headers))
        .await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    let saved = SavedNotification {
        name: name.to_owned(),
        etag,
    };
    Ok((status, Json(saved)).into_response())
}

/// Deletes a notification (needs the `If-Match` ETag) and what it last
/// sent.
#[utoipa::path(delete, path = "/notifications/{name}", tag = "notifications",
    operation_id = "delete_notification",
    params(("name" = String, Path, description = "Notification name."),
        ("If-Match" = Option<String>, Header, description = "ETag from the last read.")),
    responses((status = 204, description = "Deleted.")))]
async fn remove(
    State(st): State<RunsState>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    let name = checked("notification", &name)?;
    st.files
        .remove(&file_of(name), precondition(&headers))
        .await?;
    Deliveries::new(&st.project.dir).remove(name);
    Ok(StatusCode::NO_CONTENT)
}

/// Body of `POST /notifications/test`.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct TestNotification {
    /// The notification to send, saved or not.
    pub notification: Notification,
    /// How the made-up run ended (default `failed`).
    #[serde(default)]
    pub event: Option<Event>,
    /// Name it is sent as, `${notification.name}` (default `test`).
    #[serde(default)]
    pub name: Option<String>,
}

/// Answer of `POST /notifications/test`.
#[derive(Debug, Serialize, ToSchema)]
pub struct TestSent {
    /// Whether the service or mail server took it.
    pub ok: bool,
    /// Why it couldn't be sent, secrets shown as `***`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Sends a notification now about a made-up run, so its settings can be
/// tried before saving. Whether it got through is in the answer.
#[utoipa::path(post, path = "/notifications/test", tag = "notifications",
    operation_id = "test_notification",
    request_body = TestNotification,
    responses((status = 200, body = TestSent)))]
async fn test(
    State(st): State<RunsState>,
    Json(body): Json<TestNotification>,
) -> Result<Json<TestSent>, ApiError> {
    let found = check_notification(&body.notification);
    if found.has_errors() {
        return Err(invalid(found));
    }
    let secrets = Secrets::for_run(std::env::vars(), &st.secrets).map_err(|e| ApiError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        code: "secret_store",
        message: format!("Can't open the secret store: {e}"),
        issues: None,
    })?;
    let facts = Facts::sample(body.event.unwrap_or(Event::Failed));
    let name = body.name.as_deref().unwrap_or("test");
    let sent = notifier::deliver(&body.notification, name, &facts, &secrets).await;
    Ok(Json(TestSent {
        ok: sent.is_ok(),
        error: sent.err(),
    }))
}

/// Routes of `/notifications`.
pub fn routes(state: RunsState) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(list))
        .routes(routes!(test))
        .routes(routes!(get, save, remove))
        .with_state(state)
}
