//! Secret API: the server's encrypted secret store, write-only. Names can
//! be listed, values set and removed, but a value never leaves the
//! server: runs read them through `${secret:NAME}`.
//!
//! Routes under `/api/v1`:
//! - `GET /secrets`: names of the stored secrets, sorted
//! - `PUT /secrets/{name}` `{ "value": "..." }`: stores it (201 new,
//!   200 replaced); the answer holds the name only
//! - `DELETE /secrets/{name}`: 204 once removed

#[cfg(test)]
mod tests;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, put};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};
use smeltd_engine::secrets::{SecretError, SecretStore, StoreLocation};
use smeltd_spec::vars::is_identifier;
use tokio::sync::Mutex;

use crate::error::ApiError;

/// Serialises changes: each reads the store file, changes it and writes
/// it back, so two at once would lose one.
static CHANGES: Mutex<()> = Mutex::const_new(());

/// 500 `secret_store` for `e`, naming the file but never a value.
fn store_error(at: &StoreLocation, e: &SecretError) -> ApiError {
    ApiError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        code: "secret_store",
        message: format!("The secret store {} can't be used: {e}", at.file.display()),
        issues: None,
    }
}

/// `name` when it can name a secret, else 400 `invalid_name`.
fn checked(name: &str) -> Result<&str, ApiError> {
    if is_identifier(name) {
        return Ok(name);
    }
    Err(ApiError {
        status: StatusCode::BAD_REQUEST,
        code: "invalid_name",
        message: format!(
            "\"{name}\" can't name a secret. Use letters, digits and \"_\", and don't start with a digit."
        ),
        issues: None,
    })
}

/// Runs `f` on the store at `at` off the async threads, opened for
/// writing when `write`.
async fn with_store<T: Send + 'static>(
    at: &StoreLocation,
    write: bool,
    f: impl FnOnce(&mut SecretStore) -> Result<T, SecretError> + Send + 'static,
) -> Result<T, ApiError> {
    let loc = at.clone();
    let done = tokio::task::spawn_blocking(move || {
        let mut store = loc.open(write)?;
        f(&mut store)
    })
    .await
    .map_err(|e| ApiError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        code: "internal",
        message: format!("The secret store task failed: {e}"),
        issues: None,
    })?;
    done.map_err(|e| store_error(at, &e))
}

/// `GET /secrets`: names only.
async fn list(State(at): State<StoreLocation>) -> Result<Json<Value>, ApiError> {
    let names = with_store(&at, false, |s| {
        Ok(s.names().map(str::to_owned).collect::<Vec<_>>())
    })
    .await?;
    Ok(Json(json!({ "secrets": names })))
}

/// Body of `PUT /secrets/{name}`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SetBody {
    /// The secret value, stored encrypted.
    value: String,
}

/// `PUT /secrets/{name}`: stores the value; 201 when new, 200 replaced.
async fn set(
    State(at): State<StoreLocation>,
    Path(name): Path<String>,
    Json(body): Json<SetBody>,
) -> Result<Response, ApiError> {
    let name = checked(&name)?.to_owned();
    let _one = CHANGES.lock().await;
    let key = name.clone();
    let created = with_store(&at, true, move |s| {
        let created = !s.names().any(|n| n == key);
        s.set(&key, &body.value)?;
        s.save()?;
        Ok(created)
    })
    .await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(json!({ "name": name }))).into_response())
}

/// `DELETE /secrets/{name}`: 204 once removed, 404 when not stored.
async fn remove(
    State(at): State<StoreLocation>,
    Path(name): Path<String>,
) -> Result<StatusCode, ApiError> {
    let name = checked(&name)?.to_owned();
    let _one = CHANGES.lock().await;
    let key = name.clone();
    let removed = with_store(&at, false, move |s| {
        let removed = s.remove(&key);
        if removed {
            s.save()?;
        }
        Ok(removed)
    })
    .await?;
    if removed {
        return Ok(StatusCode::NO_CONTENT);
    }
    Err(ApiError {
        status: StatusCode::NOT_FOUND,
        code: "not_found",
        message: format!("There is no secret \"{name}\"."),
        issues: None,
    })
}

/// Routes mounted under `/api/v1`.
pub fn routes(at: StoreLocation) -> Router {
    Router::new()
        .route("/secrets", get(list))
        .route("/secrets/{name}", put(set).delete(remove))
        .with_state(at)
}
