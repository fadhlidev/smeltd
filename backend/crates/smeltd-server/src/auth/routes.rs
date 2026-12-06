//! `/api/v1/auth/...`: sign in and out, who am I, events tickets and the
//! caller's own API tokens. The guard ([`super::guard`]) has already put
//! the [`Caller`] on every request here except `POST /auth/login`.

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use super::guard::{bearer, store_error, unauthorized};
use super::{Auth, Caller, Role, Via};
use crate::error::ApiError;

/// 409 `auth_off`: there are no users, so there is nothing to sign in to.
fn auth_off() -> ApiError {
    ApiError {
        status: StatusCode::CONFLICT,
        code: "auth_off",
        message: "Sign-in is off: this server has no users. Add one with `smeltd user add`.".into(),
        issues: None,
    }
}

/// RFC 3339 (seconds, UTC) of `t`.
fn rfc3339(t: std::time::SystemTime) -> String {
    chrono::DateTime::<chrono::Utc>::from(t).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// Answer of `GET /auth/me`.
#[derive(Debug, Serialize, ToSchema)]
pub struct Me {
    /// Whether this server asks to sign in (it has users).
    pub enabled: bool,
    /// User name; absent while sign-in is off.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    /// What the caller may do (`admin` while sign-in is off).
    pub role: Role,
}

/// `GET /auth/me`: who is asking.
#[utoipa::path(get, path = "/auth/me", tag = "auth", operation_id = "who_am_i",
    responses((status = 200, body = Me)))]
async fn me(Extension(caller): Extension<Caller>) -> Json<Me> {
    let enabled = caller.via != Via::Open;
    Json(Me {
        enabled,
        user: enabled.then_some(caller.user),
        role: caller.role,
    })
}

/// Body of `POST /auth/login`.
#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct Login {
    /// User name.
    pub user: String,
    /// Their password.
    pub password: String,
}

/// Answer of `POST /auth/login`.
#[derive(Serialize, ToSchema)]
pub struct SignedIn {
    /// Session token: send it as `Authorization: Bearer <token>`.
    pub token: String,
    /// When it stops working (RFC 3339).
    pub expires: String,
    /// User name.
    pub user: String,
    /// Their role.
    pub role: Role,
}

/// `POST /auth/login`: a session token for a right user and password; 401
/// otherwise (the same answer for an unknown user and a wrong password).
#[utoipa::path(post, path = "/auth/login", tag = "auth", operation_id = "sign_in",
    request_body = Login,
    responses((status = 200, body = SignedIn),
        (status = 401, description = "Wrong user or password."),
        (status = 409, description = "Sign-in is off (no users).")))]
async fn login(
    State(auth): State<Arc<Auth>>,
    Json(body): Json<Login>,
) -> Result<Json<SignedIn>, ApiError> {
    if !auth.enabled().map_err(|e| store_error(&e))? {
        return Err(auth_off());
    }
    let signed = auth
        .sign_in(body.user, body.password)
        .await
        .map_err(|e| store_error(&e))?;
    let Some((token, expires)) = signed else {
        return Err(ApiError {
            status: StatusCode::UNAUTHORIZED,
            code: "wrong_login",
            message: "Wrong user name or password.".into(),
            issues: None,
        });
    };
    let caller = auth
        .caller(&token)
        .map_err(|e| store_error(&e))?
        .ok_or_else(unauthorized)?;
    Ok(Json(SignedIn {
        token,
        expires: rfc3339(expires),
        user: caller.user,
        role: caller.role,
    }))
}

/// `POST /auth/logout`: ends the session sent; 204 either way.
#[utoipa::path(post, path = "/auth/logout", tag = "auth", operation_id = "sign_out",
    responses((status = 204, description = "Signed out.")))]
async fn logout(State(auth): State<Arc<Auth>>, headers: HeaderMap) -> StatusCode {
    if let Some(token) = bearer(&headers) {
        auth.sign_out(token);
    }
    StatusCode::NO_CONTENT
}

/// Answer of `POST /auth/ticket`.
#[derive(Serialize, ToSchema)]
pub struct Ticket {
    /// One-use ticket, good for a minute: `?ticket=` on a run's events socket.
    pub ticket: String,
}

/// `POST /auth/ticket`: a one-use ticket for a run's events socket; 409
/// while sign-in is off (the socket needs none then).
#[utoipa::path(post, path = "/auth/ticket", tag = "auth", operation_id = "events_ticket",
    responses((status = 200, body = Ticket),
        (status = 409, description = "Sign-in is off (no users).")))]
async fn ticket(
    State(auth): State<Arc<Auth>>,
    Extension(caller): Extension<Caller>,
) -> Result<Json<Ticket>, ApiError> {
    let user = signed_in(&caller)?;
    let ticket = auth.ticket(user).map_err(|e| store_error(&e))?;
    Ok(Json(Ticket { ticket }))
}

/// One API token, as listed (never the token itself).
#[derive(Debug, Serialize, ToSchema)]
pub struct TokenView {
    /// Id, to remove it.
    pub id: String,
    /// What it is for.
    pub name: String,
    /// When it was made (RFC 3339).
    pub created: String,
}

/// Answer of `GET /auth/tokens`.
#[derive(Debug, Serialize, ToSchema)]
pub struct TokenList {
    /// The caller's API tokens, oldest first.
    pub tokens: Vec<TokenView>,
}

/// The real user behind `caller`, or 409 while sign-in is off.
fn signed_in(caller: &Caller) -> Result<&str, ApiError> {
    if caller.via == Via::Open {
        return Err(auth_off());
    }
    Ok(&caller.user)
}

/// `GET /auth/tokens`: the caller's API tokens.
#[utoipa::path(get, path = "/auth/tokens", tag = "auth", operation_id = "list_api_tokens",
    responses((status = 200, body = TokenList)))]
async fn list_tokens(
    State(auth): State<Arc<Auth>>,
    Extension(caller): Extension<Caller>,
) -> Result<Json<TokenList>, ApiError> {
    let user = signed_in(&caller)?;
    let accounts = auth.accounts().map_err(|e| store_error(&e))?;
    let tokens = accounts
        .tokens(Some(user))
        .into_iter()
        .map(|t| TokenView {
            id: t.id.clone(),
            name: t.name.clone(),
            created: t.created.clone(),
        })
        .collect();
    Ok(Json(TokenList { tokens }))
}

/// Body of `POST /auth/tokens`.
#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct NewToken {
    /// What it is for, e.g. `ci-nightly`.
    pub name: String,
}

/// Answer of `POST /auth/tokens`: the only time the token is shown.
#[derive(Serialize, ToSchema)]
pub struct MadeToken {
    /// Id, to remove it.
    pub id: String,
    /// What it is for.
    pub name: String,
    /// The token: send it as `Authorization: Bearer <token>`. Shown once.
    pub token: String,
}

/// `POST /auth/tokens`: a new API token acting as the caller.
#[utoipa::path(post, path = "/auth/tokens", tag = "auth", operation_id = "create_api_token",
    request_body = NewToken,
    responses((status = 201, body = MadeToken)))]
async fn create_token(
    State(auth): State<Arc<Auth>>,
    Extension(caller): Extension<Caller>,
    Json(body): Json<NewToken>,
) -> Result<(StatusCode, Json<MadeToken>), ApiError> {
    let user = signed_in(&caller)?.to_owned();
    let made = auth.change(move |a| a.add_token(&user, &body.name)).await;
    let (token, secret) = made.map_err(|e| match e {
        super::AccountsError::NoTokenName => ApiError {
            status: StatusCode::BAD_REQUEST,
            code: "invalid_request",
            message: e.to_string(),
            issues: None,
        },
        e => store_error(&e),
    })?;
    let made = MadeToken {
        id: token.id,
        name: token.name,
        token: secret,
    };
    Ok((StatusCode::CREATED, Json(made)))
}

/// `DELETE /auth/tokens/{id}`: removes one of the caller's API tokens.
#[utoipa::path(delete, path = "/auth/tokens/{id}", tag = "auth", operation_id = "delete_api_token",
    params(("id" = String, Path, description = "Token id.")),
    responses((status = 204, description = "Removed.")))]
async fn delete_token(
    State(auth): State<Arc<Auth>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let user = signed_in(&caller)?.to_owned();
    let removed = auth.change(move |a| a.remove_token(&id, Some(&user))).await;
    removed.map_err(|e| match e {
        super::AccountsError::NoToken(_) => ApiError {
            status: StatusCode::NOT_FOUND,
            code: "not_found",
            message: e.to_string(),
            issues: None,
        },
        e => store_error(&e),
    })?;
    Ok(StatusCode::NO_CONTENT)
}

/// `GET /auth/policies`: returns the active granular RBAC policy (Admin only).
#[utoipa::path(get, path = "/auth/policies", tag = "auth", operation_id = "get_rbac_policy",
    responses((status = 200, body = super::rbac::RbacPolicy)))]
async fn get_policies(State(auth): State<Arc<Auth>>) -> Json<super::rbac::RbacPolicy> {
    Json(auth.rbac().get())
}

/// `PUT /auth/policies`: replaces and validates the active granular RBAC policy (Admin only).
#[utoipa::path(put, path = "/auth/policies", tag = "auth", operation_id = "set_rbac_policy",
    request_body = super::rbac::RbacPolicy,
    responses((status = 200, body = super::rbac::RbacPolicy),
        (status = 400, description = "Invalid RBAC policy rule or glob pattern.")))]
async fn set_policies(
    State(auth): State<Arc<Auth>>,
    Json(policy): Json<super::rbac::RbacPolicy>,
) -> Result<Json<super::rbac::RbacPolicy>, ApiError> {
    auth.rbac().set(policy.clone()).map_err(|msg| ApiError {
        status: StatusCode::BAD_REQUEST,
        code: "invalid_policy",
        message: msg,
        issues: None,
    })?;
    Ok(Json(policy))
}

/// Routes mounted under `/api/v1`.
pub fn routes(auth: Arc<Auth>) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(me))
        .routes(routes!(login))
        .routes(routes!(logout))
        .routes(routes!(ticket))
        .routes(routes!(list_tokens, create_token))
        .routes(routes!(delete_token))
        .routes(routes!(get_policies, set_policies))
        .with_state(auth)
}

#[cfg(test)]
mod tests;
