//! `/api/v1/auth/...`: sign in and out, who am I, events tickets and the
//! caller's own API tokens. The guard ([`super::guard`]) has already put
//! the [`Caller`] on every request here except `POST /auth/login`.

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use super::guard::{SESSION_COOKIE, session_or_bearer, store_error, unauthorized};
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

/// Formats the `Set-Cookie` header value for the `httpOnly` browser session cookie.
fn session_cookie(headers: &HeaderMap, value: &str, max_age: Option<u64>) -> String {
    let secure = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|p| p.eq_ignore_ascii_case("https"));
    let mut c = format!("{SESSION_COOKIE}={value}; HttpOnly; SameSite=Lax; Path=/api/v1");
    if let Some(age) = max_age {
        c.push_str(&format!("; Max-Age={age}"));
    }
    if secure {
        c.push_str("; Secure");
    }
    c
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
    headers: HeaderMap,
    Json(body): Json<Login>,
) -> Result<Response, ApiError> {
    if !auth.enabled().map_err(|e| store_error(&e))? {
        return Err(auth_off());
    }
    let signed = auth
        .sign_in(body.user.clone(), body.password.clone())
        .await
        .map_err(|e| store_error(&e))?;
    let (token, expires) = match signed {
        Some(pair) => pair,
        None => {
            if let Some(ldap) = auth.ldap() {
                let id = ldap
                    .authenticate(&body.user, &body.password)
                    .await
                    .map_err(|msg| ApiError {
                        status: StatusCode::BAD_GATEWAY,
                        code: "ldap_error",
                        message: msg,
                        issues: None,
                    })?;
                if let Some(id) = id {
                    auth.issue_external_session(id.user, id.role, id.groups, Via::Ldap)
                        .map_err(|e| store_error(&e))?
                } else {
                    return Err(ApiError {
                        status: StatusCode::UNAUTHORIZED,
                        code: "wrong_login",
                        message: "Wrong user name or password.".into(),
                        issues: None,
                    });
                }
            } else {
                return Err(ApiError {
                    status: StatusCode::UNAUTHORIZED,
                    code: "wrong_login",
                    message: "Wrong user name or password.".into(),
                    issues: None,
                });
            }
        }
    };
    let caller = auth
        .caller(&token)
        .map_err(|e| store_error(&e))?
        .ok_or_else(unauthorized)?;
    let cookie = session_cookie(&headers, &token, None);
    let mut resp = Json(SignedIn {
        token,
        expires: rfc3339(expires),
        user: caller.user,
        role: caller.role,
    })
    .into_response();
    if let Ok(val) = axum::http::HeaderValue::from_str(&cookie) {
        resp.headers_mut().append(header::SET_COOKIE, val);
    }
    Ok(resp)
}

/// `POST /auth/logout`: ends the session sent (bearer or cookie) and clears the cookie; 204 either way.
#[utoipa::path(post, path = "/auth/logout", tag = "auth", operation_id = "sign_out",
    responses((status = 204, description = "Signed out.")))]
async fn logout(State(auth): State<Arc<Auth>>, headers: HeaderMap) -> Response {
    if let Some(token) = session_or_bearer(&headers) {
        auth.sign_out(token);
    }
    let cookie = session_cookie(&headers, "", Some(0));
    let mut resp = StatusCode::NO_CONTENT.into_response();
    if let Ok(val) = axum::http::HeaderValue::from_str(&cookie) {
        resp.headers_mut().append(header::SET_COOKIE, val);
    }
    resp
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

/// OIDC provider metadata advertised by `GET /auth/providers`.
#[derive(Debug, Serialize, ToSchema)]
pub struct OidcProviderInfo {
    /// Display name for the SSO button.
    pub name: String,
    /// Relative URL that begins the OIDC authorization redirect.
    pub start_url: String,
}

/// Answer of `GET /auth/providers`: enabled sign-in methods on this server.
#[derive(Debug, Serialize, ToSchema)]
pub struct AuthProviders {
    /// Whether local password sign-in is enabled.
    pub local: bool,
    /// Configured OIDC provider, if enabled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oidc: Option<OidcProviderInfo>,
    /// Whether LDAP / Active Directory sign-in is enabled.
    pub ldap: bool,
}

/// `GET /auth/providers`: lists enabled authentication providers (open).
#[utoipa::path(get, path = "/auth/providers", tag = "auth", operation_id = "list_auth_providers",
    responses((status = 200, body = AuthProviders)))]
async fn providers(State(auth): State<Arc<Auth>>) -> Result<Json<AuthProviders>, ApiError> {
    let local = auth.has_local_users().map_err(|e| store_error(&e))?;
    let oidc = auth.oidc().map(|p| OidcProviderInfo {
        name: p.display_name().to_owned(),
        start_url: "/api/v1/auth/oidc/start".to_owned(),
    });
    let ldap = auth.ldap().is_some();
    Ok(Json(AuthProviders { local, oidc, ldap }))
}

/// `GET /auth/oidc/start`: redirects the browser to the configured OIDC IdP.
#[utoipa::path(get, path = "/auth/oidc/start", tag = "auth", operation_id = "start_oidc_login",
    responses((status = 302, description = "Redirect to OIDC IdP authorization endpoint."),
        (status = 409, description = "OIDC is not configured.")))]
async fn oidc_start(State(auth): State<Arc<Auth>>) -> Result<Response, ApiError> {
    let Some(oidc) = auth.oidc() else {
        return Err(ApiError {
            status: StatusCode::CONFLICT,
            code: "oidc_not_configured",
            message: "OIDC SSO is not configured on this server.".into(),
            issues: None,
        });
    };
    let url = oidc.start_login().await.map_err(|msg| ApiError {
        status: StatusCode::BAD_GATEWAY,
        code: "oidc_error",
        message: msg,
        issues: None,
    })?;
    Ok((StatusCode::FOUND, [(header::LOCATION, url)]).into_response())
}

/// Query parameters for `GET /auth/oidc/callback`.
#[derive(Debug, Deserialize, IntoParams)]
pub struct OidcCallbackQuery {
    /// Authorization code returned by the OIDC IdP.
    pub code: String,
    /// Opaque anti-CSRF state value issued by `/auth/oidc/start`.
    pub state: String,
}

/// `GET /auth/oidc/callback`: exchanges the authorization code, verifies the
/// ID token against JWKS, and returns a Smeltd bearer session.
#[utoipa::path(get, path = "/auth/oidc/callback", tag = "auth", operation_id = "finish_oidc_login",
    params(OidcCallbackQuery),
    responses((status = 200, body = SignedIn),
        (status = 401, description = "Invalid state, code, or ID token."),
        (status = 409, description = "OIDC is not configured.")))]
async fn oidc_callback(
    State(auth): State<Arc<Auth>>,
    Query(q): Query<OidcCallbackQuery>,
) -> Result<Json<SignedIn>, ApiError> {
    let Some(oidc) = auth.oidc() else {
        return Err(ApiError {
            status: StatusCode::CONFLICT,
            code: "oidc_not_configured",
            message: "OIDC SSO is not configured on this server.".into(),
            issues: None,
        });
    };
    let id = oidc
        .finish_login(&q.code, &q.state)
        .await
        .map_err(|msg| ApiError {
            status: StatusCode::UNAUTHORIZED,
            code: "oidc_failed",
            message: msg,
            issues: None,
        })?;
    let (token, expires) = auth
        .issue_external_session(id.user.clone(), id.role, id.groups, Via::Oidc)
        .map_err(|e| store_error(&e))?;
    Ok(Json(SignedIn {
        token,
        expires: rfc3339(expires),
        user: id.user,
        role: id.role,
    }))
}

/// Routes mounted under `/api/v1`.
pub fn routes(auth: Arc<Auth>) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(me))
        .routes(routes!(providers))
        .routes(routes!(oidc_start))
        .routes(routes!(oidc_callback))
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
