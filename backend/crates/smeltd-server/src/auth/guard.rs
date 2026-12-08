//! The middleware in front of every `/api/v1` route: finds who is asking
//! and whether their role may do it.
//!
//! - Open to all: `GET /version` (Studio's status badge), `POST
//!   /auth/login`, and the worker routes other than `GET /workers` (they
//!   check the worker token themselves).
//! - Viewer: every `GET`, plus checks that change nothing (`POST
//!   /validate`, `POST /fields`, `POST /import/preview`) and the caller's
//!   own session and tokens (`/auth/...`).
//! - Admin: setting and removing secrets.
//! - Editor: everything else (editing files, starting and stopping runs,
//!   schedules, notifications, connections, git).
//!
//! A token goes in `Authorization: Bearer`; a run's events socket may
//! carry a ticket in `?ticket=` instead (see [`super::Auth::ticket`]).

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use super::rbac::{AccessTarget, Permission};
use super::{AccountsError, Auth, Caller, Role, Via};
use crate::error::ApiError;

/// Prefix of the routes the guard is in front of.
const API: &str = "/api/v1";

/// An error with `status`, `code` and `message`.
fn err(status: StatusCode, code: &'static str, message: impl Into<String>) -> ApiError {
    ApiError {
        status,
        code,
        message: message.into(),
        issues: None,
    }
}

/// 500 `auth_store`: the users file can't be used (names the file only).
pub fn store_error(e: &AccountsError) -> ApiError {
    err(
        StatusCode::INTERNAL_SERVER_ERROR,
        "auth_store",
        format!("The users file can't be used: {e}"),
    )
}

/// 401 `unauthorized`.
pub fn unauthorized() -> ApiError {
    err(
        StatusCode::UNAUTHORIZED,
        "unauthorized",
        "Sign in first: send a session or API token as \"Authorization: Bearer <token>\".",
    )
}

/// What a request needs: nothing (open) or at least a role.
fn needs(method: &Method, path: &str) -> Option<Role> {
    let route = path.strip_prefix(API).unwrap_or(path);
    let read = *method == Method::GET || *method == Method::HEAD;
    if route == "/version"
        || (route == "/auth/login" && *method == Method::POST)
        || (read
            && matches!(
                route,
                "/auth/providers" | "/auth/oidc/start" | "/auth/oidc/callback"
            ))
    {
        return None;
    }
    if route.starts_with("/workers/") || (route == "/workers" && *method == Method::POST) {
        return None;
    }
    if route == "/audit"
        || route.starts_with("/audit/")
        || route == "/auth/policies"
        || route == "/tenants"
        || route.starts_with("/tenants/")
        || (route.starts_with("/approvals/") && !read)
    {
        return Some(Role::Admin);
    }
    if read
        || route.starts_with("/auth/")
        || matches!(route, "/validate" | "/fields" | "/import/preview")
    {
        return Some(Role::Viewer);
    }
    if route.starts_with("/secrets/") {
        return Some(Role::Admin);
    }
    Some(Role::Editor)
}

/// Maps `(method, path)` to the granular RBAC [`Permission`] and target
/// resource coordinates (folder path / connection name).
fn classify_access<'a>(
    method: &Method,
    path: &'a str,
    project: Option<&'a str>,
) -> (Permission, AccessTarget<'a>) {
    let route = path.strip_prefix(API).unwrap_or(path);
    let read = *method == Method::GET || *method == Method::HEAD;

    let folder = route
        .strip_prefix("/files/")
        .or_else(|| route.strip_prefix("/history/"))
        .or_else(|| route.strip_prefix("/diff/"))
        .or_else(|| route.strip_prefix("/restore/"));
    let connection = route
        .strip_prefix("/connections/")
        .and_then(|rest| rest.split('/').next())
        .filter(|name| !name.is_empty() && *name != "test");

    let target = AccessTarget {
        project,
        folder,
        connection,
    };

    let permission = if route == "/audit" || route.starts_with("/audit/") {
        Permission::ViewAudit
    } else if route == "/auth/policies" {
        Permission::ManagePolicies
    } else if route == "/tenants"
        || route.starts_with("/tenants/")
        || (route.starts_with("/approvals/") && !read)
    {
        Permission::Admin
    } else if route == "/secrets" && read {
        Permission::ViewSecret
    } else if route.starts_with("/secrets/") {
        Permission::ManageSecret
    } else if route == "/runs" && *method == Method::POST || (route.starts_with("/runs/") && !read)
    {
        Permission::Run
    } else if route.starts_with("/schedules") && !read {
        Permission::Schedule
    } else if route.starts_with("/connections") && !read {
        Permission::ManageConnection
    } else if read
        || route.starts_with("/auth/")
        || matches!(route, "/validate" | "/fields" | "/import/preview")
    {
        Permission::Read
    } else {
        Permission::Edit
    };

    (permission, target)
}

/// Cookie name holding the browser's `httpOnly` session token.
pub const SESSION_COOKIE: &str = "smeltd_session";

/// The bearer token of `req`, if it sent one.
pub fn bearer(req: &axum::http::HeaderMap) -> Option<&str> {
    req.get(header::AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")
        .map(str::trim)
        .filter(|t| !t.is_empty())
}

/// Extracts the session token from the `smeltd_session` `Cookie` header, if present.
pub fn cookie_token(req: &axum::http::HeaderMap) -> Option<&str> {
    for val in req.get_all(header::COOKIE) {
        let Ok(raw) = val.to_str() else { continue };
        for part in raw.split(';') {
            if let Some(tok) = part.trim().strip_prefix(&format!("{SESSION_COOKIE}=")) {
                let tok = tok.trim();
                if !tok.is_empty() {
                    return Some(tok);
                }
            }
        }
    }
    None
}

/// Returns the caller's token from `Authorization: Bearer` or the `smeltd_session` cookie.
pub fn session_or_bearer(req: &axum::http::HeaderMap) -> Option<&str> {
    bearer(req).or_else(|| cookie_token(req))
}

/// The `ticket` query value of a run's events socket request.
fn ticket(req: &Request) -> Option<&str> {
    let route = req.uri().path().strip_prefix(API)?;
    let is_events = route.starts_with("/runs/") && route.ends_with("/events");
    if !is_events || *req.method() != Method::GET {
        return None;
    }
    req.uri()
        .query()?
        .split('&')
        .find_map(|kv| kv.strip_prefix("ticket="))
        .filter(|t| !t.is_empty())
}

/// Who sent `req`, by its bearer token, session cookie, or events ticket.
fn identify(auth: &Auth, req: &Request) -> Result<Option<Caller>, AccountsError> {
    if let Some(token) = session_or_bearer(req.headers()) {
        return auth.caller(token);
    }
    match ticket(req) {
        Some(t) => auth.redeem(t),
        None => Ok(None),
    }
}

/// The middleware: lets `req` through with its [`Caller`] as an extension,
/// or answers 401 (no or unknown token) / 403 (role too low). With no
/// users, everyone passes as an admin ([`Via::Open`]).
pub async fn guard(State(auth): State<Arc<Auth>>, mut req: Request, next: Next) -> Response {
    let Some(need) = needs(req.method(), req.uri().path()) else {
        return next.run(req).await;
    };
    let caller = match auth.enabled() {
        Ok(false) => Caller {
            user: String::new(),
            role: Role::Admin,
            via: Via::Open,
            groups: Vec::new(),
        },
        Ok(true) => match identify(&auth, &req) {
            Ok(Some(caller)) => caller,
            Ok(None) => return unauthorized().into_response(),
            Err(e) => return store_error(&e).into_response(),
        },
        Err(e) => return store_error(&e).into_response(),
    };
    let project = req
        .headers()
        .get("x-smeltd-tenant")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let (permission, target) = classify_access(req.method(), req.uri().path(), project);
    if !auth.rbac().authorize(&caller, permission, &target) {
        let msg = format!(
            "This needs the {need} role (or matching RBAC policy); \"{}\" is {}.",
            caller.user, caller.role
        );
        let mut resp = err(StatusCode::FORBIDDEN, "forbidden", msg).into_response();
        resp.extensions_mut().insert(caller);
        return resp;
    }
    req.extensions_mut().insert(caller.clone());
    let mut resp = next.run(req).await;
    resp.extensions_mut().insert(caller);
    resp
}

#[cfg(test)]
mod tests;
