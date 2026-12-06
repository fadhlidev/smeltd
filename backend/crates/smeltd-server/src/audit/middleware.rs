//! Axum middleware recording mutating `/api/v1` calls and all authentication
//! / authorization denials into [`AuditLog`].

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{Method, StatusCode};
use axum::middleware::Next;
use axum::response::Response;

use super::store::{AuditEvent, AuditLog, AuditOutcome};
use crate::auth::{Caller, Via};

/// Prefix stripped from `/api/v1/...` routes when deriving semantic actions.
const API: &str = "/api/v1";

/// Middleware wrapping `/api/v1` routes (layered outside [`crate::auth::guard`]).
///
/// Records:
/// - Every mutating HTTP request (`POST`, `PUT`, `PATCH`, `DELETE`), excluding
///   read-only validation/preview helpers (`/validate`, `/fields`, `/import/preview`),
/// - Every `401 Unauthorized` or `403 Forbidden` response (including on `GET`).
pub async fn middleware(State(log): State<Arc<AuditLog>>, req: Request, next: Next) -> Response {
    let method = req.method().clone();
    let path = req.uri().path().to_owned();
    let tenant = req
        .headers()
        .get("x-smeltd-tenant")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let resp = next.run(req).await;
    let status = resp.status();
    let route = path.strip_prefix(API).unwrap_or(&path);

    let is_denied = status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN;
    let is_mutating = matches!(
        method,
        Method::POST | Method::PUT | Method::PATCH | Method::DELETE
    ) && !matches!(route, "/validate" | "/fields" | "/import/preview");

    if !is_denied && !is_mutating {
        return resp;
    }

    let (actor, auth_via) = match resp.extensions().get::<Caller>() {
        Some(c) => {
            let via = match c.via {
                Via::Open => "open",
                Via::Session => "session",
                Via::Token => "token",
                Via::Oidc => "oidc",
                Via::Ldap => "ldap",
            };
            let actor = if c.user.is_empty() {
                via.to_owned()
            } else {
                c.user.clone()
            };
            (actor, via.to_owned())
        }
        None => ("anonymous".to_owned(), "anonymous".to_owned()),
    };

    let outcome = if is_denied {
        AuditOutcome::Denied
    } else if status.is_success() || status.is_redirection() {
        AuditOutcome::Allowed
    } else {
        AuditOutcome::Error
    };

    let action = classify_action(&method, route);
    let event = AuditEvent::new(
        tenant,
        actor,
        auth_via,
        action,
        route.to_owned(),
        outcome,
        status.as_u16(),
        Some(method.to_string()),
    );
    log.record(&event);
    resp
}

/// Maps `(method, route)` to a concise dot-separated audit action name.
fn classify_action(method: &Method, route: &str) -> String {
    if route == "/auth/login" {
        return "auth.login".to_owned();
    }
    if route == "/auth/logout" {
        return "auth.logout".to_owned();
    }
    if route.starts_with("/auth/tokens") {
        return match *method {
            Method::POST => "auth.token_create".to_owned(),
            Method::DELETE => "auth.token_revoke".to_owned(),
            _ => "auth.token_access".to_owned(),
        };
    }
    if route.starts_with("/secrets") {
        return match *method {
            Method::PUT => "secret.set".to_owned(),
            Method::DELETE => "secret.delete".to_owned(),
            _ => "secret.access".to_owned(),
        };
    }
    if route.starts_with("/files") {
        return match *method {
            Method::PUT => "file.write".to_owned(),
            Method::PATCH => "file.rename".to_owned(),
            Method::DELETE => "file.delete".to_owned(),
            _ => "file.access".to_owned(),
        };
    }
    if route.starts_with("/runs") {
        return if *method == Method::POST && route == "/runs" {
            "run.start".to_owned()
        } else if route.ends_with("/cancel") {
            "run.cancel".to_owned()
        } else {
            format!("run.{}", method.as_str().to_ascii_lowercase())
        };
    }
    if route.starts_with("/schedules") {
        return format!("schedule.{}", method.as_str().to_ascii_lowercase());
    }
    if route.starts_with("/connections") {
        return format!("connection.{}", method.as_str().to_ascii_lowercase());
    }
    if route.starts_with("/audit") {
        return "audit.access".to_owned();
    }
    let resource = route
        .trim_start_matches('/')
        .split('/')
        .next()
        .unwrap_or("api");
    format!("{resource}.{}", method.as_str().to_ascii_lowercase())
}
