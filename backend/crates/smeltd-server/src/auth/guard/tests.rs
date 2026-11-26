//! Tests of what each route needs and how callers are found.

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue};

use super::*;

/// The role `method path` needs.
fn need(method: Method, path: &str) -> Option<Role> {
    needs(&method, path)
}

/// Open routes, reads, the caller's own auth routes, writes and secrets.
#[test]
fn roles_per_route() {
    assert_eq!(need(Method::GET, "/api/v1/version"), None);
    assert_eq!(need(Method::POST, "/api/v1/auth/login"), None);
    assert_eq!(need(Method::POST, "/api/v1/workers"), None);
    assert_eq!(need(Method::POST, "/api/v1/workers/w1/claim"), None);
    assert_eq!(need(Method::DELETE, "/api/v1/workers/w1"), None);
    assert_eq!(need(Method::GET, "/api/v1/workers"), Some(Role::Viewer));
    assert_eq!(need(Method::GET, "/api/v1/auth/login"), Some(Role::Viewer));
    assert_eq!(need(Method::GET, "/api/v1/files"), Some(Role::Viewer));
    assert_eq!(need(Method::HEAD, "/api/v1/files"), Some(Role::Viewer));
    assert_eq!(need(Method::GET, "/api/v1/secrets"), Some(Role::Viewer));
    assert_eq!(need(Method::POST, "/api/v1/validate"), Some(Role::Viewer));
    assert_eq!(need(Method::POST, "/api/v1/fields"), Some(Role::Viewer));
    assert_eq!(
        need(Method::POST, "/api/v1/import/preview"),
        Some(Role::Viewer)
    );
    assert_eq!(
        need(Method::POST, "/api/v1/import/apply"),
        Some(Role::Editor)
    );
    assert_eq!(
        need(Method::POST, "/api/v1/auth/tokens"),
        Some(Role::Viewer)
    );
    assert_eq!(
        need(Method::DELETE, "/api/v1/auth/tokens/x"),
        Some(Role::Viewer)
    );
    assert_eq!(need(Method::POST, "/api/v1/runs"), Some(Role::Editor));
    assert_eq!(
        need(Method::PUT, "/api/v1/files/a.yaml"),
        Some(Role::Editor)
    );
    assert_eq!(need(Method::POST, "/api/v1/preview"), Some(Role::Editor));
    assert_eq!(need(Method::PUT, "/api/v1/secrets/A"), Some(Role::Admin));
    assert_eq!(need(Method::DELETE, "/api/v1/secrets/A"), Some(Role::Admin));
}

/// Only `Bearer <non-empty>` counts.
#[test]
fn bearer_header() {
    let mut h = HeaderMap::new();
    assert_eq!(bearer(&h), None);
    h.insert(header::AUTHORIZATION, HeaderValue::from_static("Basic abc"));
    assert_eq!(bearer(&h), None);
    h.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer  "));
    assert_eq!(bearer(&h), None);
    h.insert(
        header::AUTHORIZATION,
        HeaderValue::from_static("Bearer tok "),
    );
    assert_eq!(bearer(&h), Some("tok"));
}

/// A request `method uri`.
fn request(method: Method, uri: &str) -> Request {
    Request::builder()
        .method(method)
        .uri(uri)
        .body(Body::empty())
        .expect("request")
}

/// Tickets only count on a run's events socket.
#[test]
fn ticket_query() {
    let t = |m, u: &str| ticket(&request(m, u)).map(str::to_owned);
    let events = "/api/v1/runs/r1/events?x=1&ticket=abc";
    assert_eq!(t(Method::GET, events), Some("abc".into()));
    assert_eq!(t(Method::POST, events), None);
    assert_eq!(t(Method::GET, "/api/v1/runs/r1?ticket=abc"), None);
    assert_eq!(t(Method::GET, "/api/v1/runs/r1/events?ticket="), None);
    assert_eq!(t(Method::GET, "/api/v1/runs/r1/events"), None);
    assert_eq!(t(Method::GET, "/runs/r1/events?ticket=abc"), None);
}

/// A broken users file is a 500 that names the file and nothing more.
#[test]
fn store_errors() {
    let e = store_error(&AccountsError::BadFile("/u.json".into(), "eof".into()));
    assert_eq!(e.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(e.code, "auth_store");
    assert!(e.message.contains("/u.json"), "{}", e.message);
    assert_eq!(unauthorized().status, StatusCode::UNAUTHORIZED);
}
