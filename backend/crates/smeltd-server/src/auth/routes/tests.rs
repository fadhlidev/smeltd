//! The auth routes and the guard through the whole router.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::auth::{Accounts, Auth, Role};
use crate::test_util::{app_auth, temp_dir};

/// Password of every test user.
const PASS: &str = "correct horse";

/// A project with users `ana` (admin), `eve` (editor) and `vic` (viewer),
/// or none when `users` is false.
struct Site {
    /// Project folder.
    dir: std::path::PathBuf,
    /// Users the router reads.
    auth: Arc<Auth>,
}

impl Site {
    /// A fresh site named after the test.
    fn new(name: &str, users: bool) -> Self {
        let dir = temp_dir(name);
        let file = temp_dir(&format!("{name}-users")).join("users.json");
        if users {
            let mut a = Accounts::default();
            for (n, r) in [
                ("ana", Role::Admin),
                ("eve", Role::Editor),
                ("vic", Role::Viewer),
            ] {
                a.add_user(n, PASS, r).expect("user");
            }
            a.save(&file).expect("save");
        }
        Self {
            dir,
            auth: Arc::new(Auth::new(file)),
        }
    }

    /// Sends `method uri` with `body` and the bearer `token`.
    async fn send(
        &self,
        method: Method,
        uri: &str,
        body: Option<Value>,
        token: Option<&str>,
    ) -> (StatusCode, Value) {
        let mut req = Request::builder().method(method).uri(uri);
        if let Some(t) = token {
            req = req.header("authorization", format!("Bearer {t}"));
        }
        let body = match body {
            Some(b) => {
                req = req.header("content-type", "application/json");
                Body::from(b.to_string())
            }
            None => Body::empty(),
        };
        let app = app_auth(&self.dir, Arc::clone(&self.auth));
        let res = app
            .oneshot(req.body(body).expect("request"))
            .await
            .expect("infallible");
        let status = res.status();
        let bytes = res.into_body().collect().await.expect("body").to_bytes();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    /// Signs `user` in and returns the session token.
    async fn login(&self, user: &str) -> String {
        let body = json!({ "user": user, "password": PASS });
        let (status, b) = self
            .send(Method::POST, "/api/v1/auth/login", Some(body), None)
            .await;
        assert_eq!(status, StatusCode::OK, "{b}");
        b["token"].as_str().expect("token").to_owned()
    }
}

/// With no users everyone may do everything and sign-in answers 409.
#[tokio::test]
async fn open_without_users() {
    let s = Site::new("auth-open", false);
    let (status, b) = s.send(Method::GET, "/api/v1/auth/me", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(b, json!({ "enabled": false, "role": "admin" }));
    let (status, _) = s.send(Method::GET, "/api/v1/files", None, None).await;
    assert_eq!(status, StatusCode::OK);
    let body = json!({ "user": "ana", "password": PASS });
    let (status, b) = s
        .send(Method::POST, "/api/v1/auth/login", Some(body), None)
        .await;
    assert_eq!(
        (status, b["error"]["code"].clone()),
        (StatusCode::CONFLICT, json!("auth_off"))
    );
    let (status, b) = s.send(Method::GET, "/api/v1/auth/tokens", None, None).await;
    assert_eq!(
        (status, b["error"]["code"].clone()),
        (StatusCode::CONFLICT, json!("auth_off"))
    );
    let (status, b) = s
        .send(
            Method::POST,
            "/api/v1/auth/tokens",
            Some(json!({ "name": "x" })),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{b}");
    let (status, _) = s
        .send(Method::DELETE, "/api/v1/auth/tokens/x", None, None)
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, _) = s
        .send(Method::POST, "/api/v1/auth/ticket", None, None)
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
}

/// With users: 401 without a token, the same 401 for a wrong user or
/// password (never echoing it), and a session after signing in.
#[tokio::test]
async fn sign_in_and_out() {
    let s = Site::new("auth-login", true);
    let (status, b) = s.send(Method::GET, "/api/v1/files", None, None).await;
    assert_eq!(
        (status, b["error"]["code"].clone()),
        (StatusCode::UNAUTHORIZED, json!("unauthorized"))
    );
    let (status, _) = s.send(Method::GET, "/api/v1/version", None, None).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = s.send(Method::GET, "/healthz", None, None).await;
    assert_eq!(status, StatusCode::OK);

    for (user, password) in [("ana", "wrong horse"), ("zed", PASS)] {
        let body = json!({ "user": user, "password": password });
        let (status, b) = s
            .send(Method::POST, "/api/v1/auth/login", Some(body), None)
            .await;
        assert_eq!(
            (status, b["error"]["code"].clone()),
            (StatusCode::UNAUTHORIZED, json!("wrong_login"))
        );
        assert!(!b.to_string().contains(password), "{b}");
    }

    let body = json!({ "user": "eve", "password": PASS });
    let (status, b) = s
        .send(Method::POST, "/api/v1/auth/login", Some(body), None)
        .await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(
        (b["user"].clone(), b["role"].clone()),
        (json!("eve"), json!("editor"))
    );
    assert!(
        b["expires"].as_str().expect("expires").ends_with('Z'),
        "{b}"
    );
    let token = b["token"].as_str().expect("token");
    let (status, b) = s
        .send(Method::GET, "/api/v1/auth/me", None, Some(token))
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        b,
        json!({ "enabled": true, "user": "eve", "role": "editor" })
    );

    let (status, _) = s
        .send(Method::POST, "/api/v1/auth/logout", None, Some(token))
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = s
        .send(Method::GET, "/api/v1/auth/me", None, Some(token))
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = s
        .send(Method::POST, "/api/v1/auth/logout", None, Some("nope"))
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

/// Viewers read, editors write files, only admins set secrets.
#[tokio::test]
async fn roles() {
    let s = Site::new("auth-roles", true);
    let (vic, eve, ana) = (
        s.login("vic").await,
        s.login("eve").await,
        s.login("ana").await,
    );
    let file = json!({ "content": "a: 1\n" });
    let secret = json!({ "value": "v" });

    let (status, _) = s.send(Method::GET, "/api/v1/files", None, Some(&vic)).await;
    assert_eq!(status, StatusCode::OK);
    let (status, b) = s
        .send(
            Method::PUT,
            "/api/v1/files/a.yaml",
            Some(file.clone()),
            Some(&vic),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{b}");
    assert_eq!(b["error"]["code"], "forbidden");
    assert!(
        b["error"]["message"]
            .as_str()
            .expect("msg")
            .contains("editor"),
        "{b}"
    );
    let (status, b) = s
        .send(Method::PUT, "/api/v1/files/a.yaml", Some(file), Some(&eve))
        .await;
    assert!(status.is_success(), "{status} {b}");

    let (status, _) = s
        .send(
            Method::PUT,
            "/api/v1/secrets/A",
            Some(secret.clone()),
            Some(&eve),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = s
        .send(Method::PUT, "/api/v1/secrets/A", Some(secret), Some(&ana))
        .await;
    assert_ne!(status, StatusCode::FORBIDDEN);
    assert_ne!(status, StatusCode::UNAUTHORIZED);
}

/// Callers make, list and remove their own API tokens, which then sign
/// requests; the token itself is answered only once.
#[tokio::test]
async fn api_tokens() {
    let s = Site::new("auth-tokens", true);
    let vic = s.login("vic").await;
    let (status, b) = s
        .send(
            Method::POST,
            "/api/v1/auth/tokens",
            Some(json!({ "name": " " })),
            Some(&vic),
        )
        .await;
    assert_eq!(
        (status, b["error"]["code"].clone()),
        (StatusCode::BAD_REQUEST, json!("invalid_request"))
    );
    let (status, made) = s
        .send(
            Method::POST,
            "/api/v1/auth/tokens",
            Some(json!({ "name": "ci" })),
            Some(&vic),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{made}");
    let token = made["token"].as_str().expect("token");
    assert!(token.starts_with("smeltd_"), "{made}");
    let id = made["id"].as_str().expect("id");

    let (status, b) = s
        .send(Method::GET, "/api/v1/auth/me", None, Some(token))
        .await;
    assert_eq!((status, b["user"].clone()), (StatusCode::OK, json!("vic")));
    let (_, list) = s
        .send(Method::GET, "/api/v1/auth/tokens", None, Some(&vic))
        .await;
    assert_eq!(list["tokens"].as_array().map(Vec::len), Some(1), "{list}");
    assert_eq!(list["tokens"][0]["name"], "ci");
    assert!(!list.to_string().contains(token));

    let ana = s.login("ana").await;
    let (_, other) = s
        .send(Method::GET, "/api/v1/auth/tokens", None, Some(&ana))
        .await;
    assert_eq!(other, json!({ "tokens": [] }));
    let uri = format!("/api/v1/auth/tokens/{id}");
    let (status, b) = s.send(Method::DELETE, &uri, None, Some(&ana)).await;
    assert_eq!(
        (status, b["error"]["code"].clone()),
        (StatusCode::NOT_FOUND, json!("not_found"))
    );
    let (status, _) = s.send(Method::DELETE, &uri, None, Some(&vic)).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = s
        .send(Method::GET, "/api/v1/auth/me", None, Some(token))
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

/// A ticket opens a run's events socket once, without a header.
#[tokio::test]
async fn events_tickets() {
    let s = Site::new("auth-ticket", true);
    let vic = s.login("vic").await;
    let (status, b) = s
        .send(Method::POST, "/api/v1/auth/ticket", None, Some(&vic))
        .await;
    assert_eq!(status, StatusCode::OK, "{b}");
    let ticket = b["ticket"].as_str().expect("ticket");
    let uri = format!("/api/v1/runs/nope/events?ticket={ticket}");
    // Past the guard: the run is unknown (or the request isn't an upgrade).
    let (status, _) = s.send(Method::GET, &uri, None, None).await;
    assert_ne!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = s.send(Method::GET, &uri, None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

/// A users file that can't be read is a 500 naming it, on every route.
#[tokio::test]
async fn broken_users_file() {
    let s = Site::new("auth-broken", false);
    std::fs::create_dir_all(s.auth.path().parent().expect("dir")).expect("dir");
    std::fs::write(s.auth.path(), "not json").expect("write");
    let (status, b) = s.send(Method::GET, "/api/v1/files", None, None).await;
    assert_eq!(
        (status, b["error"]["code"].clone()),
        (StatusCode::INTERNAL_SERVER_ERROR, json!("auth_store"))
    );
    let body = json!({ "user": "ana", "password": PASS });
    let (status, b) = s
        .send(Method::POST, "/api/v1/auth/login", Some(body), None)
        .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(!b.to_string().contains(PASS));
}
