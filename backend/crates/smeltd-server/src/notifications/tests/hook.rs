//! A local HTTP service that records the webhooks posted to it.

use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use serde_json::Value;

/// One request the service got.
#[derive(Debug, Clone)]
pub(crate) struct Got {
    /// `Authorization` header, empty when absent.
    pub auth: String,
    /// `Content-Type` header.
    pub kind: String,
    /// Body as JSON; the raw text as a JSON string when it isn't JSON.
    pub body: Value,
}

/// What the service shares with its handler.
#[derive(Clone)]
struct Shared {
    /// Status every request gets.
    status: StatusCode,
    /// Requests so far.
    got: Arc<Mutex<Vec<Got>>>,
}

/// A running service.
pub(crate) struct Hook {
    /// `http://127.0.0.1:<port>/hook`.
    pub url: String,
    /// Requests so far.
    got: Arc<Mutex<Vec<Got>>>,
}

/// Records one request and answers with the set status.
async fn record(State(s): State<Shared>, headers: HeaderMap, body: String) -> StatusCode {
    let header = |k: &str| {
        headers
            .get(k)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned()
    };
    let body = serde_json::from_str(&body).unwrap_or(Value::String(body));
    s.got.lock().expect("lock").push(Got {
        auth: header("authorization"),
        kind: header("content-type"),
        body,
    });
    s.status
}

impl Hook {
    /// Starts a service on a free port answering every POST with `status`.
    pub async fn start(status: u16) -> Self {
        let got = Arc::new(Mutex::new(Vec::new()));
        let shared = Shared {
            status: StatusCode::from_u16(status).expect("status"),
            got: Arc::clone(&got),
        };
        let app = Router::new()
            .route("/hook", post(record))
            .with_state(shared);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move { axum::serve(listener, app).await });
        Self {
            url: format!("http://{addr}/hook"),
            got,
        }
    }

    /// Requests so far.
    pub async fn received(&self) -> Vec<Got> {
        self.got.lock().expect("lock").clone()
    }
}
