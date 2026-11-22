//! An in-process server over a temporary project, shared by the API
//! tests that need files, SQLite databases and secrets.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::Value;
use smeltd_engine::secrets::StoreLocation;
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Connection, Executor};
use std::path::PathBuf;
use std::sync::Arc;
use tower::ServiceExt;

use crate::test_util::{app_runs, empty_store, temp_dir};

/// A served project.
pub(crate) struct Server {
    /// Project folder.
    pub dir: PathBuf,
    /// Secret store the server reads.
    pub store: StoreLocation,
}

impl Server {
    /// A server for a fresh empty project named after the test.
    pub fn new(name: &str) -> Self {
        Self {
            dir: temp_dir(name),
            store: empty_store(),
        }
    }

    /// [`Server::new`] whose secret store holds `name` = `value`.
    pub fn with_secret(test: &str, name: &str, value: &str) -> Self {
        let dir = temp_dir(&format!("{test}-store"));
        let store = StoreLocation {
            file: dir.join("s.json"),
            key_file: dir.join("k"),
            key: None,
        };
        let mut open = store.open(true).expect("store");
        open.set(name, value).expect("set");
        open.save().expect("save");
        Self {
            dir: temp_dir(test),
            store,
        }
    }

    /// Writes the project file `path`.
    pub fn write(&self, path: &str, content: &str) {
        let file = self.dir.join(path);
        std::fs::create_dir_all(file.parent().expect("parent")).expect("dirs");
        std::fs::write(file, content).expect("write");
    }

    /// The project file `path`.
    pub fn read(&self, path: &str) -> String {
        std::fs::read_to_string(self.dir.join(path)).expect("read")
    }

    /// Creates the SQLite database `file` of the project running `setup`.
    pub async fn sqlite(&self, file: &str, setup: &'static str) {
        let mut conn = SqliteConnectOptions::new()
            .filename(self.dir.join(file))
            .create_if_missing(true)
            .connect()
            .await
            .expect("connect");
        conn.execute(setup).await.expect("setup");
        conn.close().await.expect("close");
    }

    /// Sends a request with an optional JSON body and `If-Match`; returns
    /// status and JSON body (null when empty).
    pub async fn send(
        &self,
        method: Method,
        uri: &str,
        body: Option<&Value>,
        if_match: Option<&str>,
    ) -> (StatusCode, Value) {
        let app = app_runs(self.store.clone(), &self.dir, "git", Arc::default());
        let mut req = Request::builder().method(method).uri(uri);
        if let Some(tag) = if_match {
            req = req.header("if-match", tag);
        }
        let body = match body {
            Some(b) => {
                req = req.header("content-type", "application/json");
                Body::from(b.to_string())
            }
            None => Body::empty(),
        };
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

    /// `GET uri`.
    pub async fn get(&self, uri: &str) -> (StatusCode, Value) {
        self.send(Method::GET, uri, None, None).await
    }

    /// `POST uri` with `body`.
    pub async fn post(&self, uri: &str, body: &Value) -> (StatusCode, Value) {
        self.send(Method::POST, uri, Some(body), None).await
    }
}
