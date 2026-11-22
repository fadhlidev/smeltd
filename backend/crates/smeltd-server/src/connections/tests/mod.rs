//! Tests of the connection routes: requests go through the router
//! in-process against a project with SQLite databases.

mod browse;
mod files;

use serde_json::Value;

pub(super) use crate::test_server::Server;

/// The summaries of the issues of an error body.
pub(super) fn summaries(body: &Value) -> Vec<String> {
    body["error"]["issues"]
        .as_array()
        .map(|a| {
            a.iter()
                .map(|d| d["summary"].as_str().unwrap_or_default().to_owned())
                .collect()
        })
        .unwrap_or_default()
}
