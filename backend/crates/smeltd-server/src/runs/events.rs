//! `WS /api/v1/runs/{id}/events`: a run's events as JSON text messages
//! (see [`Event`](super::live::Event)). Steps and log lines so far come
//! first, then live events; `done` is always the last message, after which
//! the server closes the socket. Messages from the client are ignored.

use std::sync::Arc;

use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade, close_code};
use axum::extract::{Path, State};
use axum::response::Response;
use tokio::sync::broadcast::error::RecvError;

use super::live::{Event, Watch};
use super::{Found, RunsState, find};
use crate::error::ApiError;

/// Upgrades to a WebSocket streaming run `id`'s events; 404 if unknown.
#[utoipa::path(get, path = "/runs/{id}/events", tag = "runs", operation_id = "run_events",
    description = "WebSocket. Each text message is one JSON event with a `type`: `step_started`, \
        `step_finished`, `metrics`, `log`, `paused` (a breakpoint holds the run; same shape as a detail's \
        `paused`), `resumed`, `lagged` or `done` (always last; the server then closes).",
    params(("id" = String, Path, description = "Run id.")),
    responses((status = 101, description = "Switching to the WebSocket protocol.")))]
pub async fn events(
    State(st): State<RunsState>,
    Path(id): Path<String>,
    ws: WebSocketUpgrade,
) -> Result<Response, ApiError> {
    let watch = match find(&st, &id)? {
        Found::Live(run) => run.live.watch(),
        Found::Stored(detail) => replay(&st, &id, detail),
    };
    Ok(ws.on_upgrade(move |socket| stream(socket, watch)))
}

/// The events of a stored run, as a late watcher of it would have seen
/// them: its steps, its last [`LOG_KEEP`](super::live::LOG_KEEP) log lines,
/// then `done`.
fn replay(st: &RunsState, id: &str, detail: serde_json::Value) -> Watch {
    let text = |v: serde_json::Value| -> Arc<str> { v.to_string().into() };
    let mut backlog: Vec<Arc<str>> = detail["steps"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|s| text(serde_json::json!({ "type": "step_finished", "step": s })))
        .collect();
    let logs = st
        .runs
        .history()
        .and_then(|h| h.logs(id))
        .unwrap_or_default();
    let skip = logs.len().saturating_sub(super::live::LOG_KEEP);
    for mut line in logs.into_iter().skip(skip) {
        if let Some(o) = line.as_object_mut() {
            o.insert("type".into(), "log".into());
        }
        backlog.push(text(line));
    }
    let mut done = detail;
    if let Some(o) = done.as_object_mut() {
        o.insert("type".into(), "done".into());
    }
    backlog.push(text(done));
    Watch {
        backlog,
        live: None,
    }
}

/// Sends `text`; `false` once the client is gone.
async fn send(socket: &mut WebSocket, text: &Arc<str>) -> bool {
    socket.send(Message::Text((**text).into())).await.is_ok()
}

/// Sends the backlog, then live events until `done` or the client leaves.
async fn stream(mut socket: WebSocket, watch: Watch) {
    for text in &watch.backlog {
        if !send(&mut socket, text).await {
            return;
        }
    }
    if let Some(mut live) = watch.live {
        loop {
            let text = tokio::select! {
                got = live.recv() => match got {
                    Ok(text) => text,
                    Err(RecvError::Lagged(missed)) => Event::Lagged { missed }.text(),
                    // The run's sender went away without `done`: nothing more comes.
                    Err(RecvError::Closed) => break,
                },
                msg = socket.recv() => match msg {
                    Some(Ok(_)) => continue,
                    // Closed or broken: stop.
                    _ => return,
                },
            };
            if !send(&mut socket, &text).await {
                return;
            }
            if text.starts_with(r#"{"type":"done""#) {
                break;
            }
        }
    }
    let _ = socket
        .send(Message::Close(Some(CloseFrame {
            code: close_code::NORMAL,
            reason: "run finished".into(),
        })))
        .await;
}
