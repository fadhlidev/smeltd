//! `WS /api/v1/runs/{id}/events`: a run's events as JSON text messages
//! (see [`Event`](super::live::Event)). Steps and log lines so far come
//! first, then live events; `done` is always the last message, after which
//! the server closes the socket. Messages from the client are ignored.

use std::sync::Arc;

use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade, close_code};
use axum::extract::{Path, State};
use axum::response::Response;
use tokio::sync::broadcast::error::RecvError;

use super::live::Event;
use super::{RunsState, find};
use crate::error::ApiError;

/// Upgrades to a WebSocket streaming run `id`'s events; 404 if unknown.
pub async fn events(
    State(st): State<RunsState>,
    Path(id): Path<String>,
    ws: WebSocketUpgrade,
) -> Result<Response, ApiError> {
    let run = find(&st, &id)?;
    let watch = run.live.watch();
    Ok(ws.on_upgrade(move |socket| stream(socket, watch)))
}

/// Sends `text`; `false` once the client is gone.
async fn send(socket: &mut WebSocket, text: &Arc<str>) -> bool {
    socket.send(Message::Text((**text).into())).await.is_ok()
}

/// Sends the backlog, then live events until `done` or the client leaves.
async fn stream(mut socket: WebSocket, watch: super::live::Watch) {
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
