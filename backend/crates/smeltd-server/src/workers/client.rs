//! HTTP calls of a worker to its server: blocking `ureq` (the client the
//! webhooks already use) on tokio's blocking pool, with the worker token.

use std::time::Duration;

use super::WorkerToken;

/// Longest any call may take: a claim waits up to 25 s on the server.
const CALL_TIMEOUT: Duration = Duration::from_secs(40);

/// Status and body of an answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Answer {
    /// HTTP status.
    pub status: u16,
    /// Body text (empty for 204).
    pub body: String,
}

/// Calls `/api/v1/...` of one server.
#[derive(Clone)]
pub(super) struct Client {
    /// `<control plane>/api/v1`, without a trailing `/`.
    base: String,
    /// Sent as `Authorization: Bearer`.
    token: WorkerToken,
    /// Keeps connections open between calls.
    agent: ureq::Agent,
}

impl std::fmt::Debug for Client {
    /// The server, not the token.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}

/// HTTP method of a call.
#[derive(Debug, Clone, Copy)]
pub(super) enum Method {
    /// `POST` with an optional JSON body.
    Post,
    /// `DELETE`.
    Delete,
}

impl Client {
    /// A client of the server at `control_plane` (e.g.
    /// `http://smeltd:8080`).
    pub fn new(control_plane: &str, token: WorkerToken) -> Self {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(CALL_TIMEOUT))
            // Statuses are answers the worker reads, not transport errors.
            .http_status_as_error(false)
            .build()
            .into();
        Self {
            base: format!("{}/api/v1", control_plane.trim_end_matches('/')),
            token,
            agent,
        }
    }

    /// The server's address as given, for messages.
    pub fn server(&self) -> &str {
        self.base.trim_end_matches("/api/v1")
    }

    /// Sends `method` to `path` (starting with `/`) with the JSON `body`.
    ///
    /// # Errors
    /// The server can't be reached or the answer can't be read; the text
    /// says why.
    pub async fn call(
        &self,
        method: Method,
        path: &str,
        body: Option<String>,
    ) -> Result<Answer, String> {
        let url = format!("{}{path}", self.base);
        let agent = self.agent.clone();
        let auth = format!("Bearer {}", self.token.expose());
        let sent = tokio::task::spawn_blocking(move || {
            let res = match (method, body) {
                (Method::Post, Some(b)) => agent
                    .post(&url)
                    .header("authorization", &auth)
                    .content_type("application/json")
                    .send(b.as_str()),
                (Method::Post, None) => {
                    agent.post(&url).header("authorization", &auth).send_empty()
                }
                (Method::Delete, _) => agent.delete(&url).header("authorization", &auth).call(),
            };
            let mut res = res?;
            let status = res.status().as_u16();
            let body = res.body_mut().read_to_string()?;
            Ok::<_, ureq::Error>(Answer { status, body })
        })
        .await
        .map_err(|e| format!("The call stopped: {e}"))?;
        sent.map_err(|e| format!("Could not reach {}: {e}", self.server()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The base drops a trailing `/` and `Debug` hides the token.
    #[test]
    fn base_and_debug() {
        let token = WorkerToken::new("s3cret".into()).expect("token");
        let c = Client::new("http://cp:8080/", token);
        assert_eq!(c.base, "http://cp:8080/api/v1");
        assert_eq!(c.server(), "http://cp:8080");
        let shown = format!("{c:?}");
        assert!(!shown.contains("s3cret"), "{shown}");
    }

    /// A server that isn't there is an error naming it.
    #[tokio::test]
    async fn unreachable_server() {
        let token = WorkerToken::new("t".into()).expect("token");
        // Port 9 (discard) on localhost is closed on test machines.
        let c = Client::new("http://127.0.0.1:9", token);
        let e = c
            .call(Method::Post, "/workers", None)
            .await
            .expect_err("down");
        assert!(e.contains("Could not reach http://127.0.0.1:9"), "{e}");
    }
}
