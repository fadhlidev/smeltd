//! The run-wide `timeout`: a timer that stops a run like a cancel once it
//! has taken too long, and tells the report the run timed out.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::report::RunStatus;

/// A run's time limit. Its [`Deadline::token`] is what the steps watch: a
/// child of the caller's token, also cancelled when time is up.
pub(crate) struct Deadline {
    /// Token the run's steps watch.
    pub(crate) token: CancellationToken,
    /// Set once the timer fired.
    fired: Arc<AtomicBool>,
    /// The timer task; stopped when the deadline is dropped.
    timer: Option<JoinHandle<()>>,
}

impl Deadline {
    /// Starts the timer for `limit` below `cancel`; without a limit only
    /// `cancel` stops the run.
    pub(crate) fn start(limit: Option<Duration>, cancel: &CancellationToken) -> Self {
        let token = cancel.child_token();
        let fired: Arc<AtomicBool> = Arc::default();
        let timer = limit.map(|limit| {
            let (token, fired) = (token.clone(), Arc::clone(&fired));
            tokio::spawn(async move {
                tokio::time::sleep(limit).await;
                fired.store(true, Ordering::SeqCst);
                let timeout_ms = u64::try_from(limit.as_millis()).unwrap_or(u64::MAX);
                tracing::warn!(timeout_ms, "run took longer than its timeout; stopping it");
                token.cancel();
            })
        });
        Self {
            token,
            fired,
            timer,
        }
    }

    /// The run's final status: `timed_out` when the timer stopped a run
    /// that didn't succeed, unless the caller had cancelled it (`cancel`,
    /// the token given to [`Deadline::start`]) first.
    pub(crate) fn settle(&self, status: RunStatus, cancel: &CancellationToken) -> RunStatus {
        let timed_out = self.fired.load(Ordering::SeqCst) && !cancel.is_cancelled();
        if timed_out && status != RunStatus::Succeeded {
            RunStatus::TimedOut
        } else {
            status
        }
    }
}

impl Drop for Deadline {
    /// Stops the timer, so a finished run never cancels anything later.
    fn drop(&mut self) {
        if let Some(t) = &self.timer {
            t.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Without a limit nothing fires and every status passes through.
    #[tokio::test]
    async fn no_limit() {
        let parent = CancellationToken::new();
        let d = Deadline::start(None, &parent);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!d.token.is_cancelled());
        assert_eq!(
            d.settle(RunStatus::Cancelled, &parent),
            RunStatus::Cancelled
        );
        parent.cancel();
        assert!(d.token.is_cancelled(), "child of the caller's token");
    }

    /// Once time is up the token is cancelled and a run that didn't
    /// succeed timed out; one that finished in time keeps its status.
    #[tokio::test]
    async fn fires() {
        let parent = CancellationToken::new();
        let d = Deadline::start(Some(Duration::from_millis(10)), &parent);
        tokio::time::timeout(Duration::from_secs(5), d.token.cancelled())
            .await
            .expect("fires");
        assert!(!parent.is_cancelled(), "only the run's own token");
        assert_eq!(d.settle(RunStatus::Cancelled, &parent), RunStatus::TimedOut);
        assert_eq!(d.settle(RunStatus::Failed, &parent), RunStatus::TimedOut);
        assert_eq!(
            d.settle(RunStatus::Succeeded, &parent),
            RunStatus::Succeeded
        );
        parent.cancel();
        assert_eq!(
            d.settle(RunStatus::Cancelled, &parent),
            RunStatus::Cancelled
        );
    }

    /// A dropped deadline never fires.
    #[tokio::test]
    async fn drop_stops_the_timer() {
        let parent = CancellationToken::new();
        let d = Deadline::start(Some(Duration::from_millis(20)), &parent);
        let (token, fired) = (d.token.clone(), Arc::clone(&d.fired));
        drop(d);
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(!token.is_cancelled() && !fired.load(Ordering::SeqCst));
    }
}
