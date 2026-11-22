//! The tries of one task run: each try bounded by the task's `timeout`, and
//! a failed try run again after the wait its `retry` sets. Stopping the run
//! ends a try or a wait at once and is never retried.
//!
//! The loop is ours, not a retry crate's: a wait must end at once when the
//! run is cancelled and every failed try must land in the report. The
//! waits are exact `Duration` arithmetic too: `backon` (the vetted
//! candidate) grows its exponential wait with `Duration::mul_f32`, which
//! drifts (`20ms` doubled gives `39.99ms`), and its only other job here
//! would be `delay * 2^n`.

use std::time::{Duration, Instant};

use smeltd_core::Diagnostic;
use smeltd_spec::timing::{Backoff, Retry, Span};

use super::{Outcome, Task, TaskContext};
use crate::report::Retried;
use crate::vars::Hider;

/// The `timeout` and `retry` keys of one task.
#[derive(Debug, Clone, Default)]
pub(super) struct Timing {
    /// Longest one try may take.
    pub timeout: Option<Duration>,
    /// How often and after what wait a failed try runs again.
    pub retry: Option<Retry>,
}

impl Timing {
    /// The keys of task `t`.
    pub fn of(t: &smeltd_spec::Task) -> Self {
        Self {
            timeout: t.timeout.map(|s| s.0),
            retry: t.retry.clone(),
        }
    }
}

/// Runs `task` with `cx` until a try succeeds, the run stops, or the tries
/// run out. Returns how the last try ended and every failed try that was
/// tried again (their problems already hidden by `hide`).
pub(super) async fn run(
    task: &dyn Task,
    cx: TaskContext,
    timing: &Timing,
    hide: &Hider,
) -> (Outcome, Vec<Retried>) {
    let mut retried = Vec::new();
    let mut attempt = 0;
    loop {
        attempt += 1;
        let started = Instant::now();
        let outcome = once(task, cx.clone(), timing.timeout).await;
        let Outcome::Failed(mut error) = outcome else {
            return (outcome, retried);
        };
        let Some(wait) = wait_after(timing.retry.as_ref(), attempt) else {
            return (Outcome::Failed(error), retried);
        };
        hide(&mut error);
        let wait_ms = millis(wait);
        tracing::warn!(
            attempt,
            wait_ms,
            problem = error.summary.as_str(),
            cause = error.detail.as_deref().unwrap_or(""),
            "task try failed; trying again"
        );
        retried.push(Retried {
            attempt,
            duration_ms: millis(started.elapsed()),
            wait_ms,
            error,
        });
        tokio::select! {
            () = tokio::time::sleep(wait) => {}
            () = cx.cancel.cancelled() => return (Outcome::Cancelled, retried),
        }
    }
}

/// The wait after failed try `attempt` (from 1) before the next one, or
/// `None` when that was the last try `retry` allows (always without it).
/// Exponential waits double from `delay` (saturating) up to `max_delay`.
fn wait_after(retry: Option<&Retry>, attempt: u32) -> Option<Duration> {
    let r = retry.filter(|r| attempt < r.attempts)?;
    Some(match r.backoff {
        Backoff::Constant => r.delay.0,
        Backoff::Exponential => {
            let factor = 1u32.checked_shl(attempt - 1).unwrap_or(u32::MAX);
            let wait = r.delay.0.saturating_mul(factor);
            r.max_delay.map_or(wait, |max| wait.min(max.0))
        }
    })
}

/// One try of `task`. It gets its own cancel token (a child of the run's),
/// cancelled when `limit` passes so the work it started stops too.
async fn once(task: &dyn Task, mut cx: TaskContext, limit: Option<Duration>) -> Outcome {
    let run_cancel = cx.cancel.clone();
    let own = run_cancel.child_token();
    cx.cancel = own.clone();
    let deadline = async {
        match limit {
            Some(l) => tokio::time::sleep(l).await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        result = task.run(cx) => match result {
            Ok(r) => Outcome::Done(r),
            // A task stopped by the cancel token often reports it as an error.
            Err(_) if run_cancel.is_cancelled() => Outcome::Cancelled,
            Err(d) => Outcome::Failed(d),
        },
        () = run_cancel.cancelled() => Outcome::Cancelled,
        () = deadline => {
            own.cancel();
            Outcome::Failed(Diagnostic::error(format!(
                "This task didn't end within {}; it was stopped.",
                Span(limit.unwrap_or_default())
            )))
        }
    }
}

/// Whole milliseconds, saturating.
fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `(attempts, delay, backoff, max_delay)` as a [`Retry`].
    fn retry(attempts: u32, delay_ms: u64, backoff: Backoff, max_ms: Option<u64>) -> Retry {
        Retry {
            attempts,
            delay: Span(Duration::from_millis(delay_ms)),
            backoff,
            max_delay: max_ms.map(|m| Span(Duration::from_millis(m))),
        }
    }

    /// Waits in milliseconds after each failed try, until the last.
    fn ms(r: Option<&Retry>) -> Vec<u64> {
        (1..)
            .map_while(|attempt| wait_after(r, attempt))
            .map(millis)
            .collect()
    }

    /// One wait per retry: constant, doubling, doubling up to a cap; none
    /// without retry or with a single attempt.
    #[test]
    fn waits_follow_the_backoff() {
        assert!(ms(None).is_empty());
        assert!(ms(Some(&retry(1, 10, Backoff::Constant, None))).is_empty());
        assert!(ms(Some(&retry(0, 10, Backoff::Constant, None))).is_empty());
        assert_eq!(ms(Some(&retry(3, 10, Backoff::Constant, None))), [10, 10]);
        assert_eq!(
            ms(Some(&retry(5, 10, Backoff::Exponential, None))),
            [10, 20, 40, 80]
        );
        assert_eq!(
            ms(Some(&retry(5, 10, Backoff::Exponential, Some(25)))),
            [10, 20, 25, 25]
        );
        // A capped constant wait ignores the cap (validation warns), and a
        // huge exponential series saturates instead of overflowing.
        assert_eq!(ms(Some(&retry(2, 10, Backoff::Constant, Some(1)))), [10]);
        let far = wait_after(Some(&retry(100, 1000, Backoff::Exponential, None)), 99);
        assert_eq!(far, Some(Duration::from_secs(u64::from(u32::MAX))));
        assert_eq!(
            wait_after(
                Some(&retry(100, 1000, Backoff::Exponential, Some(60_000))),
                99
            ),
            Some(Duration::from_secs(60))
        );
    }

    /// The keys are read off the task.
    #[test]
    fn timing_of_a_task() {
        let t: smeltd_spec::Task = serde_json::from_value(serde_json::json!({
            "id": "a", "type": "x", "timeout": "2s", "retry": { "attempts": 2 }
        }))
        .expect("task");
        let timing = Timing::of(&t);
        assert_eq!(timing.timeout, Some(Duration::from_secs(2)));
        assert_eq!(timing.retry.map(|r| r.attempts), Some(2));
        assert!(Timing::default().timeout.is_none());
    }
}
