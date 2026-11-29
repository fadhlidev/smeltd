//! Deadline of the running script call, checked by each runtime's
//! interrupt or progress hook.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Instant;

use super::Limits;

/// When the running call must stop, and whether it was stopped for that.
#[derive(Default)]
pub(super) struct Clock {
    /// End of the running call; `None` between calls.
    deadline: Mutex<Option<Instant>>,
    /// Set by the hook when it stopped a call.
    fired: AtomicBool,
}

impl Clock {
    /// Starts a call that may run until `limits.time` from now.
    pub(super) fn start(&self, limits: Limits) {
        self.fired.store(false, Ordering::Relaxed);
        *self.deadline.lock().unwrap_or_else(PoisonError::into_inner) =
            Some(Instant::now() + limits.time);
    }

    /// Ends the running call: no deadline until the next start.
    pub(super) fn stop(&self) {
        *self.deadline.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }

    /// True (and remembered) once the running call is past its deadline.
    pub(super) fn expired(&self) -> bool {
        let late = self
            .deadline
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some_and(|d| Instant::now() >= d);
        if late {
            self.fired.store(true, Ordering::Relaxed);
        }
        late
    }

    /// True when the last call was stopped for running too long.
    pub(super) fn fired(&self) -> bool {
        self.fired.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    /// The clock only fires once past its deadline, and never once stopped.
    #[test]
    fn fires_after_the_deadline() {
        let c = Clock::default();
        assert!(!c.expired(), "no call running");
        c.start(Limits {
            time: Duration::ZERO,
            ..Limits::default()
        });
        assert!(c.expired());
        assert!(c.fired());
        c.start(Limits::default());
        assert!(!c.expired());
        assert!(!c.fired());
        c.start(Limits {
            time: Duration::ZERO,
            ..Limits::default()
        });
        c.stop();
        assert!(!c.expired());
    }
}
