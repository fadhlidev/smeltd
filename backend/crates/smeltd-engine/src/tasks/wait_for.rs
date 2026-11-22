//! `wait_for` task: waits a while before the next task.
//!
//! ```yaml
//! - id: pause
//!   type: wait_for
//!   seconds: 30
//! ```
//!
//! Stopping the run ends the wait at once. The previous result is handed
//! on unchanged.

use std::time::Duration;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// Longest wait: a week. Longer is almost surely a typo (milliseconds as
/// seconds) and would also overflow some timers.
const MAX_SECONDS: f64 = 7.0 * 24.0 * 3600.0;

/// `wait_for`: waits a given time.
pub struct WaitFor;

/// Config of [`WaitFor`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WaitForConfig {
    /// Seconds to wait, fractions allowed (e.g. `0.5`), up to a week.
    pub seconds: f64,
}

/// Runnable [`WaitFor`]: the checked wait.
struct Waiting(Duration);

impl TaskSpec for WaitFor {
    const TYPE: &'static str = "wait_for";
    const CATEGORY: Category = Category::Conditions;
    const ICON: &'static str = "timer";
    type Config = WaitForConfig;
    const DESCRIPTION: &'static str = "Waits a while before the next task.";
    const EXAMPLE: &'static str = r#"- id: pause
  type: wait_for
  seconds: 30
"#;

    /// Checks the time is a number from zero to a week.
    fn build(c: WaitForConfig) -> Result<Box<dyn Task>, Diagnostic> {
        if !(0.0..=MAX_SECONDS).contains(&c.seconds) {
            return Err(Diagnostic::error(format!(
                "Wait from 0 to {MAX_SECONDS} seconds (a week), not {}.",
                c.seconds
            ))
            .at_path(KeyPath::root().key("seconds")));
        }
        Ok(Box::new(Waiting(Duration::from_secs_f64(c.seconds))))
    }
}

impl Task for Waiting {
    /// Sleeps, then hands the previous result on. The executor drops this
    /// future when the run is stopped, which ends the sleep.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let wait = self.0;
        Box::pin(async move {
            tokio::time::sleep(wait).await;
            Ok(super::handed_on(&cx))
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// Negative, too long and not-a-number waits are refused at `seconds`.
    #[test]
    fn build_errors() {
        for bad in [-1.0, MAX_SECONDS + 1.0, f64::NAN] {
            let c = WaitForConfig { seconds: bad };
            let d = WaitFor::build(c).err().expect("refused");
            assert!(d.summary.starts_with("Wait from 0 to"), "{}", d.summary);
            assert_eq!(d.location.path.expect("path").to_string(), "seconds");
        }
        let ok = serde_json::from_value(json!({"seconds": 0.5})).expect("shape");
        assert!(WaitFor::build(ok).is_ok());
    }
}
