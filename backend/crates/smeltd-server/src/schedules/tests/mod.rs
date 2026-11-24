//! Schedules through the API, and the scheduler driven by a fake clock.

mod api;
mod scheduler;

/// A schedule file running `p.pipeline.yaml` on `cron`, plus `extra` YAML
/// lines.
pub(crate) fn schedule_yaml(cron: &str, extra: &str) -> String {
    format!("path: p.pipeline.yaml\ncron: \"{cron}\"\n{extra}")
}
