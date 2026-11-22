//! Tracing setup. Logs go to stderr so stdout stays clean for command output
//! (e.g. the JSON run report).
//!
//! Levels, least to most verbose: `error`, `warn`, `info` (run and node
//! summaries), `debug`, `trace` (one line per batch a node receives, sends or
//! rejects; never one per record). Every line a node writes sits in a `node`
//! span (`step`, `type`, `copy`) inside the `run` span (`run_id`, `name`,
//! `kind`), so one node can be made louder: `SMELTD_LOG='info,[node{step=load}]=trace'`.

use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

use crate::cli::{LogFormat, LogLevel};

/// The level filter: `--log-level` when given, else `SMELTD_LOG`
/// (`RUST_LOG` syntax, per-node filters allowed), else `info`. An invalid
/// `SMELTD_LOG` falls back to `info` rather than stopping the command.
fn filter(level: Option<LogLevel>, env: Option<&str>) -> EnvFilter {
    if let Some(level) = level {
        return EnvFilter::new(level.as_str());
    }
    env.and_then(|s| EnvFilter::try_new(s).ok())
        .unwrap_or_else(|| EnvFilter::new("info"))
}

/// Installs the global subscriber. Call it once, at startup. Besides
/// stderr, lines written by a run the API started also go to that run's
/// watchers (same level filter).
pub fn init(format: LogFormat, level: Option<LogLevel>) {
    let env = std::env::var("SMELTD_LOG").ok();
    let out = tracing_subscriber::fmt::layer().with_writer(std::io::stderr);
    let base = tracing_subscriber::registry()
        .with(filter(level, env.as_deref()))
        .with(smeltd_server::runs::log_layer());
    match format {
        LogFormat::Json => base.with(out.json()).init(),
        LogFormat::Pretty => base.with(out).init(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `--log-level` wins, then `SMELTD_LOG`, then `info`; a broken
    /// `SMELTD_LOG` is `info`.
    #[test]
    fn picks_filter() {
        let f = |l, e| filter(l, e).to_string();
        assert_eq!(f(None, None), "info");
        assert_eq!(f(Some(LogLevel::Trace), Some("warn")), "trace");
        assert_eq!(f(Some(LogLevel::Error), None), "error");
        assert_eq!(f(None, Some("debug")), "debug");
        assert_eq!(
            f(None, Some("info,[node{step=load}]=trace")),
            "info,[node{step=load}]=trace"
        );
        assert_eq!(f(None, Some("info,=[")), "info");
    }
}
