//! Tracing setup. Logs go to stderr so stdout stays clean for command output
//! (e.g. the JSON run report).

use tracing_subscriber::EnvFilter;

use crate::cli::LogFormat;

/// Reads the level filter from `SMELTD_LOG` (`RUST_LOG` syntax).
/// It defaults to `info` when the variable is unset or invalid.
fn filter() -> EnvFilter {
    EnvFilter::try_from_env("SMELTD_LOG").unwrap_or_else(|_| EnvFilter::new("info"))
}

/// Installs the global subscriber. Call it once, at startup.
pub fn init(format: LogFormat) {
    let builder = tracing_subscriber::fmt()
        .with_env_filter(filter())
        .with_writer(std::io::stderr);
    match format {
        LogFormat::Json => builder.json().init(),
        LogFormat::Pretty => builder.init(),
    }
}

#[cfg(test)]
mod tests {
    /// Without `SMELTD_LOG`, the filter defaults to `info`.
    #[test]
    fn default_filter_is_info() {
        if std::env::var_os("SMELTD_LOG").is_none() {
            assert_eq!(super::filter().to_string(), "info");
        }
    }
}
