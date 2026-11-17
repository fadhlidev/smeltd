//! The facts `get_system_info` can read, and how each is read.

use chrono::{DateTime, FixedOffset};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use smeltd_core::ValueType;

/// One fact about the machine or the moment the node started.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SystemInfo {
    /// Date and time the node started (timestamp).
    Now,
    /// Date the node started, in local time (date).
    Today,
    /// Date before [`SystemInfo::Today`] (date).
    Yesterday,
    /// Name of the machine (text; null when the system won't say).
    HostName,
    /// Operating system and version, e.g. `Linux (Arch Linux rolling)` (text;
    /// null when the system won't say).
    OsVersion,
    /// CPU architecture, e.g. `x86_64` (text).
    CpuArch,
    /// CPUs this process may use (integer).
    CpuCount,
    /// Id of the smeltd process (integer).
    ProcessId,
    /// Version of smeltd (text).
    EngineVersion,
}

impl SystemInfo {
    /// Type of the field holding this fact.
    pub fn value_type(self) -> ValueType {
        match self {
            Self::Now => ValueType::Timestamp,
            Self::Today | Self::Yesterday => ValueType::Date,
            Self::CpuCount | Self::ProcessId => ValueType::Integer,
            Self::HostName | Self::OsVersion | Self::CpuArch | Self::EngineVersion => {
                ValueType::String
            }
        }
    }

    /// The fact now, as a config-style value (text for dates and times, as
    /// [`crate::types::Converter`] reads them). `now` is the node's start.
    pub fn value(self, now: DateTime<FixedOffset>) -> Value {
        let date = now.date_naive();
        match self {
            Self::Now => json!(now.to_rfc3339()),
            Self::Today => json!(date.format("%Y-%m-%d").to_string()),
            Self::Yesterday => date
                .pred_opt()
                .map_or(Value::Null, |d| json!(d.format("%Y-%m-%d").to_string())),
            Self::HostName => text(sysinfo::System::host_name()),
            Self::OsVersion => text(sysinfo::System::long_os_version()),
            Self::CpuArch => json!(std::env::consts::ARCH),
            Self::CpuCount => json!(std::thread::available_parallelism().map_or(1, usize::from)),
            Self::ProcessId => json!(std::process::id()),
            Self::EngineVersion => json!(env!("CARGO_PKG_VERSION")),
        }
    }
}

/// A fact the system may not give: its text, or null (logged once).
pub(super) fn text(read: Result<String, sysinfo::Error>) -> Value {
    match read {
        Ok(v) => json!(v),
        Err(e) => {
            tracing::warn!(error = %e, "system information not available");
            Value::Null
        }
    }
}
