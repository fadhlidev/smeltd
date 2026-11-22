//! Time keys: a workflow task's `timeout` and `retry`, and the run-wide
//! `timeout` at the root of either kind of definition.
//!
//! ```yaml
//! - id: load
//!   type: run_pipeline
//!   timeout: 30m                  # each try; a number is seconds
//!   retry: { attempts: 3, delay: 10s, backoff: exponential, max_delay: 5m }
//! ```
//!
//! Lengths of time are read with `humantime` (`500ms`, `10s`, `5m`,
//! `1h 30m`, `2days`) or as a plain number of seconds.

use std::borrow::Cow;
use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use smeltd_core::{Diagnostic, KeyPath};

/// Most tries a [`Retry`] may make.
pub const MAX_ATTEMPTS: u32 = 100;

/// A length of time, written `10s`, `5m`, `1h 30m` or as seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Span(pub Duration);

impl fmt::Display for Span {
    /// Written back the way `humantime` reads it (`1h 30m`).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", humantime::format_duration(self.0))
    }
}

impl FromStr for Span {
    type Err = String;

    /// `humantime` text (`5m`, `1h 30m`) or a number of seconds (`90`,
    /// `0.5`), as typed on the command line or sent to the API.
    fn from_str(v: &str) -> Result<Self, String> {
        let t = v.trim();
        if let Ok(secs) = t.parse::<f64>() {
            return Duration::try_from_secs_f64(secs)
                .map(Span)
                .map_err(|_| format!("{v} is not a usable number of seconds"));
        }
        humantime::parse_duration(t)
            .map(Span)
            .map_err(|e| format!("\"{v}\" is not a length of time ({e})"))
    }
}

impl Serialize for Span {
    /// As text, e.g. `"5m"`.
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Span {
    /// From text (`"5m"`) or a number of seconds (`300`, `0.5`).
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(SpanVisitor)
    }
}

/// Reads a [`Span`] from text or a number.
struct SpanVisitor;

impl Visitor<'_> for SpanVisitor {
    type Value = Span;

    /// What the value should look like, for serde's messages.
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a length of time such as 10s, 5m or 1h 30m, or a number of seconds")
    }

    /// Whole seconds.
    fn visit_u64<E: de::Error>(self, v: u64) -> Result<Span, E> {
        Ok(Span(Duration::from_secs(v)))
    }

    /// Whole seconds; negative ones are refused.
    fn visit_i64<E: de::Error>(self, v: i64) -> Result<Span, E> {
        u64::try_from(v)
            .map(|s| Span(Duration::from_secs(s)))
            .map_err(|_| E::custom(format!("a length of time can't be negative ({v})")))
    }

    /// Seconds with a fraction; negative, infinite and huge ones are refused.
    fn visit_f64<E: de::Error>(self, v: f64) -> Result<Span, E> {
        Duration::try_from_secs_f64(v)
            .map(Span)
            .map_err(|_| E::custom(format!("{v} is not a usable number of seconds")))
    }

    /// `humantime` text, or seconds written as text.
    fn visit_str<E: de::Error>(self, v: &str) -> Result<Span, E> {
        v.parse().map_err(E::custom)
    }
}

impl JsonSchema for Span {
    /// Schema name.
    fn schema_name() -> Cow<'static, str> {
        "Span".into()
    }

    /// Text such as `10s` or a number of seconds.
    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "description": "A length of time such as `500ms`, `10s`, `5m` or `1h 30m`, or a number of seconds.",
            "anyOf": [
                { "type": "string", "minLength": 1 },
                { "type": "number", "minimum": 0 }
            ]
        })
    }
}

/// Runs a failed task again, after a wait.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Retry {
    /// Tries in all, the first one included (1 never retries).
    #[schemars(range(min = 1, max = 100))]
    pub attempts: u32,
    /// Wait before the first retry (default 10s).
    #[serde(default = "ten_seconds")]
    pub delay: Span,
    /// How the wait grows from one retry to the next.
    #[serde(default)]
    pub backoff: Backoff,
    /// Longest wait between tries, for `exponential` (default: no limit).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_delay: Option<Span>,
}

/// Default [`Retry::delay`].
fn ten_seconds() -> Span {
    Span(Duration::from_secs(10))
}

/// How the wait between tries grows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Backoff {
    /// The same `delay` every time.
    #[default]
    Constant,
    /// `delay`, then twice as long each time, up to `max_delay`.
    Exponential,
}

/// Rejects a zero `timeout`, `retry.attempts` outside 1 to
/// [`MAX_ATTEMPTS`] and a `max_delay` shorter than `delay`; warns when
/// `max_delay` is set on a constant wait, where it does nothing.
pub(crate) fn check_timing(w: &crate::Workflow) -> Vec<Diagnostic> {
    let mut out = Vec::new();
    for (i, t) in w.tasks.iter().enumerate() {
        let at = |key: &str| KeyPath::root().key("tasks").index(i).key(key);
        if t.timeout.is_some_and(|s| s.0.is_zero()) {
            out.push(
                Diagnostic::error(format!("Task \"{}\" needs a timeout longer than 0.", t.id))
                    .at_step(&t.id)
                    .at_path(at("timeout")),
            );
        }
        let Some(r) = &t.retry else { continue };
        let retry = |key: &str| at("retry").key(key);
        if !(1..=MAX_ATTEMPTS).contains(&r.attempts) {
            out.push(
                Diagnostic::error(format!(
                    "Task \"{}\" can try 1 to {MAX_ATTEMPTS} times, not {}.",
                    t.id, r.attempts
                ))
                .at_step(&t.id)
                .at_path(retry("attempts")),
            );
        }
        match (r.backoff, r.max_delay) {
            (Backoff::Exponential, Some(max)) if max < r.delay => out.push(
                Diagnostic::error(format!(
                    "Task \"{}\" has a max_delay ({max}) shorter than its delay ({}).",
                    t.id, r.delay
                ))
                .at_step(&t.id)
                .at_path(retry("max_delay")),
            ),
            (Backoff::Constant, Some(_)) => out.push(
                Diagnostic::warning(format!(
                    "max_delay of task \"{}\" does nothing with a constant wait; set backoff: exponential or remove it.",
                    t.id
                ))
                .at_step(&t.id)
                .at_path(retry("max_delay")),
            ),
            _ => {}
        }
    }
    out
}

/// Rejects a zero run-wide `timeout` at the root.
pub(crate) fn check_run_timeout(def: &crate::Definition) -> Vec<Diagnostic> {
    def.timeout()
        .filter(Duration::is_zero)
        .map(|_| {
            Diagnostic::error("The run needs a timeout longer than 0.")
                .at_path(KeyPath::root().key("timeout"))
        })
        .into_iter()
        .collect()
}

#[cfg(test)]
mod tests;
