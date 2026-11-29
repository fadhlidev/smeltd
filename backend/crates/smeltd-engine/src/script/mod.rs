//! Scripting runtimes the scripting nodes and tasks run user code in. One
//! API for every language: [`Script::load`] runs the script's top level
//! once, then [`Script::call`] calls one of its functions with JSON values
//! and gives back what it returned, as JSON.
//!
//! - JavaScript runs on QuickJS, inside the process: no files, network,
//!   processes or modules, only the language and `console.log`. Memory and
//!   time per call are limited.
//! - Rhai runs inside the process too, with its standard library but no
//!   file modules. Time per call and the size of strings, arrays and maps
//!   are limited.
//! - Python runs as a child process (`$SMELTD_PYTHON`, else `python3`)
//!   speaking JSON lines, with only its standard library needed. It is not
//!   sandboxed; time per call and, on Linux, memory are limited.
//!
//! Values cross as JSON, so whole numbers past 2^53 lose precision in
//! JavaScript, and what JSON can't hold (functions, `undefined`) comes
//! back as `null`.

mod clock;
mod js;
mod python;
mod rhai;

use std::time::Duration;

use smeltd_core::Diagnostic;

pub use js::JsScript;
pub use python::{PYTHON_VAR, PyScript};
pub use rhai::RhaiScript;

/// Limits one script runs under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Most memory the script may hold, in bytes.
    pub memory: usize,
    /// Longest one call (or the top level) may run.
    pub time: Duration,
}

impl Default for Limits {
    /// 256 MiB and 30 seconds per call.
    fn default() -> Self {
        Self {
            memory: 256 << 20,
            time: Duration::from_secs(30),
        }
    }
}

/// Language of a script.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Language {
    /// JavaScript (ES2023), on QuickJS.
    JavaScript,
    /// Rhai.
    Rhai,
    /// Python 3, as a child process.
    Python,
}

/// A loaded script, ready to have its functions called.
pub enum Script {
    /// A JavaScript one.
    JavaScript(JsScript),
    /// A Rhai one (boxed, like Python: both are much bigger than JS).
    Rhai(Box<RhaiScript>),
    /// A Python one.
    Python(Box<PyScript>),
}

impl Script {
    /// Loads `source` written in `language` and runs its top level.
    ///
    /// # Errors
    /// The script doesn't parse, throws, or goes past `limits`.
    pub async fn load(
        language: Language,
        source: &str,
        limits: Limits,
    ) -> Result<Self, Diagnostic> {
        match language {
            Language::JavaScript => JsScript::load(source, limits).map(Self::JavaScript),
            Language::Rhai => RhaiScript::load(source, limits).map(|s| Self::Rhai(Box::new(s))),
            Language::Python => PyScript::load(source, limits)
                .await
                .map(|s| Self::Python(Box::new(s))),
        }
    }

    /// True when the script defines a function `name`.
    pub fn has(&mut self, name: &str) -> bool {
        match self {
            Self::JavaScript(s) => s.has(name),
            Self::Rhai(s) => s.has(name),
            Self::Python(s) => s.has(name),
        }
    }

    /// Calls function `name` with `args` and returns its result.
    ///
    /// # Errors
    /// No such function, it throws, its result isn't JSON, or it goes past
    /// the limits.
    pub async fn call(
        &mut self,
        name: &str,
        args: &[serde_json::Value],
    ) -> Result<serde_json::Value, Diagnostic> {
        match self {
            Self::JavaScript(s) => s.call(name, args),
            Self::Rhai(s) => s.call(name, args),
            Self::Python(s) => s.call(name, args).await,
        }
    }
}

/// The problem of a script that went over its time limit.
fn too_slow(limits: Limits) -> Diagnostic {
    Diagnostic::error(format!(
        "The script ran longer than {}.",
        humanize(limits.time)
    ))
}

/// The problem of a script that went over its memory limit.
fn too_big(limits: Limits) -> Diagnostic {
    Diagnostic::error(format!(
        "The script used more than {} MiB of memory.",
        limits.memory >> 20
    ))
}

/// `d` as people write it: `30s`, `1.5s`, `250ms`.
fn humanize(d: Duration) -> String {
    if d.subsec_millis() == 0 && d.as_secs() > 0 {
        format!("{}s", d.as_secs())
    } else if d.as_secs() == 0 {
        format!("{}ms", d.as_millis())
    } else {
        format!("{}s", d.as_secs_f64())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// A script is `Send`, so a node can hold it across awaits.
    #[test]
    fn scripts_are_send() {
        fn send<T: Send>() {}
        send::<Script>();
    }

    /// Defaults are 256 MiB and 30 seconds.
    #[test]
    fn default_limits() {
        let l = Limits::default();
        assert_eq!(l.memory, 256 << 20);
        assert_eq!(l.time, Duration::from_secs(30));
    }

    /// Durations read the way people write them.
    #[test]
    fn humanizes_durations() {
        assert_eq!(humanize(Duration::from_secs(30)), "30s");
        assert_eq!(humanize(Duration::from_millis(250)), "250ms");
        assert_eq!(humanize(Duration::from_millis(1500)), "1.5s");
        assert_eq!(
            too_slow(Limits::default()).summary,
            "The script ran longer than 30s."
        );
        assert_eq!(
            too_big(Limits::default()).summary,
            "The script used more than 256 MiB of memory."
        );
    }

    /// The same calls work through the language-neutral API.
    #[tokio::test]
    async fn calls_through_the_common_api() {
        for (language, source) in [
            (Language::JavaScript, "function twice(x) { return x * 2; }"),
            (Language::Rhai, "fn twice(x) { x * 2 }"),
            (Language::Python, "def twice(x):\n    return x * 2\n"),
        ] {
            let mut s = Script::load(language, source, Limits::default())
                .await
                .expect("load");
            assert!(s.has("twice"), "{language:?}");
            assert!(!s.has("nope"), "{language:?}");
            assert_eq!(
                s.call("twice", &[json!(21)]).await.expect("call"),
                json!(42),
                "{language:?}"
            );
        }
    }
}
