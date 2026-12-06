//! Shared config and execution engine for scripting nodes (`javascript`,
//! `python_executor`), backed by [`crate::script::Script`].

mod exec;

use std::collections::HashSet;
use std::time::Duration;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use crate::nodes::file_read;
use crate::pipeline::Node;
use crate::script::{Language, Limits};
use exec::Runner;

/// One output column extracted from each JSON object returned by the script.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ScriptField {
    /// Output field name (also the key looked up in the returned object).
    pub name: String,
    /// Output logical type (default `string`).
    #[serde(rename = "type", default = "default_string")]
    pub value_type: ValueType,
    /// Scale (digits after decimal point) when `type` is `big_number`.
    #[serde(default)]
    pub scale: Option<i8>,
}

/// Shared config for [`super::javascript::JavaScript`] and
/// [`super::python_executor::PythonExecutor`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ScriptConfig {
    /// Inline script source. Give either `script` or `file`, not both.
    #[serde(default)]
    pub script: Option<String>,
    /// Path to a script file (local or remote VFS). Give either `script` or `file`.
    #[serde(default)]
    pub file: Option<String>,
    /// Optional remote storage profile when `file` is remote.
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
    /// Function called per record (`fn(record)`) or once in source mode (`fn()`).
    /// Defaults to `"process"`.
    #[serde(default = "default_function")]
    pub function: String,
    /// Output fields extracted from each object returned by `function`.
    /// When `replace_record` is `false` (default), fields matching incoming
    /// column names replace them and new names are appended.
    #[serde(default)]
    pub fields: Vec<ScriptField>,
    /// Drop all incoming columns and emit only `fields` (default `false`).
    #[serde(default)]
    pub replace_record: bool,
    /// Memory cap in MiB (default 256).
    #[serde(default)]
    pub memory_mb: Option<usize>,
    /// Per-call time limit in milliseconds (default 30000).
    #[serde(default)]
    pub timeout_ms: Option<u64>,
}

/// Default `type` for script output fields.
fn default_string() -> ValueType {
    ValueType::String
}

/// Default entry function name.
fn default_function() -> String {
    "process".to_owned()
}

/// Where the script source comes from.
pub(super) enum Source {
    /// Inline script text.
    Inline(String),
    /// Script file loaded at run time.
    File(String),
}

/// Validated script configuration.
pub(super) struct Checked {
    /// Inline script or file path.
    pub source: Source,
    /// Optional remote storage profile for `Source::File`.
    pub storage: Option<crate::vfs::StorageRef>,
    /// Function name to invoke.
    pub function: String,
    /// Output field specs.
    pub fields: Vec<ScriptField>,
    /// Whether to discard incoming columns.
    pub replace_record: bool,
    /// Runtime memory and time limits.
    pub limits: Limits,
}

/// Validates `config` and builds a runnable scripting node for `language`.
///
/// # Errors
/// Both or neither of `script`/`file` given, empty `function`, duplicate
/// `fields`, invalid `scale`, or zero `memory_mb`/`timeout_ms`.
pub(crate) fn build(language: Language, config: ScriptConfig) -> Result<Box<dyn Node>, Diagnostic> {
    let at = |k: &str| KeyPath::root().key(k);
    let source = match (config.script, config.file) {
        (Some(_), Some(_)) => {
            return Err(
                Diagnostic::error("Give \"script\" or \"file\", not both.").at_path(at("file"))
            );
        }
        (None, None) => {
            return Err(
                Diagnostic::error("Give the code in \"script\" or a \"file\".")
                    .at_path(at("script")),
            );
        }
        (Some(s), None) if s.trim().is_empty() => {
            return Err(Diagnostic::error("\"script\" can't be empty.").at_path(at("script")));
        }
        (Some(s), None) => Source::Inline(s),
        (None, Some(f)) => {
            file_read::check_file(&f)?;
            Source::File(f)
        }
    };
    if config.function.trim().is_empty() {
        return Err(Diagnostic::error("\"function\" can't be empty.").at_path(at("function")));
    }
    let mut seen = HashSet::with_capacity(config.fields.len());
    for (i, f) in config.fields.iter().enumerate() {
        let fat = KeyPath::root().key("fields").index(i);
        if f.name.trim().is_empty() {
            return Err(
                Diagnostic::error("Field \"name\" can't be empty.").at_path(fat.key("name"))
            );
        }
        if !seen.insert(f.name.clone()) {
            return Err(
                Diagnostic::error(format!("Field \"{}\" is listed twice.", f.name))
                    .at_path(fat.key("name")),
            );
        }
        if f.scale.is_some() && f.value_type != ValueType::BigNumber {
            return Err(Diagnostic::error(
                "\"scale\" only applies when \"type\" is \"big_number\".",
            )
            .at_path(fat.key("scale")));
        }
    }
    if config.replace_record && config.fields.is_empty() {
        return Err(Diagnostic::error(
            "\"replace_record: true\" requires at least one entry in \"fields\".",
        )
        .at_path(at("fields")));
    }
    let defaults = Limits::default();
    let memory = match config.memory_mb {
        Some(0) => {
            return Err(
                Diagnostic::error("\"memory_mb\" must be at least 1.").at_path(at("memory_mb"))
            );
        }
        Some(mb) => mb.saturating_mul(1 << 20),
        None => defaults.memory,
    };
    let time = match config.timeout_ms {
        Some(0) => {
            return Err(
                Diagnostic::error("\"timeout_ms\" must be at least 1.").at_path(at("timeout_ms"))
            );
        }
        Some(ms) => Duration::from_millis(ms),
        None => defaults.time,
    };

    Ok(Box::new(Runner::new(
        language,
        Checked {
            source,
            storage: config.storage,
            function: config.function,
            fields: config.fields,
            replace_record: config.replace_record,
            limits: Limits { memory, time },
        },
    )))
}
