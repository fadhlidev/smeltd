//! Loading definitions from YAML text or files.
//!
//! Loading runs in two stages so every problem can point at its place in the file:
//! 1. `serde-saphyr` reads the YAML into a `serde_value::Value`. Syntax errors
//!    (unclosed brackets, bad indentation, duplicate keys) carry line and column.
//! 2. The value is shaped into the model through [`crate::shape`], which keeps
//!    the key path of a mismatch. [`crate::source`] turns that path into a line
//!    and column, parsing the text a second time only when a problem exists.
//!
//! Before stage 2, a file in an older format is upgraded in memory by
//! [`crate::version`], with a warning.
//!
//! `kind` and `params` are read by hand instead of through serde attributes:
//! serde's tagged enums and nested custom types lose the key path, and the path
//! is what makes a message point at the right line.

use std::collections::BTreeMap;
use std::path::Path;

use serde_value::Value;
use smeltd_core::{Diagnostic, Diagnostics, KeyPath, Result};

use crate::model::Definition;
use crate::params::{self, Param};
use crate::{shape, source, suggest, version};

/// Accepted `kind` values, in the order they are suggested.
const KINDS: [&str; 2] = ["Pipeline", "Workflow"];

impl Definition {
    /// Reads one YAML document into the model, without the structural checks.
    ///
    /// # Errors
    /// The first syntax or shape problem, with its line and column when known.
    pub fn parse(src: &str) -> std::result::Result<Self, Diagnostics> {
        match Self::read(src) {
            Ok((def, found)) if !found.has_errors() => Ok(def),
            Ok((_, mut ds)) | Err(mut ds) => {
                source::fill_locations(src, &mut ds);
                Err(ds)
            }
        }
    }

    /// Parses `src` and runs every structural check.
    ///
    /// Returns the definition when it parsed, plus every problem found
    /// (errors and warnings), each with a line and column when known. Unknown
    /// keys don't stop the checks: they are reported and the rest is checked.
    /// Callers that add their own checks (e.g. the engine's node registry) can
    /// fill positions on those with [`source::fill_locations`].
    pub fn check_source(src: &str) -> (Option<Self>, Diagnostics) {
        let (def, mut ds) = match Self::read(src) {
            Ok((def, mut ds)) => {
                ds.extend(def.diagnose());
                (Some(def), ds)
            }
            Err(ds) => (None, ds),
        };
        source::fill_locations(src, &mut ds);
        (def, ds)
    }

    /// Reads YAML into the model. Unknown keys are dropped and returned as
    /// problems next to the definition; anything else that doesn't fit fails.
    fn read(src: &str) -> std::result::Result<(Self, Diagnostics), Diagnostics> {
        let value = serde_saphyr::from_str_with_options::<Value>(src, yaml_options())
            .map_err(|e| Diagnostics::from(syntax(&e)))?;
        from_value(value)
    }

    /// Parses one YAML document and validates it.
    ///
    /// # Errors
    /// [`smeltd_core::Error::InvalidDefinition`] with every problem if the YAML
    /// is malformed, doesn't match the model, or breaks a structural rule.
    pub fn from_yaml(src: &str) -> Result<Self> {
        let (def, ds) = Self::check_source(src);
        ds.into_result()?;
        // `parse` failing always yields at least one error, so `def` is set here.
        def.ok_or_else(unreachable_load)
    }

    /// Reads a file and delegates to [`Definition::from_yaml`].
    ///
    /// # Errors
    /// [`smeltd_core::Error::Io`] if the file can't be read, otherwise the same
    /// errors as `from_yaml`.
    pub fn from_path(path: &Path) -> Result<Self> {
        Self::from_yaml(&std::fs::read_to_string(path)?)
    }
}

/// YAML reader settings shared by every parse of a definition.
///
/// `strict_booleans` keeps YAML 1.1 words like `y`, `n`, `on`, `off` as text:
/// only `true`/`false` are booleans, so a key named `n` or a value `y` means
/// what it says. Snippets are off because positions travel in the diagnostic.
pub(crate) fn yaml_options() -> serde_saphyr::Options {
    serde_saphyr::options! { with_snippet: false, strict_booleans: true }
}

/// Fallback error for the impossible "no definition and no error" case.
fn unreachable_load() -> smeltd_core::Error {
    smeltd_core::Error::InvalidDefinition(Diagnostics::from(Diagnostic::error(
        "The file could not be read for an unknown reason.",
    )))
}

/// One YAML syntax error as a diagnostic: the library's user-facing wording,
/// its position, and the developer wording as detail.
pub(crate) fn syntax(e: &serde_saphyr::Error) -> Diagnostic {
    let plain = e.without_snippet().to_string();
    let user = e.render_with_formatter(&serde_saphyr::UserMessageFormatter);
    let mut d = Diagnostic::error(format!(
        "The file is not valid YAML: {}.",
        strip_position(&user)
    ))
    .with_detail(plain);
    if let Some(loc) = e.location() {
        let (line, col) = (u32::try_from(loc.line()), u32::try_from(loc.column()));
        if let (Ok(line), Ok(col)) = (line, col)
            && line > 0
        {
            d = d.at_line_col(line, col);
        }
    }
    d
}

/// Drops the trailing `" at line L, column C"` the library appends; the
/// position is carried separately in the diagnostic's location.
fn strip_position(msg: &str) -> &str {
    msg.rfind(" at line ")
        .map_or(msg, |i| &msg[..i])
        .trim_end_matches('.')
}

/// Shapes a parsed YAML value into a [`Definition`], with any unknown keys
/// that were dropped on the way.
fn from_value(value: Value) -> std::result::Result<(Definition, Diagnostics), Diagnostics> {
    let mut map =
        match value {
            Value::Map(map) => map,
            Value::Unit | Value::Option(None) => {
                return Err(Diagnostics::from(Diagnostic::error(
                "The file is empty. Start with apiVersion, kind, name and nodes (or tasks).",
            )
            .with_detail("empty document")));
            }
            other => {
                return Err(Diagnostics::from(
                    Diagnostic::error(format!(
                        "The file must be a mapping (key: value), but it is {}.",
                        shape::value_kind(&other)
                    ))
                    .with_detail("document root is not a mapping")
                    .at_path(KeyPath::root()),
                ));
            }
        };
    // Older formats are upgraded before anything reads the document.
    let upgraded = version::upgrade(&mut map)?;
    let kind = take_kind(&mut map)?;
    let params = take_params(&mut map)?;
    let rest = Value::Map(map);
    let (def, found) = match kind {
        Kind::Pipeline => {
            let (p, found) = shape::deserialize_all(rest);
            (p.map(Definition::Pipeline), found)
        }
        Kind::Workflow => {
            let (w, found) = shape::deserialize_all(rest);
            (w.map(Definition::Workflow), found)
        }
    };
    let mut found: Diagnostics = found.into_iter().collect();
    found.extend(upgraded);
    let Some(mut def) = def else {
        return Err(found);
    };
    match &mut def {
        Definition::Pipeline(p) => p.params = params,
        Definition::Workflow(w) => w.params = params,
    }
    Ok((def, found))
}

/// The two document kinds.
enum Kind {
    /// `kind: Pipeline`.
    Pipeline,
    /// `kind: Workflow`.
    Workflow,
}

/// Removes and reads `kind`, suggesting the closest valid value on a typo.
fn take_kind(map: &mut BTreeMap<Value, Value>) -> std::result::Result<Kind, Diagnostic> {
    let at = KeyPath::root().key("kind");
    let Some(raw) = map.remove(&Value::String("kind".into())) else {
        return Err(
            Diagnostic::error("Missing \"kind\". Add kind: Pipeline or kind: Workflow.")
                .with_detail("missing field `kind`")
                .at_path(KeyPath::root()),
        );
    };
    match raw {
        Value::String(s) if s == "Pipeline" => Ok(Kind::Pipeline),
        Value::String(s) if s == "Workflow" => Ok(Kind::Workflow),
        Value::String(s) => {
            let hint = suggest::hint(&s, KINDS);
            let hint = if hint.is_empty() {
                " Use Pipeline or Workflow.".to_owned()
            } else {
                hint
            };
            Err(
                Diagnostic::error(format!("\"{s}\" is not a valid value for \"kind\".{hint}"))
                    .with_detail(format!(
                        "kind: unknown variant `{s}`, expected `Pipeline` or `Workflow`"
                    ))
                    .at_path(at),
            )
        }
        other => Err(Diagnostic::error(format!(
            "\"kind\" must be Pipeline or Workflow, but it is {}.",
            shape::value_kind(&other)
        ))
        .with_detail("kind: expected a string")
        .at_path(at)),
    }
}

/// Removes and reads `params`, one declaration at a time so each problem keeps
/// its full path (e.g. `params.N.type`).
fn take_params(
    map: &mut BTreeMap<Value, Value>,
) -> std::result::Result<BTreeMap<String, Param>, Diagnostic> {
    let base = KeyPath::root().key("params");
    let Some(raw) = map.remove(&Value::String("params".into())) else {
        return Ok(BTreeMap::new());
    };
    if matches!(raw, Value::Unit | Value::Option(None)) {
        return Ok(BTreeMap::new());
    }
    let decls: BTreeMap<String, Value> = shape::deserialize(raw).map_err(|d| d.under(&base))?;
    decls
        .into_iter()
        .map(|(name, v)| {
            let at = base.clone().key(&name);
            params::from_value(v)
                .map(|p| (name, p))
                .map_err(|d| d.under(&at))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use smeltd_core::Error;

    use super::*;
    use crate::fixtures::{PIPELINE, WORKFLOW};

    /// The single problem of a document that fails to parse.
    fn parse_err(src: &str) -> Diagnostic {
        let ds = Definition::parse(src).expect_err(src);
        assert_eq!(ds.len(), 1, "{ds:?}");
        ds.into_iter().next().expect("one")
    }

    /// `(summary, path, line, column)` of a parse failure.
    fn said(src: &str) -> (String, String, Option<u32>, Option<u32>) {
        let d = parse_err(src);
        (
            d.summary,
            d.location.path.map(|p| p.to_string()).unwrap_or_default(),
            d.location.line,
            d.location.column,
        )
    }

    /// Both fixture kinds load successfully.
    #[test]
    fn loads_valid_documents() {
        assert_eq!(
            Definition::from_yaml(PIPELINE).expect("pipeline").name(),
            "demo"
        );
        assert_eq!(
            Definition::from_yaml(WORKFLOW).expect("workflow").name(),
            "nightly"
        );
    }

    /// Malformed YAML maps to `InvalidDefinition`, not a panic or an I/O error.
    #[test]
    fn malformed_yaml_is_invalid_definition() {
        for src in ["", "::", "kind: [", "just a string", "- a"] {
            let err = Definition::from_yaml(src).expect_err(src);
            assert!(matches!(err, Error::InvalidDefinition(_)), "{src}: {err}");
        }
    }

    /// Syntax errors use plain wording, keep the raw message, and carry a position.
    #[test]
    fn syntax_errors_have_positions() {
        let (summary, _, line, col) = said("kind: Pipeline\nnodes: [\n");
        assert!(
            summary.starts_with("The file is not valid YAML: "),
            "{summary}"
        );
        assert!(!summary.contains(" at line "), "{summary}");
        assert_eq!((line, col), (Some(2), Some(8)));

        let d = parse_err("a: 1\na: 2\n");
        assert_eq!(
            d.summary,
            "The file is not valid YAML: duplicate mapping key `a` is not allowed here."
        );
        assert!(
            d.detail
                .as_deref()
                .is_some_and(|s| s.contains("duplicate mapping key"))
        );
        assert_eq!((d.location.line, d.location.column), (Some(2), Some(1)));
        assert_eq!(said("a: 1\n---\nb: 2\n").2, Some(3));
    }

    /// Empty files and non-mapping roots get a clear first step.
    #[test]
    fn explains_bad_roots() {
        assert!(said("").0.starts_with("The file is empty."));
        assert!(
            said("# only a comment\n")
                .0
                .starts_with("The file is empty.")
        );
        assert_eq!(
            said("just text").0,
            "The file must be a mapping (key: value), but it is text."
        );
        assert!(said("- a").0.ends_with("but it is a list."));
    }

    /// `kind` problems: missing, typo (with suggestion), unknown, wrong type.
    #[test]
    fn explains_kind_problems() {
        assert_eq!(
            said("name: x").0,
            "Missing \"kind\". Add kind: Pipeline or kind: Workflow."
        );
        let typo = said("apiVersion: smeltd/v1\nkind: pipeline\nname: x\nnodes: []\n");
        assert_eq!(
            typo,
            (
                "\"pipeline\" is not a valid value for \"kind\". Did you mean \"Pipeline\"?".into(),
                "kind".into(),
                Some(2),
                Some(1)
            )
        );
        assert_eq!(
            said("kind: Job").0,
            "\"Job\" is not a valid value for \"kind\". Use Pipeline or Workflow."
        );
        assert_eq!(
            said("kind: [a]").0,
            "\"kind\" must be Pipeline or Workflow, but it is a list."
        );
    }

    /// Shape problems name the key, suggest fixes, and point at the line.
    #[test]
    fn shape_errors_point_at_keys() {
        let typo = PIPELINE.replace("links:", "lnks:");
        let (summary, path, line, _) = said(&typo);
        assert_eq!(summary, "Unknown key \"lnks\". Did you mean \"links\"?");
        assert_eq!((path.as_str(), line), ("lnks", Some(8)));

        let (summary, path, line, col) = said(&PIPELINE.replace("to: log", "to: [log]"));
        assert_eq!(summary, "\"to\" must be text, but it is a list.");
        assert_eq!(
            (path.as_str(), line, col),
            ("links[0].to", Some(9), Some(18))
        );

        assert_eq!(
            said("apiVersion: smeltd/v1\nkind: Pipeline\nname: x\n").0,
            "Missing \"nodes\"."
        );
    }

    /// An unknown key doesn't hide other problems: all are reported, in place.
    #[test]
    fn check_source_reports_past_unknown_keys() {
        let src = "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  \
                   - { id: a, type: t }\n  - { id: a, type: t }\nlinks:\n  \
                   - { from: a, to: lgo, prt: x }\n";
        let (def, ds) = Definition::check_source(src);
        assert!(def.is_some(), "unknown keys are dropped, the rest loads");
        let found: Vec<(String, Option<u32>)> = ds
            .iter()
            .map(|d| {
                (
                    d.location
                        .path
                        .as_ref()
                        .map(ToString::to_string)
                        .unwrap_or_default(),
                    d.location.line,
                )
            })
            .collect();
        assert_eq!(ds.error_count(), 3, "{ds:?}");
        assert_eq!(found[0], ("links[0].prt".into(), Some(8)));
        assert!(ds.iter().any(|d| d.summary.contains("twice")), "{ds:?}");
        assert!(ds.iter().any(|d| d.summary.contains("\"lgo\"")), "{ds:?}");
        // `parse` still refuses a file with unknown keys.
        assert_eq!(Definition::parse(src).expect_err("unknown key").len(), 1);
    }

    /// Parameter problems keep their full path below `params`.
    #[test]
    fn param_errors_keep_their_path() {
        let src = format!("{PIPELINE}params:\n  N: {{ type: intt }}\n");
        let (summary, path, line, _) = said(&src);
        assert_eq!(
            summary,
            "\"intt\" is not a valid value for \"type\". Did you mean \"integer\"?"
        );
        assert_eq!((path.as_str(), line), ("params.N.type", Some(11)));
        assert!(
            said(&format!("{WORKFLOW}params: [a]\n"))
                .0
                .contains("must be a mapping")
        );
        let empty = Definition::parse(&format!("{WORKFLOW}params:\n")).expect("null params");
        assert!(empty.params().is_empty());
    }

    /// `from_yaml` runs validation, so structurally wrong documents are rejected
    /// and the problem points at the offending line.
    #[test]
    fn from_yaml_validates() {
        let bad = PIPELINE.replace("to: log", "to: nope");
        let Err(Error::InvalidDefinition(ds)) = Definition::from_yaml(&bad) else {
            panic!("expected InvalidDefinition")
        };
        let d = ds.first_error().expect("error");
        assert_eq!(d.location.line, Some(9));
    }

    /// `check_source` returns the definition even when structural checks fail.
    #[test]
    fn check_source_keeps_the_definition() {
        let (def, ds) = Definition::check_source(&PIPELINE.replace("to: log", "to: nope"));
        assert!(def.is_some() && ds.has_errors());
        let (def, ds) = Definition::check_source("::");
        assert!(def.is_none() && ds.has_errors());
        let (def, ds) = Definition::check_source(PIPELINE);
        assert!(def.is_some() && ds.is_empty());
    }

    /// Reading a real file works, and a missing file is an `Io` error.
    #[test]
    fn from_path_reads_files_and_reports_io_errors() {
        let dir = std::env::temp_dir().join(format!("smeltd-spec-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("tmp dir");
        let file = dir.join("demo.pipeline.yaml");
        std::fs::write(&file, PIPELINE).expect("write fixture");

        assert_eq!(Definition::from_path(&file).expect("load").name(), "demo");
        assert!(matches!(
            Definition::from_path(&dir.join("missing.yaml")),
            Err(Error::Io(_))
        ));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The shipped examples must always stay loadable.
    #[test]
    fn bundled_examples_load() {
        let examples = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples");
        for name in ["hello.pipeline.yaml", "hello.workflow.yaml"] {
            Definition::from_path(&examples.join(name)).unwrap_or_else(|e| panic!("{name}: {e}"));
        }
    }

    /// Helper wording edge cases.
    #[test]
    fn helpers() {
        assert_eq!(strip_position("bad thing at line 1, column 2"), "bad thing");
        assert_eq!(strip_position("no position."), "no position");
        assert!(matches!(unreachable_load(), Error::InvalidDefinition(_)));
    }
}
