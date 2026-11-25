//! Structured, user-facing problems found while checking a definition.
//!
//! Every problem has two layers (see `backend/AGENTS.md`, "Errors and warnings"):
//! a plain-language [`Diagnostic::summary`] first, then an optional technical
//! [`Diagnostic::detail`]. The [`Location`] says where it happened, so the CLI,
//! the API and Studio can each point at it their own way.

use std::fmt;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

mod parse;

/// How bad a problem is. Errors block a run, warnings never do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    /// The definition can't run until this is fixed.
    Error,
    /// Probably a mistake, but the definition still runs.
    Warning,
}

impl fmt::Display for Severity {
    /// Lowercase name, as printed by the CLI (`error`, `warning`).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Error => "error",
            Self::Warning => "warning",
        })
    }
}

/// One step of a [`KeyPath`]: a mapping key or a list index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathSegment {
    /// Key inside a mapping.
    Key(String),
    /// 0-based index inside a list.
    Index(usize),
}

/// Key path inside a document, e.g. `nodes[0].id`.
///
/// Kept as segments (not a string) so a key that itself contains `.` or `[`
/// still resolves to the right place in the source file.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KeyPath(Vec<PathSegment>);

impl KeyPath {
    /// The document root (empty path).
    pub fn root() -> Self {
        Self::default()
    }

    /// This path extended by a mapping key.
    #[must_use]
    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.0.push(PathSegment::Key(key.into()));
        self
    }

    /// This path extended by a list index.
    #[must_use]
    pub fn index(mut self, index: usize) -> Self {
        self.0.push(PathSegment::Index(index));
        self
    }

    /// The segments, outermost first.
    pub fn segments(&self) -> &[PathSegment] {
        &self.0
    }

    /// True for the document root.
    pub fn is_root(&self) -> bool {
        self.0.is_empty()
    }

    /// This path followed by every segment of `rest` (e.g. `nodes[0]` + `times`).
    #[must_use]
    pub fn join(mut self, rest: &KeyPath) -> Self {
        self.0.extend(rest.0.iter().cloned());
        self
    }
}

impl FromIterator<PathSegment> for KeyPath {
    /// Builds a path from segments, outermost first.
    fn from_iter<I: IntoIterator<Item = PathSegment>>(iter: I) -> Self {
        Self(iter.into_iter().collect())
    }
}

impl fmt::Display for KeyPath {
    /// `nodes[0].id` style. Keys that aren't plain identifiers are quoted
    /// (`layout["a.b"]`), so the text stays unambiguous. The root prints as `.`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_empty() {
            return f.write_str(".");
        }
        for (i, seg) in self.0.iter().enumerate() {
            match seg {
                PathSegment::Index(n) => write!(f, "[{n}]")?,
                PathSegment::Key(k) if is_plain_key(k) => {
                    if i > 0 {
                        f.write_str(".")?;
                    }
                    f.write_str(k)?;
                }
                PathSegment::Key(k) => write!(f, "[{k:?}]")?,
            }
        }
        Ok(())
    }
}

impl Serialize for KeyPath {
    /// Serialised as its display string, e.g. `"links[2].port"`.
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

/// True if `k` prints safely without quotes: non-empty, only `A-Za-z0-9_-`.
fn is_plain_key(k: &str) -> bool {
    !k.is_empty()
        && k.chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

/// Where a problem is. Every part is optional: fill in what is known.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Location {
    /// Id of the node or task involved, so Studio can badge it on the canvas.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<String>,
    /// Key path inside the file, e.g. `links[2].port`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>)]
    pub path: Option<KeyPath>,
    /// 1-based line in the source file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<u32>,
    /// 1-based column in the source file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<u32>,
}

impl Location {
    /// True when nothing about the location is known.
    pub fn is_empty(&self) -> bool {
        self.step.is_none() && self.path.is_none() && self.line.is_none()
    }
}

/// One problem: severity, plain summary, optional technical detail, location.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Diagnostic {
    /// Whether this blocks a run.
    pub severity: Severity,
    /// One short sentence in the user's terms. Safe to show as-is.
    pub summary: String,
    /// Technical cause (raw library message, expected type...), for debugging.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// Where the problem is.
    #[serde(default, skip_serializing_if = "Location::is_empty")]
    pub location: Location,
}

impl Diagnostic {
    /// New error with the given summary and no detail or location.
    pub fn error(summary: impl Into<String>) -> Self {
        Self::new(Severity::Error, summary.into())
    }

    /// New warning with the given summary and no detail or location.
    pub fn warning(summary: impl Into<String>) -> Self {
        Self::new(Severity::Warning, summary.into())
    }

    /// Shared constructor.
    fn new(severity: Severity, summary: String) -> Self {
        Self {
            severity,
            summary,
            detail: None,
            location: Location::default(),
        }
    }

    /// Sets the technical detail.
    #[must_use]
    pub fn with_detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    /// Sets the key path (e.g. `nodes[0].id`).
    #[must_use]
    pub fn at_path(mut self, path: KeyPath) -> Self {
        self.location.path = Some(path);
        self
    }

    /// Sets the node or task id.
    #[must_use]
    pub fn at_step(mut self, id: impl Into<String>) -> Self {
        self.location.step = Some(id.into());
        self
    }

    /// Sets the 1-based source line and column.
    #[must_use]
    pub fn at_line_col(mut self, line: u32, column: u32) -> Self {
        self.location.line = Some(line);
        self.location.column = Some(column);
        self
    }

    /// Re-roots the key path under `base`, for checks that only see part of a
    /// document (e.g. a node's config, reported as `nodes[2].times`).
    #[must_use]
    pub fn under(mut self, base: &KeyPath) -> Self {
        let rest = self.location.path.take().unwrap_or_default();
        self.location.path = Some(base.clone().join(&rest));
        self
    }

    /// True for [`Severity::Error`].
    pub fn is_error(&self) -> bool {
        self.severity == Severity::Error
    }
}

impl fmt::Display for Diagnostic {
    /// The summary only. Callers render detail and location themselves.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.summary)
    }
}

/// Every problem found in one definition, in the order they were found.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, ToSchema)]
#[serde(transparent)]
pub struct Diagnostics(Vec<Diagnostic>);

impl Diagnostics {
    /// Empty list.
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends one problem.
    pub fn push(&mut self, d: Diagnostic) {
        self.0.push(d);
    }

    /// Number of problems.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// True when there are no problems at all.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// All problems.
    pub fn iter(&self) -> std::slice::Iter<'_, Diagnostic> {
        self.0.iter()
    }

    /// All problems, mutably (e.g. to fill in line numbers later).
    pub fn iter_mut(&mut self) -> std::slice::IterMut<'_, Diagnostic> {
        self.0.iter_mut()
    }

    /// Number of errors.
    pub fn error_count(&self) -> usize {
        self.0.iter().filter(|d| d.is_error()).count()
    }

    /// Number of warnings.
    pub fn warning_count(&self) -> usize {
        self.len() - self.error_count()
    }

    /// True if at least one problem blocks a run.
    pub fn has_errors(&self) -> bool {
        self.0.iter().any(Diagnostic::is_error)
    }

    /// The first error, which is what a one-line message shows.
    pub fn first_error(&self) -> Option<&Diagnostic> {
        self.0.iter().find(|d| d.is_error())
    }

    /// `Err(Error::InvalidDefinition)` if there is any error, otherwise the warnings.
    ///
    /// # Errors
    /// [`crate::Error::InvalidDefinition`] carrying every problem (warnings included).
    pub fn into_result(self) -> crate::Result<Self> {
        if self.has_errors() {
            Err(crate::Error::InvalidDefinition(self))
        } else {
            Ok(self)
        }
    }
}

impl fmt::Display for Diagnostics {
    /// First error's summary (or first warning's), plus how many more there are.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Some(first) = self.first_error().or_else(|| self.0.first()) else {
            return f.write_str("no problems");
        };
        f.write_str(&first.summary)?;
        match self.len() - 1 {
            0 => Ok(()),
            1 => f.write_str(" (and 1 more problem)"),
            n => write!(f, " (and {n} more problems)"),
        }
    }
}

impl From<Diagnostic> for Diagnostics {
    /// A list with exactly one problem.
    fn from(d: Diagnostic) -> Self {
        Self(vec![d])
    }
}

impl FromIterator<Diagnostic> for Diagnostics {
    /// Collects problems in iteration order.
    fn from_iter<I: IntoIterator<Item = Diagnostic>>(iter: I) -> Self {
        Self(iter.into_iter().collect())
    }
}

impl Extend<Diagnostic> for Diagnostics {
    /// Appends problems in iteration order.
    fn extend<I: IntoIterator<Item = Diagnostic>>(&mut self, iter: I) {
        self.0.extend(iter);
    }
}

impl IntoIterator for Diagnostics {
    type Item = Diagnostic;
    type IntoIter = std::vec::IntoIter<Diagnostic>;

    /// Consumes the list.
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a> IntoIterator for &'a Diagnostics {
    type Item = &'a Diagnostic;
    type IntoIter = std::slice::Iter<'a, Diagnostic>;

    /// Borrows the list.
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// Builders fill each field, and `is_error` follows the severity.
    #[test]
    fn builders_fill_fields() {
        let path = KeyPath::root().key("nodes").index(0).key("id");
        let d = Diagnostic::error("bad")
            .with_detail("why")
            .at_path(path.clone())
            .at_step("gen")
            .at_line_col(3, 7);
        assert!(d.is_error());
        assert_eq!(d.to_string(), "bad");
        assert_eq!(d.detail.as_deref(), Some("why"));
        assert_eq!(
            d.location,
            Location {
                step: Some("gen".into()),
                path: Some(path),
                line: Some(3),
                column: Some(7),
            }
        );
        assert!(!Diagnostic::warning("hm").is_error());
    }

    /// JSON leaves out unknown parts, so the API stays compact.
    #[test]
    fn serialises_compactly() {
        assert_eq!(
            serde_json::to_value(Diagnostic::warning("w")).expect("json"),
            json!({ "severity": "warning", "summary": "w" })
        );
        let d = Diagnostic::error("e").at_path(KeyPath::root().key("kind"));
        assert_eq!(
            serde_json::to_value(Diagnostics::from(d)).expect("json"),
            json!([{ "severity": "error", "summary": "e", "location": { "path": "kind" } }])
        );
    }

    /// Counts, `has_errors` and `into_result` agree.
    #[test]
    fn counts_and_result() {
        let warn_only: Diagnostics = [Diagnostic::warning("w")].into_iter().collect();
        assert!(!warn_only.has_errors());
        assert_eq!(warn_only.clone().into_result().expect("ok").len(), 1);

        let mut both = warn_only;
        both.extend([Diagnostic::error("e1"), Diagnostic::error("e2")]);
        assert_eq!((both.error_count(), both.warning_count()), (2, 1));
        assert_eq!(both.first_error().map(|d| d.summary.as_str()), Some("e1"));
        assert!(matches!(
            both.into_result(),
            Err(crate::Error::InvalidDefinition(d)) if d.len() == 3
        ));
    }

    /// One-line display: first error, then how many more.
    #[test]
    fn display_summarises() {
        assert_eq!(Diagnostics::new().to_string(), "no problems");
        let one = Diagnostics::from(Diagnostic::error("a"));
        assert_eq!(one.to_string(), "a");
        let mut two = Diagnostics::from(Diagnostic::warning("w"));
        two.push(Diagnostic::error("e"));
        assert_eq!(two.to_string(), "e (and 1 more problem)");
        two.push(Diagnostic::error("x"));
        assert_eq!(two.to_string(), "e (and 2 more problems)");
        assert_eq!(Severity::Warning.to_string(), "warning");
    }

    /// Iteration works owned, borrowed and mutably.
    #[test]
    fn iterates() {
        let mut ds = Diagnostics::from(Diagnostic::error("a"));
        assert!(!ds.is_empty());
        for d in ds.iter_mut() {
            d.location.line = Some(1);
        }
        assert_eq!(
            (&ds)
                .into_iter()
                .filter_map(|d| d.location.line)
                .sum::<u32>(),
            1
        );
        assert_eq!(ds.iter().count(), 1);
        assert_eq!(ds.into_iter().count(), 1);
        assert!(Location::default().is_empty());
    }

    /// Paths print `a[0].b`, quote unusual keys, and serialise as that string.
    #[test]
    fn key_paths_print_unambiguously() {
        assert_eq!(KeyPath::root().to_string(), ".");
        assert!(KeyPath::root().is_root());
        let p = KeyPath::root().key("links").index(2).key("port");
        assert_eq!(p.to_string(), "links[2].port");
        assert_eq!(p.segments().len(), 3);
        let odd = KeyPath::root().key("layout").key("a.b").key("");
        assert_eq!(odd.to_string(), r#"layout["a.b"][""]"#);
        let top: KeyPath = [PathSegment::Index(1), PathSegment::Key("x".into())]
            .into_iter()
            .collect();
        assert_eq!(top.to_string(), "[1].x");
        assert_eq!(
            serde_json::to_value(&p).expect("json"),
            json!("links[2].port")
        );
    }

    /// `join` appends segments, and `under` re-roots a path (or the root) below a base.
    #[test]
    fn paths_join_and_reroot() {
        let base = KeyPath::root().key("nodes").index(1);
        let rest = KeyPath::root().key("times");
        assert_eq!(base.clone().join(&rest).to_string(), "nodes[1].times");
        let d = Diagnostic::error("x").at_path(rest).under(&base);
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("nodes[1].times")
        );
        let bare = Diagnostic::error("y").under(&base);
        assert_eq!(bare.location.path, Some(base));
    }
}
