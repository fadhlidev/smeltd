//! What an import did, step by step: which nodes and tasks were converted,
//! which became placeholders, which settings were dropped and which
//! references could not be resolved. The CLI prints it, the API returns it
//! as JSON and Studio shows it next to the preview.

use serde::Serialize;

/// How much an entry matters to the user.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Level {
    /// Something converted as expected.
    Info,
    /// The output works but differs from the source; worth a look.
    Warning,
    /// Part of the source could not be imported at all.
    Error,
}

/// What happened, as a stable machine-readable code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Code {
    /// A step became a node or task with the same behaviour.
    Converted,
    /// A step has no counterpart yet and became a `dummy` placeholder.
    Placeholder,
    /// A step or link was left out on purpose (e.g. disabled in the source).
    Skipped,
    /// A setting has no counterpart and was left out.
    DroppedSetting,
    /// A setting was changed to the closest supported value.
    ChangedSetting,
    /// A file, connection or step named in the source was not found.
    UnresolvedReference,
    /// A password was replaced by a `${secret:...}` reference.
    SecretReference,
}

/// One line of the report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Entry {
    /// How much it matters.
    pub level: Level,
    /// What happened.
    pub code: Code,
    /// Source file (path inside the upload), forward slashes.
    pub source: String,
    /// Step name in the source file, when the entry is about one step.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub step: Option<String>,
    /// Id of the node or task it became, when there is one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// One plain sentence, safe to show as-is.
    pub message: String,
    /// Technical detail (original plugin id, raw value), for debugging.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

impl Entry {
    /// An entry about the file `source`, with no step, id or detail yet.
    pub fn new(level: Level, code: Code, source: &str, message: impl Into<String>) -> Self {
        Self {
            level,
            code,
            source: source.to_owned(),
            step: None,
            id: None,
            message: message.into(),
            detail: None,
        }
    }

    /// The same entry, about the source step `name`.
    #[must_use]
    pub fn step(mut self, name: &str) -> Self {
        self.step = Some(name.to_owned());
        self
    }

    /// The same entry, naming the node or task id it became.
    #[must_use]
    pub fn id(mut self, id: &str) -> Self {
        self.id = Some(id.to_owned());
        self
    }

    /// The same entry with a technical detail.
    #[must_use]
    pub fn detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }
}

/// Every entry of one import, in the order they were found.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct Report(Vec<Entry>);

impl Report {
    /// Adds one entry.
    pub fn push(&mut self, entry: Entry) {
        self.0.push(entry);
    }

    /// All entries.
    pub fn entries(&self) -> &[Entry] {
        &self.0
    }

    /// Adds every entry of `other` after the current ones.
    pub fn extend(&mut self, other: Report) {
        self.0.extend(other.0);
    }

    /// Number of entries with `code`.
    pub fn count(&self, code: Code) -> usize {
        self.0.iter().filter(|e| e.code == code).count()
    }

    /// The worst level found, `None` when the report is empty.
    pub fn worst(&self) -> Option<Level> {
        self.0.iter().map(|e| e.level).max()
    }

    /// True when everything converted cleanly: no warning and no error.
    pub fn is_clean(&self) -> bool {
        self.worst().is_none_or(|l| l == Level::Info)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A test entry at `level` with `code`.
    fn entry(level: Level, code: Code) -> Entry {
        Entry::new(level, code, "a.ktr", "m")
    }

    /// The builder fills step, id and detail.
    #[test]
    fn builder() {
        let e = entry(Level::Info, Code::Converted)
            .step("S")
            .id("s")
            .detail("d");
        assert_eq!(e.step.as_deref(), Some("S"));
        assert_eq!(e.id.as_deref(), Some("s"));
        assert_eq!(e.detail.as_deref(), Some("d"));
    }

    /// Empty reports are clean and have no worst level.
    #[test]
    fn empty_is_clean() {
        let r = Report::default();
        assert!(r.is_clean());
        assert_eq!(r.worst(), None);
        assert!(r.entries().is_empty());
    }

    /// Counts by code, worst level wins, warnings make it unclean.
    #[test]
    fn counts_and_levels() {
        let mut r = Report::default();
        r.push(entry(Level::Info, Code::Converted));
        assert!(r.is_clean());
        let mut more = Report::default();
        more.push(entry(Level::Warning, Code::Placeholder));
        more.push(entry(Level::Info, Code::Converted));
        r.extend(more);
        assert_eq!(r.count(Code::Converted), 2);
        assert_eq!(r.count(Code::Placeholder), 1);
        assert_eq!(r.worst(), Some(Level::Warning));
        assert!(!r.is_clean());
        r.push(entry(Level::Error, Code::UnresolvedReference));
        assert_eq!(r.worst(), Some(Level::Error));
    }

    /// JSON uses snake_case codes and leaves out unknown parts.
    #[test]
    fn serialises_snake_case() {
        let mut r = Report::default();
        r.push(entry(Level::Warning, Code::DroppedSetting));
        let json = serde_json::to_value(&r).expect("json");
        assert_eq!(
            json,
            serde_json::json!([{
                "level": "warning", "code": "dropped_setting",
                "source": "a.ktr", "message": "m"
            }])
        );
    }
}
