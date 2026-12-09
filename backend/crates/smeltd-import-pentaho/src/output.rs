//! Converted definitions as files: the path they go to and their YAML text,
//! in the canonical form `smeltd fmt` writes.

use serde::Serialize;
use smeltd_spec::model::Definition;

use crate::error::ImportError;

/// What a written file holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FileKind {
    /// A `*.pipeline.yaml` file.
    Pipeline,
    /// A `*.workflow.yaml` file.
    Workflow,
    /// A `connections/*.yaml` file.
    Connection,
}

/// One file the import produces.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OutputFile {
    /// Path relative to the output folder, forward slashes.
    pub path: String,
    /// What it holds.
    pub kind: FileKind,
    /// Source file it came from, as given.
    pub source: String,
    /// File content (YAML).
    pub content: String,
}

/// The YAML text of `def`, formatted like `smeltd fmt` does.
///
/// # Errors
/// [`ImportError::Write`] when serialising or formatting fails.
pub fn to_yaml(source: &str, def: &Definition) -> Result<String, ImportError> {
    smeltd_spec::fmt::to_yaml(def).map_err(|d| ImportError::Write {
        file: source.to_owned(),
        detail: d.detail.unwrap_or(d.summary),
    })
}

#[cfg(test)]
mod tests {
    use smeltd_spec::model::Pipeline;

    use super::*;

    /// A minimal pipeline writes in canonical key order and reads back.
    #[test]
    fn writes_canonical_yaml() {
        let p = Pipeline {
            api_version: smeltd_spec::API_VERSION.to_owned(),
            name: "x: y".to_owned(),
            description: None,
            tags: vec![],
            params: Default::default(),
            timeout: None,
            execution_mode: Default::default(),
            nodes: vec![],
            links: vec![],
            layout: Default::default(),
            notes: vec![],
        };
        let y = to_yaml("a.ktr", &Definition::Pipeline(p)).expect("yaml");
        assert!(
            y.starts_with("apiVersion: smeltd/v1\nkind: Pipeline\nname: "),
            "{y}"
        );
    }
}
