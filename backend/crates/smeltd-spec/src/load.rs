//! Loading definitions from YAML text or files. Every successful load is
//! already validated, so callers never see a half-checked definition.

use std::path::Path;

use smeltd_core::{Error, Result};

use crate::model::Definition;

impl Definition {
    /// Parses one YAML document and validates it.
    ///
    /// # Errors
    /// [`Error::InvalidDefinition`] if the YAML is malformed, doesn't match the
    /// model, or fails [`Definition::validate`].
    pub fn from_yaml(src: &str) -> Result<Self> {
        let def: Self =
            serde_norway::from_str(src).map_err(|e| Error::InvalidDefinition(e.to_string()))?;
        def.validate()?;
        Ok(def)
    }

    /// Reads a file and delegates to [`Definition::from_yaml`].
    ///
    /// # Errors
    /// [`Error::Io`] if the file can't be read, otherwise the same errors as `from_yaml`.
    pub fn from_path(path: &Path) -> Result<Self> {
        Self::from_yaml(&std::fs::read_to_string(path)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::{PIPELINE, WORKFLOW};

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
        for src in ["", "::", "kind: [", "just a string"] {
            let err = Definition::from_yaml(src).expect_err(src);
            assert!(matches!(err, Error::InvalidDefinition(_)), "{src}: {err}");
        }
    }

    /// `from_yaml` runs validation, so structurally wrong documents are rejected.
    #[test]
    fn from_yaml_validates() {
        let bad = PIPELINE.replace("to: log", "to: nope");
        assert!(matches!(
            Definition::from_yaml(&bad),
            Err(Error::InvalidDefinition(_))
        ));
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
}
