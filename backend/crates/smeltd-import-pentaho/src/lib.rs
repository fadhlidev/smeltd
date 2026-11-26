//! One-way importer: pipeline (`.ktr`) and workflow (`.kjb`) files of the
//! tool Smeltd replaces, into `*.pipeline.yaml` / `*.workflow.yaml`.
//!
//! The importer never runs anything. It reads the source XML, maps every
//! step to a node or task through [`mapping`], and returns the files to
//! write plus a [`Report`] of what changed on the way. Steps with no
//! counterpart become `dummy` placeholders with their original settings in
//! a sticky note, so a converted file always loads and the gaps are visible.
//!
//! Source vocabulary stays inside this crate; everything it outputs uses
//! Smeltd's own.

mod batch;
mod connections;
mod convert;
mod error;
mod fields;
mod ids;
pub mod mapping;
mod output;
mod params;
mod paths;
mod pipeline;
mod report;
mod upload;
mod vars;
mod workflow;
mod xml;

use smeltd_spec::model::Definition;

pub use batch::import;
pub use error::ImportError;
pub use output::{FileKind, OutputFile};
pub use report::{Code, Entry, Level, Report};
pub use upload::{Limits, Source};

/// Everything one import produced.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct Import {
    /// Files to write, paths relative to the output folder.
    pub files: Vec<OutputFile>,
    /// What happened, step by step.
    pub report: Report,
}

/// What a source file holds, judged by its name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceKind {
    /// A pipeline file (`.ktr`).
    Pipeline,
    /// A workflow file (`.kjb`).
    Workflow,
}

impl SourceKind {
    /// The kind of the file named `name`, `None` when it can't be imported.
    pub fn of(name: &str) -> Option<Self> {
        let ext = name.rsplit_once('.')?.1;
        if ext.eq_ignore_ascii_case("ktr") {
            Some(Self::Pipeline)
        } else if ext.eq_ignore_ascii_case("kjb") {
            Some(Self::Workflow)
        } else {
            None
        }
    }
}

/// Converts one source file named `name` (a path inside the upload, used
/// for output paths and in the report) holding `bytes`.
///
/// # Errors
/// An [`ImportError`] when the file can't be read at all: unknown kind,
/// bad character set, broken XML or the wrong document. Problems with
/// single steps go to the report instead.
pub fn import_file(name: &str, bytes: &[u8]) -> Result<Import, ImportError> {
    let source = name.replace('\\', "/");
    convert_one(&source, bytes)?.finish()
}

/// One source file converted, its definition not yet written as YAML so
/// a batch can still point its references at the other files.
#[derive(Debug)]
pub(crate) struct Converted {
    /// Output path of the definition.
    pub path: String,
    /// Source path, forward slashes.
    pub source: String,
    /// The definition.
    pub definition: Definition,
    /// Connection files it declares.
    pub connections: Vec<OutputFile>,
    /// What happened.
    pub report: Report,
}

impl Converted {
    /// The files and the report, the definition written as YAML.
    ///
    /// # Errors
    /// [`ImportError::Write`] when the definition can't be written.
    pub(crate) fn finish(self) -> Result<Import, ImportError> {
        let kind = match self.definition {
            Definition::Pipeline(_) => FileKind::Pipeline,
            Definition::Workflow(_) => FileKind::Workflow,
        };
        let content = output::to_yaml(&self.source, &self.definition)?;
        let mut files = vec![OutputFile {
            path: self.path,
            kind,
            source: self.source,
            content,
        }];
        files.extend(self.connections);
        Ok(Import {
            files,
            report: self.report,
        })
    }
}

/// Reads and converts the source `source` (forward slashes) holding
/// `bytes`.
///
/// # Errors
/// See [`import_file`].
pub(crate) fn convert_one(source: &str, bytes: &[u8]) -> Result<Converted, ImportError> {
    let kind = SourceKind::of(source).ok_or_else(|| ImportError::UnknownKind {
        file: source.to_owned(),
    })?;
    let text = xml::decode(source, bytes)?;
    let doc = xml::parse(source, &text)?;
    let (dir, stem) = split(source);
    let (definition, mut report, ext) = match kind {
        SourceKind::Pipeline => {
            let (p, report) = pipeline::convert(source, &doc, stem)?;
            (Definition::Pipeline(p), report, "pipeline")
        }
        SourceKind::Workflow => {
            let (w, report) = workflow::convert(source, &doc, stem)?;
            (Definition::Workflow(w), report, "workflow")
        }
    };
    let connections = connections::convert(source, doc.root_element(), &mut report);
    Ok(Converted {
        path: format!("{dir}{}.{ext}.yaml", ids::slug(stem)),
        source: source.to_owned(),
        definition,
        connections,
        report,
    })
}

/// `(folder with trailing slash or "", file stem)` of a forward-slash path.
pub(crate) fn split(path: &str) -> (&str, &str) {
    let (dir, file) = match path.rfind('/') {
        Some(i) => (&path[..=i], &path[i + 1..]),
        None => ("", path),
    };
    let stem = file.rsplit_once('.').map_or(file, |(s, _)| s);
    (dir, stem)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Kinds by extension, any case.
    #[test]
    fn kinds() {
        assert_eq!(SourceKind::of("a.ktr"), Some(SourceKind::Pipeline));
        assert_eq!(SourceKind::of("dir/A.KTR"), Some(SourceKind::Pipeline));
        assert_eq!(SourceKind::of("a.kjb"), Some(SourceKind::Workflow));
        assert_eq!(SourceKind::of("B.KJB"), Some(SourceKind::Workflow));
        assert_eq!(SourceKind::of("a.txt"), None);
        assert_eq!(SourceKind::of("ktr"), None);
    }

    /// Folders are kept, extensions dropped.
    #[test]
    fn splits_paths() {
        assert_eq!(split("a/b/c.ktr"), ("a/b/", "c"));
        assert_eq!(split("c.ktr"), ("", "c"));
        assert_eq!(split("noext"), ("", "noext"));
    }

    /// Unknown kinds and broken files fail as a whole.
    #[test]
    fn rejects_unreadable_input() {
        assert!(matches!(
            import_file("a.txt", b""),
            Err(ImportError::UnknownKind { .. })
        ));
        assert!(matches!(
            import_file("a.ktr", b"<transformation>"),
            Err(ImportError::Xml { .. })
        ));
        assert!(matches!(
            import_file("a.ktr", b"<job/>"),
            Err(ImportError::WrongRoot { .. })
        ));
        assert!(matches!(
            import_file("a.kjb", b"<transformation/>"),
            Err(ImportError::WrongRoot { .. })
        ));
    }

    /// Backslashes become forward slashes; the path is slugged.
    #[test]
    fn output_path() {
        let i = import_file("dir\\Load Orders.ktr", b"<transformation/>").expect("import");
        assert_eq!(i.files[0].path, "dir/load_orders.pipeline.yaml");
        assert_eq!(i.files[0].source, "dir/Load Orders.ktr");
        assert_eq!(i.files[0].kind, FileKind::Pipeline);
        let i = import_file("Nightly Run.kjb", b"<job/>").expect("import");
        assert_eq!(i.files[0].path, "nightly_run.workflow.yaml");
        assert_eq!(i.files[0].kind, FileKind::Workflow);
    }
}
