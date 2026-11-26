//! What an upload holds: single `.ktr` / `.kjb` files, ZIP archives of
//! them and repository exports (one `.xml` with many definitions), all
//! unpacked into a flat list of source files with safe relative paths.
//! Limits on file count and size keep a hostile upload (a ZIP bomb, a
//! million tiny entries) from exhausting memory.

use std::io::{Cursor, Read};

use crate::error::ImportError;
use crate::report::{Code, Entry, Level, Report};
use crate::{SourceKind, paths, xml};

/// Root element of a repository export.
const REPOSITORY: &str = "repository";

/// One source file of an upload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Source {
    /// Path inside the upload, forward slashes. It names the output files.
    pub path: String,
    /// File content.
    pub bytes: Vec<u8>,
}

impl Source {
    /// A source named `path` holding `bytes`.
    pub fn new(path: impl Into<String>, bytes: impl Into<Vec<u8>>) -> Self {
        Self {
            path: path.into(),
            bytes: bytes.into(),
        }
    }
}

/// How much one import may read. The CLI and the server fill it from
/// `SMELTD_IMPORT_MAX_FILES` / `SMELTD_IMPORT_MAX_BYTES`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Most definition files in one import, archives and exports unpacked.
    pub max_files: usize,
    /// Most bytes in one import, archives counted unpacked.
    pub max_bytes: u64,
}

impl Default for Limits {
    /// 2 000 files and 256 MiB: far above a real project, low enough for a
    /// server to hold in memory.
    fn default() -> Self {
        Self {
            max_files: 2_000,
            max_bytes: 256 * 1024 * 1024,
        }
    }
}

/// What is left of the [`Limits`] while an upload is unpacked.
#[derive(Debug)]
pub struct Budget {
    /// The limits, for messages.
    limits: Limits,
    /// Definition files found so far.
    files: usize,
    /// Bytes read so far.
    bytes: u64,
}

impl Budget {
    /// A full budget of `limits`.
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            files: 0,
            bytes: 0,
        }
    }

    /// Bytes that may still be read.
    fn bytes_left(&self) -> u64 {
        self.limits.max_bytes.saturating_sub(self.bytes)
    }

    /// Counts `n` more bytes read from `file`.
    ///
    /// # Errors
    /// [`ImportError::TooBig`] when they cross the byte limit.
    fn take_bytes(&mut self, file: &str, n: u64) -> Result<(), ImportError> {
        if n > self.bytes_left() {
            return Err(ImportError::TooBig {
                file: file.to_owned(),
                what: format!("more than {} bytes", self.limits.max_bytes),
            });
        }
        self.bytes += n;
        Ok(())
    }

    /// Counts one more definition file from `file`.
    ///
    /// # Errors
    /// [`ImportError::TooBig`] when it crosses the file limit.
    fn take_file(&mut self, file: &str) -> Result<(), ImportError> {
        if self.files >= self.limits.max_files {
            return Err(ImportError::TooBig {
                file: file.to_owned(),
                what: format!("more than {} files", self.limits.max_files),
            });
        }
        self.files += 1;
        Ok(())
    }
}

/// Unpacks the upload `src` into definition files added to `out`. Files an
/// archive holds that can't be imported are left out, and noted in
/// `report` when they look like they were meant to be.
///
/// # Errors
/// An [`ImportError`] for the upload as a whole: unknown kind, unsafe path,
/// limits crossed, an unreadable archive or export.
pub fn unpack(
    src: Source,
    budget: &mut Budget,
    out: &mut Vec<Source>,
    report: &mut Report,
) -> Result<(), ImportError> {
    let path = paths::safe(&src.path, &src.path)?;
    budget.take_bytes(&path, src.bytes.len() as u64)?;
    match extension(&path).as_deref() {
        Some("zip") => unzip(&path, &src.bytes, budget, out, report),
        Some("xml") => repository(&path, &src.bytes, budget, out),
        _ if SourceKind::of(&path).is_some() => {
            budget.take_file(&path)?;
            out.push(Source::new(path, src.bytes));
            Ok(())
        }
        _ => Err(ImportError::UnknownKind { file: path }),
    }
}

/// Lowercase extension of `path`, if any.
fn extension(path: &str) -> Option<String> {
    let file = path.rsplit('/').next().unwrap_or(path);
    Some(file.rsplit_once('.')?.1.to_ascii_lowercase())
}

/// The definition files and repository exports inside the archive `name`.
/// Folders, links, nested archives and other files are left out.
///
/// # Errors
/// [`ImportError::Archive`] when the archive or an entry can't be read,
/// [`ImportError::UnsafePath`] for an entry that leaves the folder,
/// [`ImportError::TooBig`] when the limits are crossed.
fn unzip(
    name: &str,
    bytes: &[u8],
    budget: &mut Budget,
    out: &mut Vec<Source>,
    report: &mut Report,
) -> Result<(), ImportError> {
    let archive_error = |e: &dyn std::fmt::Display| ImportError::Archive {
        file: name.to_owned(),
        detail: e.to_string(),
    };
    let mut zip = zip::ZipArchive::new(Cursor::new(bytes)).map_err(|e| archive_error(&e))?;
    let (dir, _) = crate::split(name);
    for i in 0..zip.len() {
        let mut entry = zip.by_index(i).map_err(|e| archive_error(&e))?;
        if !entry.is_file() {
            continue;
        }
        let raw = entry.name().map_err(|e| archive_error(&e))?.into_owned();
        let inner = paths::safe(name, &raw)?;
        let path = format!("{dir}{inner}");
        let ext = extension(&path);
        let wanted = SourceKind::of(&path).is_some() || ext.as_deref() == Some("xml");
        if !wanted {
            if ext.as_deref() == Some("zip") {
                report.push(Entry::new(
                    Level::Warning,
                    Code::Skipped,
                    &path,
                    "Archives inside an archive are not opened. Unpack it and import it on its own.",
                ));
            }
            continue;
        }
        // The declared size can lie; read one byte past the budget to tell.
        let left = budget.bytes_left();
        let mut data = Vec::with_capacity(usize::try_from(entry.size().min(left)).unwrap_or(0));
        entry
            .by_ref()
            .take(left.saturating_add(1))
            .read_to_end(&mut data)
            .map_err(|e| archive_error(&e))?;
        budget.take_bytes(name, data.len() as u64)?;
        if ext.as_deref() == Some("xml") {
            if !is_repository(&data) {
                report.push(Entry::new(
                    Level::Info,
                    Code::Skipped,
                    &path,
                    "Not a repository export; left out.",
                ));
                continue;
            }
            repository(&path, &data, budget, out)?;
        } else {
            budget.take_file(name)?;
            out.push(Source::new(path, data));
        }
    }
    Ok(())
}

/// True when `bytes` look like a repository export: the root element is
/// `<repository>`. Only the start is read.
fn is_repository(bytes: &[u8]) -> bool {
    let head = &bytes[..bytes.len().min(4096)];
    let text = String::from_utf8_lossy(head);
    let mut rest = text.as_ref();
    // Skip the declaration, comments and processing instructions.
    while let Some(at) = rest.find('<') {
        rest = &rest[at + 1..];
        if rest.starts_with('?') || rest.starts_with('!') {
            continue;
        }
        return rest.starts_with(REPOSITORY)
            && rest[REPOSITORY.len()..].starts_with(|c: char| c == '>' || c.is_whitespace());
    }
    false
}

/// The pipelines and workflows of the repository export `name`, each as a
/// file at its repository folder (relative to the export's own folder).
///
/// # Errors
/// [`ImportError::Encoding`] / [`ImportError::Xml`] when the export can't
/// be read, [`ImportError::WrongRoot`] when it isn't an export,
/// [`ImportError::UnsafePath`] for a folder or name that leaves the folder,
/// [`ImportError::TooBig`] when the file limit is crossed.
fn repository(
    name: &str,
    bytes: &[u8],
    budget: &mut Budget,
    out: &mut Vec<Source>,
) -> Result<(), ImportError> {
    let text = xml::decode(name, bytes)?;
    let doc = xml::parse(name, &text)?;
    let root = doc.root_element();
    if !root.has_tag_name(REPOSITORY) {
        return Err(ImportError::WrongRoot {
            file: name.to_owned(),
            expected: "repository export",
            found: root.tag_name().name().to_owned(),
        });
    }
    let (dir, _) = crate::split(name);
    let groups = [
        ("transformations", crate::pipeline::ROOT, "ktr"),
        ("jobs", crate::workflow::ROOT, "kjb"),
    ];
    for (group, tag, ext) in groups {
        for list in xml::children(root, group) {
            for def in xml::children(list, tag) {
                // A pipeline keeps its name and folder under <info>.
                let info = xml::child(def, "info").unwrap_or(def);
                let def_name = xml::trimmed(info, "name").unwrap_or(tag);
                let folder = xml::trimmed(info, "directory").unwrap_or_default();
                // Repository folders are absolute inside the repository.
                let folder = folder.trim_start_matches(['/', '\\']);
                let raw = if folder.is_empty() {
                    format!("{def_name}.{ext}")
                } else {
                    format!("{folder}/{def_name}.{ext}")
                };
                let inner = paths::safe(name, &raw)?;
                budget.take_file(name)?;
                let body = &text[def.range()];
                out.push(Source::new(format!("{dir}{inner}"), body.as_bytes()));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "upload_tests.rs"]
pub(crate) mod tests;
