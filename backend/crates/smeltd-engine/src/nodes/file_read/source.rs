//! Finding and opening files, and reading them chunk by chunk.

use std::path::Path;

use globset::GlobBuilder;
use opendal::{Buffer, ErrorKind, Operator, Reader, services};
use smeltd_core::Diagnostic;

use crate::vfs::Place;

/// Characters that make a file name a pattern.
const PATTERN_CHARS: [char; 4] = ['*', '?', '[', '{'];

/// Whether the file name part of `path` is a pattern such as `*.txt`.
pub(crate) fn is_pattern(path: &Path) -> bool {
    path.file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n.contains(PATTERN_CHARS))
}

/// Checks the file name pattern of `file` (folders are taken literally).
///
/// # Errors
/// A pattern that can't be compiled, e.g. an unclosed `[`.
pub(crate) fn check_pattern(file: &str) -> Result<(), Diagnostic> {
    let path = Path::new(file);
    if !is_pattern(path) {
        return Ok(());
    }
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default();
    GlobBuilder::new(name)
        .literal_separator(true)
        .build()
        .map(|_| ())
        .map_err(|e| {
            Diagnostic::error(format!("\"{file}\" isn't a valid file name pattern."))
                .with_detail(e.to_string())
        })
}

/// The files `place` names: itself, or when its file name is a pattern,
/// every matching file in its folder, sorted by name. `file` is the name
/// as written, for messages.
///
/// # Errors
/// A missing folder, an invalid pattern, or a pattern matching nothing.
pub(crate) async fn find(file: &str, place: &Place) -> Result<Vec<Place>, Diagnostic> {
    let pattern = place.name().unwrap_or_default();
    if !pattern.contains(PATTERN_CHARS) {
        return Ok(vec![place.clone()]);
    }
    check_pattern(file)?;
    let (op, name) = root_at(file, place)?;
    let matcher = GlobBuilder::new(&name)
        .literal_separator(true)
        .build()
        .map_err(|e| Diagnostic::error("Bad file name pattern.").with_detail(e.to_string()))?
        .compile_matcher();
    let mut names: Vec<String> = op
        .list("")
        .await
        .map_err(|e| io_problem(file, &e))?
        .into_iter()
        .filter(|e| e.metadata().is_file() && matcher.is_match(e.name()))
        .map(|e| e.name().to_owned())
        .collect();
    if names.is_empty() {
        return Err(
            Diagnostic::error(format!("No file matches \"{file}\".")).with_detail(place.shown())
        );
    }
    names.sort();
    Ok(names.iter().map(|n| place.with_name(n)).collect())
}

/// An open file, read `chunk` bytes at a time.
pub(crate) struct FileChunks {
    /// The file as written in the config, for messages.
    file: String,
    /// Open reader.
    reader: Reader,
    /// File size in bytes.
    len: u64,
    /// Next byte to read.
    offset: u64,
    /// Bytes per read.
    chunk: u64,
}

impl FileChunks {
    /// The next chunk, or `None` at the end of the file.
    ///
    /// # Errors
    /// The storage failing mid-read.
    pub(crate) async fn next(&mut self) -> Result<Option<Buffer>, Diagnostic> {
        if self.offset >= self.len {
            return Ok(None);
        }
        let end = self.len.min(self.offset + self.chunk);
        let bytes = self
            .reader
            .read(self.offset..end)
            .await
            .map_err(|e| io_problem(&self.file, &e))?;
        self.offset = end;
        Ok(Some(bytes))
    }
}

/// Opens the file at `place` (`file` is the name as written) for reading
/// `chunk` bytes at a time.
///
/// # Errors
/// A missing file or folder, a folder where a file was expected, or the
/// file not being readable.
pub(crate) async fn open(
    file: &str,
    place: &Place,
    chunk: usize,
) -> Result<FileChunks, Diagnostic> {
    let (op, name, meta) = stat_file(file, place).await?;
    let reader = op.reader(&name).await.map_err(|e| io_problem(file, &e))?;
    Ok(FileChunks {
        file: file.to_owned(),
        reader,
        len: meta.content_length(),
        offset: 0,
        chunk: chunk.max(1) as u64,
    })
}

/// Checks that `place` (`file` as written) is a file: not missing, not a
/// folder. Workflow tasks use it to check files exist.
///
/// # Errors
/// As [`open`].
pub(crate) async fn check_is_file(file: &str, place: &Place) -> Result<(), Diagnostic> {
    stat_file(file, place).await.map(|_| ())
}

/// Whether `place` (`file` as written) is an existing file; a missing file
/// or folder is `false`.
///
/// # Errors
/// A folder where the file should be, or the storage failing.
pub(crate) async fn exists(file: &str, place: &Place) -> Result<bool, Diagnostic> {
    if let Place::Local(path) = place {
        // A missing local folder isn't an error here, and root_at refuses it.
        if !path.parent().is_some_and(Path::is_dir) {
            return Ok(false);
        }
    }
    let (op, name) = root_at(file, place)?;
    match op.stat(&name).await {
        Ok(meta) if meta.is_dir() => Err(Diagnostic::error(format!(
            "\"{file}\" is a folder, not a file."
        ))
        .with_detail(place.shown())),
        Ok(_) => Ok(true),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(io_problem(file, &e)),
    }
}

/// The operator rooted at the file's folder, the file's name in it, and its
/// metadata.
///
/// # Errors
/// A missing file or folder, or a folder where a file was expected.
async fn stat_file(
    file: &str,
    place: &Place,
) -> Result<(Operator, String, opendal::Metadata), Diagnostic> {
    let (op, name) = root_at(file, place)?;
    let meta = op.stat(&name).await.map_err(|e| io_problem(file, &e))?;
    if meta.is_dir() {
        return Err(
            Diagnostic::error(format!("\"{file}\" is a folder, not a file."))
                .with_detail(place.shown()),
        );
    }
    Ok((op, name, meta))
}

/// An operator rooted at the folder of `place`, and the file's name inside
/// it.
///
/// # Errors
/// As [`local_root`], or remote storage settings that don't fit.
fn root_at(file: &str, place: &Place) -> Result<(Operator, String), Diagnostic> {
    match place {
        Place::Local(path) => local_root(file, path),
        Place::Remote { url, storage } => {
            crate::vfs::operator(file, url, storage.as_deref()).map(|op| (op, url.name.clone()))
        }
    }
}

/// A file-system operator rooted at the folder of `path`, and the file's
/// name inside it. Rooting at the folder keeps `..` in the name working.
///
/// # Errors
/// A path without a file name, or a folder that doesn't exist (checked
/// here because the file-system backend would create a missing root).
fn local_root(file: &str, path: &Path) -> Result<(Operator, String), Diagnostic> {
    let not_found = || {
        Diagnostic::error(format!("Can't find the file \"{file}\"."))
            .with_detail(path.display().to_string())
    };
    let (Some(dir), Some(name)) = (path.parent(), path.file_name().and_then(|n| n.to_str())) else {
        return Err(not_found());
    };
    if !dir.is_dir() {
        return Err(not_found());
    }
    let root = dir.to_str().ok_or_else(not_found)?;
    let op = Operator::new(services::Fs::default().root(root)).map_err(|e| io_problem(file, &e))?;
    Ok((op, name.to_owned()))
}

/// User-facing form of a storage error on `file`.
pub(crate) fn io_problem(file: &str, e: &opendal::Error) -> Diagnostic {
    let summary = match e.kind() {
        ErrorKind::NotFound => format!("Can't find the file \"{file}\"."),
        ErrorKind::PermissionDenied => format!("Not allowed to read \"{file}\"."),
        ErrorKind::IsADirectory => format!("\"{file}\" is a folder, not a file."),
        _ => format!("Can't read \"{file}\"."),
    };
    Diagnostic::error(summary).with_detail(e.to_string())
}
