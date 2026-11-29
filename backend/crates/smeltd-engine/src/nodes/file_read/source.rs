//! Finding and opening files, and reading them chunk by chunk.

use std::io;
use std::path::Path;

use async_compression::futures::bufread::GzipDecoder;
use futures_util::io::{AsyncRead, AsyncReadExt, BufReader};
use globset::{GlobBuilder, GlobMatcher};
use opendal::{Buffer, ErrorKind, Operator, Reader, services};
use smeltd_core::Diagnostic;

use super::archive;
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

/// Compiles the file name pattern `name`; `/` is never matched by `*`.
///
/// # Errors
/// A pattern that doesn't compile.
fn matcher(name: &str) -> Result<GlobMatcher, Diagnostic> {
    Ok(GlobBuilder::new(name)
        .literal_separator(true)
        .build()
        .map_err(|e| Diagnostic::error("Bad file name pattern.").with_detail(e.to_string()))?
        .compile_matcher())
}

/// The files `place` names: itself, or when its file name is a pattern,
/// every matching file in its folder (or archive), sorted by name. `file`
/// is the name as written, for messages.
///
/// # Errors
/// A missing folder or archive, an invalid pattern, or a pattern matching
/// nothing.
pub(crate) async fn find(file: &str, place: &Place) -> Result<Vec<Place>, Diagnostic> {
    let pattern = place.name().unwrap_or_default();
    if !pattern.contains(PATTERN_CHARS) {
        return Ok(vec![place.clone()]);
    }
    check_pattern(file)?;
    let mut names: Vec<String> = match place {
        Place::Entry { archive, entry } => {
            let m = matcher(entry)?;
            archive::entries(file, archive)
                .await?
                .into_iter()
                .filter(|n| m.is_match(n))
                .collect()
        }
        _ => {
            let (op, name) = root_at(file, place)?;
            let m = matcher(&name)?;
            op.list("")
                .await
                .map_err(|e| io_problem(file, &e))?
                .into_iter()
                .filter(|e| e.metadata().is_file() && m.is_match(e.name()))
                .map(|e| e.name().to_owned())
                .collect()
        }
    };
    if names.is_empty() {
        return Err(
            Diagnostic::error(format!("No file matches \"{file}\".")).with_detail(place.shown())
        );
    }
    names.sort();
    Ok(names
        .iter()
        .map(|n| match place {
            // Entry names carry their folder inside the archive already.
            Place::Entry { archive, .. } => Place::Entry {
                archive: archive.clone(),
                entry: n.clone(),
            },
            _ => place.with_name(n),
        })
        .collect())
}

/// Whether `place` is a zip archive, by its name.
fn is_zip(place: &Place) -> bool {
    !matches!(place, Place::Entry { .. }) && has_suffix(place, ".zip")
}

/// Whether `place` is gzip-compressed, by its name (`.gz`). Such files are
/// decompressed as they are read.
pub(crate) fn is_gzip(place: &Place) -> bool {
    has_suffix(place, ".gz")
}

/// Whether the file name of `place` ends in `suffix`, whatever the case.
fn has_suffix(place: &Place, suffix: &str) -> bool {
    place.name().is_some_and(|n| {
        n.len() > suffix.len()
            && n.is_char_boundary(n.len() - suffix.len())
            && n[n.len() - suffix.len()..].eq_ignore_ascii_case(suffix)
    })
}

/// The files to read for `place`: [`find`], with each zip archive standing
/// for the files in it (in archive order). An empty archive gives none.
///
/// # Errors
/// As [`find`], or an archive that can't be read.
pub(crate) async fn find_files(file: &str, place: &Place) -> Result<Vec<Place>, Diagnostic> {
    let mut files = Vec::new();
    for p in find(file, place).await? {
        if is_zip(&p) {
            let shown = p.shown();
            for entry in archive::entries(&shown, &p).await? {
                files.push(Place::Entry {
                    archive: Box::new(p.clone()),
                    entry,
                });
            }
        } else {
            files.push(p);
        }
    }
    Ok(files)
}

/// A decompressing stream of a file's bytes.
type Stream = Box<dyn AsyncRead + Send + Unpin>;

/// Where an open file's bytes come from.
enum Body {
    /// Plain bytes read by range, `chunk` at a time.
    Ranges {
        /// Open reader.
        reader: Reader,
        /// File size in bytes.
        len: u64,
        /// Next byte to read.
        offset: u64,
    },
    /// Bytes coming out of a decompressor.
    Stream {
        /// The decompressing reader.
        stream: Stream,
        /// What the bytes should be, for messages: `"valid gzip data"`
        /// or `"a readable zip archive"`.
        kind: &'static str,
    },
}

/// An open file, read `chunk` bytes at a time.
pub(crate) struct FileChunks {
    /// The file as written in the config, for messages.
    file: String,
    /// Where the bytes come from.
    body: Body,
    /// Bytes per read.
    chunk: usize,
}

impl FileChunks {
    /// The next chunk, or `None` at the end of the file.
    ///
    /// # Errors
    /// The storage failing mid-read, or compressed data that is broken.
    pub(crate) async fn next(&mut self) -> Result<Option<Buffer>, Diagnostic> {
        match &mut self.body {
            Body::Ranges {
                reader,
                len,
                offset,
            } => {
                if *offset >= *len {
                    return Ok(None);
                }
                let end = (*len).min(*offset + self.chunk as u64);
                let bytes = reader
                    .read(*offset..end)
                    .await
                    .map_err(|e| io_problem(&self.file, &e))?;
                *offset = end;
                Ok(Some(bytes))
            }
            Body::Stream { stream, kind } => {
                let mut buf = vec![0; self.chunk];
                let n = stream
                    .read(&mut buf)
                    .await
                    .map_err(|e| unpack_problem(&self.file, kind, &e))?;
                if n == 0 {
                    return Ok(None);
                }
                buf.truncate(n);
                Ok(Some(Buffer::from(buf)))
            }
        }
    }
}

/// Opens the file at `place` (`file` is the name as written) for reading
/// `chunk` bytes at a time. A `.gz` file comes out decompressed, and a
/// file inside a zip archive is unpacked from it.
///
/// # Errors
/// A missing file or folder, a folder where a file was expected, or the
/// file not being readable.
pub(crate) async fn open(
    file: &str,
    place: &Place,
    chunk: usize,
) -> Result<FileChunks, Diagnostic> {
    open_with(file, place, chunk, is_gzip(place)).await
}

/// [`open`], but `.gz` files come as they are stored (files inside zip
/// archives are still unpacked). For files passed on whole, such as mail
/// attachments.
///
/// # Errors
/// As [`open`].
pub(crate) async fn open_raw(
    file: &str,
    place: &Place,
    chunk: usize,
) -> Result<FileChunks, Diagnostic> {
    open_with(file, place, chunk, false).await
}

/// [`open`], decompressing gzip when `gunzip`.
///
/// # Errors
/// As [`open`].
async fn open_with(
    file: &str,
    place: &Place,
    chunk: usize,
    gunzip: bool,
) -> Result<FileChunks, Diagnostic> {
    let chunk = chunk.max(1);
    let body = match place {
        Place::Entry { archive, entry } => {
            let raw = archive::open_entry(file, archive, entry).await?;
            if gunzip {
                gz_body(BufReader::new(raw))
            } else {
                Body::Stream {
                    stream: Box::new(raw),
                    kind: "a readable zip archive",
                }
            }
        }
        _ => {
            let (op, name, meta) = stat_file(file, place).await?;
            let reader = op.reader(&name).await.map_err(|e| io_problem(file, &e))?;
            let len = meta.content_length();
            if gunzip {
                let raw = reader
                    .into_futures_async_read(0..len)
                    .await
                    .map_err(|e| io_problem(file, &e))?;
                gz_body(raw)
            } else {
                Body::Ranges {
                    reader,
                    len,
                    offset: 0,
                }
            }
        }
    };
    Ok(FileChunks {
        file: file.to_owned(),
        body,
        chunk,
    })
}

/// A body decompressing the gzip bytes of `raw` (all members, as `cat
/// a.gz b.gz` produces).
fn gz_body(raw: impl futures_util::io::AsyncBufRead + Send + Unpin + 'static) -> Body {
    let mut gz = GzipDecoder::new(raw);
    gz.multiple_members(true);
    Body::Stream {
        stream: Box::new(gz),
        kind: "valid gzip data",
    }
}

/// User-facing form of an error while decompressing `file`, which should
/// be `kind`.
fn unpack_problem(file: &str, kind: &str, e: &io::Error) -> Diagnostic {
    let summary = match e.kind() {
        io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof => {
            format!("\"{file}\" isn't {kind}.")
        }
        _ => format!("Can't read \"{file}\"."),
    };
    Diagnostic::error(summary).with_detail(e.to_string())
}

/// Checks that `place` (`file` as written) is a file: not missing, not a
/// folder. Workflow tasks use it to check files exist.
///
/// # Errors
/// As [`open`].
pub(crate) async fn check_is_file(file: &str, place: &Place) -> Result<(), Diagnostic> {
    match place {
        Place::Entry { archive, entry } => archive::check(file, archive, entry).await,
        _ => stat_file(file, place).await.map(|_| ()),
    }
}

/// Whether `place` (`file` as written) is an existing file; a missing file
/// or folder is `false`.
///
/// # Errors
/// A folder where the file should be, an archive that can't be read, or
/// the storage failing.
pub(crate) async fn exists(file: &str, place: &Place) -> Result<bool, Diagnostic> {
    if let Place::Entry { archive, entry } = place {
        if !Box::pin(exists(file, archive)).await? {
            return Ok(false);
        }
        return Ok(archive::entries(file, archive).await?.contains(entry));
    }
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
pub(super) async fn stat_file(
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
/// As [`local_root`], remote storage settings that don't fit, or a file
/// inside an archive (which has no folder of its own).
pub(super) fn root_at(file: &str, place: &Place) -> Result<(Operator, String), Diagnostic> {
    match place {
        Place::Local(path) => local_root(file, path),
        Place::Remote { url, storage } => {
            crate::vfs::operator(file, url, storage.as_deref()).map(|op| (op, url.name.clone()))
        }
        Place::Entry { .. } => Err(Diagnostic::error(format!(
            "Can't use \"{file}\" here: files inside a zip archive can only be read."
        ))
        .with_detail(place.shown())),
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
