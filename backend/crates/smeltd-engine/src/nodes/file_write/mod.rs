//! Machinery shared by the nodes that write records to files: where the
//! bytes go, their character set and compression.
//!
//! A new local file is written under a hidden temporary name next to the
//! target and moved into place only when the node finishes, so a failed or
//! cancelled run never leaves half a file behind (an existing file stays as
//! it was). Remote stores commit a file only when it is closed, so remote
//! files are written under their own name. Appending writes in place.

mod fields;
#[cfg(test)]
mod tests;

use std::io::Write;
use std::path::PathBuf;

use encoding_rs::{EncoderResult, Encoding, UTF_8, UTF_16BE, UTF_16LE};
use flate2::Compression;
use flate2::write::GzEncoder;
use opendal::{ErrorKind, Operator, Writer, services};
use smeltd_core::{Diagnostic, KeyPath};

use crate::vfs::Place;

pub(crate) use fields::{Pick, Plan, check as check_fields};

/// Character set bytes are written in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Charset {
    /// UTF-8: text goes out as is.
    Utf8,
    /// UTF-16 without a byte order mark.
    Utf16 {
        /// Little endian when `true`.
        little: bool,
    },
    /// Any other set encoding_rs can write.
    Other(&'static Encoding),
}

impl Charset {
    /// The set named `label` (`UTF-8`, `windows-1252`, `UTF-16LE`, ...).
    ///
    /// # Errors
    /// An unknown name, pointed at `encoding`.
    pub(crate) fn parse(label: &str) -> Result<Self, Diagnostic> {
        let encoding =
            Encoding::for_label_no_replacement(label.trim().as_bytes()).ok_or_else(|| {
                Diagnostic::error(format!(
                    "\"{label}\" isn't a known character set. Try UTF-8, ISO-8859-1, windows-1252 or UTF-16LE."
                ))
                .at_path(KeyPath::root().key("encoding"))
            })?;
        // encoding_rs only encodes UTF-16 by mapping it to UTF-8, so it is
        // written by hand.
        Ok(if encoding == UTF_8 {
            Self::Utf8
        } else if encoding == UTF_16LE || encoding == UTF_16BE {
            Self::Utf16 {
                little: encoding == UTF_16LE,
            }
        } else {
            Self::Other(encoding)
        })
    }
}

/// How a file node writes its bytes.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WriteOptions {
    /// Character set.
    pub charset: Charset,
    /// Gzip-compress the bytes.
    pub gzip: bool,
    /// Add to the end of an existing file instead of replacing it.
    pub append: bool,
}

/// An open file being written. Dropping it unfinished removes the
/// temporary file, so nothing half-written is left.
pub(crate) struct Sink {
    /// File as named in the config, for messages.
    file: String,
    /// Storage rooted at the file's folder.
    op: Operator,
    /// File name inside the folder.
    name: String,
    /// Storage writer; `None` once closed.
    writer: Option<Writer>,
    /// Temporary name inside the folder and its full path, while the file
    /// is new and not moved into place yet.
    temp: Option<(String, PathBuf)>,
    /// Encoder for [`Charset::Other`].
    encoder: Option<encoding_rs::Encoder>,
    /// Character set.
    charset: Charset,
    /// Gzip stream writing into a buffer, when compressing.
    gzip: Option<GzEncoder<Vec<u8>>>,
}

/// Opens `place` (`file` is the name as written) for writing. Missing
/// local folders are created. Returns the sink and whether the file starts
/// empty, so a header is due.
///
/// # Errors
/// A folder in the way, a store that can't append when asked to, or the
/// file can't be created.
pub(crate) async fn create(
    file: &str,
    place: &Place,
    options: WriteOptions,
) -> Result<(Sink, bool), Diagnostic> {
    let (op, name, temp) = match place {
        Place::Local(path) => local(file, path, options.append)?,
        Place::Remote { url, storage } => {
            let op = crate::vfs::operator(file, url, storage.as_deref())?;
            if !op.info().capability().write {
                return Err(Diagnostic::error(format!(
                    "Can't write \"{file}\": {}:// files can't be written.",
                    url.scheme.prefix()
                ))
                .with_detail("storage doesn't support it"));
            }
            (op, url.name.clone(), None)
        }
        Place::Entry { .. } => {
            return Err(Diagnostic::error(format!(
                "Can't write \"{file}\": files inside a zip archive can only be read."
            ))
            .with_detail(place.shown()));
        }
    };
    let fresh = !options.append
        || match op.stat(&name).await {
            Ok(meta) => meta.content_length() == 0,
            Err(e) if e.kind() == ErrorKind::NotFound => true,
            Err(e) => return Err(write_problem(file, &e)),
        };
    let target = temp.as_ref().map_or(name.as_str(), |(t, _)| t.as_str());
    // Object stores can't add to an object (S3's append only works on
    // one bucket class), so their "append" uploads the old content first;
    // the object only changes when the upload is committed.
    let native = matches!(op.info().scheme(), "fs" | "ftp" | "sftp");
    let mut writer = op
        .writer_with(target)
        .append(options.append && native)
        .await
        .map_err(|e| write_problem(file, &e))?;
    if options.append && !native && !fresh {
        copy_into(&op, &name, &mut writer)
            .await
            .map_err(|e| write_problem(file, &e))?;
    }
    let sink = Sink {
        file: file.to_owned(),
        op,
        name,
        writer: Some(writer),
        temp,
        encoder: match options.charset {
            Charset::Other(e) => Some(e.new_encoder()),
            _ => None,
        },
        charset: options.charset,
        gzip: options
            .gzip
            .then(|| GzEncoder::new(Vec::new(), Compression::default())),
    };
    Ok((sink, fresh))
}

/// Streams the current content of `name` into `writer`, chunk by chunk so
/// memory stays flat whatever the object's size.
///
/// # Errors
/// The object can't be read, or the upload fails.
async fn copy_into(op: &Operator, name: &str, writer: &mut Writer) -> opendal::Result<()> {
    use futures_util::TryStreamExt as _;
    let mut chunks = op
        .reader_with(name)
        .chunk(crate::nodes::file_read::CHUNK_BYTES)
        .await?
        .into_stream(..)
        .await?;
    while let Some(b) = chunks.try_next().await? {
        writer.write(b).await?;
    }
    Ok(())
}

/// A file-system operator rooted at the folder of `path` (created when
/// missing), the file's name, and the temporary name a new file is
/// written under with its full path.
///
/// # Errors
/// A path without a file name, or a folder in the way.
fn local(file: &str, path: &std::path::Path, append: bool) -> Result<Rooted, Diagnostic> {
    let bad_name = || {
        Diagnostic::error(format!(
            "Can't write to \"{file}\": it doesn't name a file."
        ))
        .with_detail(path.display().to_string())
    };
    let (Some(dir), Some(name)) = (path.parent(), path.file_name().and_then(|n| n.to_str())) else {
        return Err(bad_name());
    };
    if path.is_dir() {
        return Err(
            Diagnostic::error(format!("\"{file}\" is a folder, not a file."))
                .with_detail(path.display().to_string()),
        );
    }
    let root = dir.to_str().ok_or_else(bad_name)?;
    // Building the operator creates a missing folder.
    let op =
        Operator::new(services::Fs::default().root(root)).map_err(|e| write_problem(file, &e))?;
    let temp = (!append).then(|| {
        let t = format!(".{name}.{}.tmp", uuid::Uuid::now_v7().simple());
        let full = dir.join(&t);
        (t, full)
    });
    Ok((op, name.to_owned(), temp))
}

/// An operator, a file name in it, and maybe a temporary name with its
/// full local path.
type Rooted = (Operator, String, Option<(String, PathBuf)>);

impl Sink {
    /// Writes `text` in the file's character set (and gzip).
    ///
    /// # Errors
    /// A character the set can't hold, or the storage failing.
    pub(crate) async fn write(&mut self, text: &str) -> Result<(), Diagnostic> {
        if text.is_empty() {
            return Ok(());
        }
        let bytes = self.encode(text)?;
        self.write_bytes(bytes).await
    }

    /// Writes `bytes` as they are, for binary formats: no character set,
    /// but still gzip when the sink compresses.
    ///
    /// # Errors
    /// The storage failing.
    pub(crate) async fn write_bytes(&mut self, bytes: Vec<u8>) -> Result<(), Diagnostic> {
        let bytes = match &mut self.gzip {
            None => bytes,
            Some(gz) => {
                gz.write_all(&bytes)
                    .map_err(|e| gzip_failed(&self.file, &e))?;
                std::mem::take(gz.get_mut())
            }
        };
        self.put(bytes).await
    }

    /// Ends the file and moves it into place.
    ///
    /// # Errors
    /// The storage failing; a new file is then not created.
    pub(crate) async fn finish(mut self) -> Result<(), Diagnostic> {
        if let Some(mut gz) = self.gzip.take() {
            gz.try_finish().map_err(|e| gzip_failed(&self.file, &e))?;
            let rest = std::mem::take(gz.get_mut());
            self.put(rest).await?;
        }
        if let Some(mut w) = self.writer.take() {
            w.close().await.map_err(|e| write_problem(&self.file, &e))?;
        }
        if let Some((t, _)) = &self.temp {
            self.op
                .rename(t, &self.name)
                .await
                .map_err(|e| write_problem(&self.file, &e))?;
            self.temp = None;
        }
        Ok(())
    }

    /// `text` in the file's character set.
    fn encode(&mut self, text: &str) -> Result<Vec<u8>, Diagnostic> {
        match (self.charset, &mut self.encoder) {
            (Charset::Utf16 { little }, _) => {
                let mut out = Vec::with_capacity(text.len() * 2);
                for unit in text.encode_utf16() {
                    out.extend_from_slice(&if little {
                        unit.to_le_bytes()
                    } else {
                        unit.to_be_bytes()
                    });
                }
                Ok(out)
            }
            (Charset::Other(set), Some(encoder)) => encode(encoder, text, &self.file, set),
            _ => Ok(text.as_bytes().to_vec()),
        }
    }

    /// Hands `bytes` to the storage.
    async fn put(&mut self, bytes: Vec<u8>) -> Result<(), Diagnostic> {
        let Some(w) = self.writer.as_mut() else {
            return Err(Diagnostic::error(format!(
                "\"{}\" was already closed.",
                self.file
            )));
        };
        if bytes.is_empty() {
            return Ok(());
        }
        w.write(bytes)
            .await
            .map_err(|e| write_problem(&self.file, &e))
    }
}

impl Drop for Sink {
    /// Removes the temporary file of a sink that never finished (a failure,
    /// or a cancelled run dropping the node). Sync on purpose: drop can't
    /// wait, and one unlink is quick. A remote upload is aborted in the
    /// background.
    fn drop(&mut self) {
        if let Some((_, full)) = self.temp.take() {
            drop(self.writer.take());
            let _ = std::fs::remove_file(full);
        } else if self.op.info().scheme() != "fs"
            && let Some(mut w) = self.writer.take()
            && let Ok(rt) = tokio::runtime::Handle::try_current()
        {
            // A remote file isn't committed until closed; aborting also
            // frees what the store kept of an unfinished upload.
            rt.spawn(async move {
                let _ = w.abort().await;
            });
        }
    }
}

/// `text` encoded with `encoder` (character set `set`).
///
/// # Errors
/// A character the set can't hold.
fn encode(
    encoder: &mut encoding_rs::Encoder,
    mut text: &str,
    file: &str,
    set: &'static Encoding,
) -> Result<Vec<u8>, Diagnostic> {
    let room = encoder
        .max_buffer_length_from_utf8_without_replacement(text.len())
        .unwrap_or(text.len());
    let mut out = Vec::with_capacity(room);
    loop {
        let (result, read) =
            encoder.encode_from_utf8_to_vec_without_replacement(text, &mut out, false);
        text = &text[read..];
        match result {
            EncoderResult::InputEmpty => return Ok(out),
            EncoderResult::OutputFull => out.reserve(text.len().max(16)),
            EncoderResult::Unmappable(c) => {
                return Err(Diagnostic::error(format!(
                    "\"{file}\" is written in {}, which has no \"{c}\" character.",
                    set.name()
                ))
                .with_detail("pick a character set that holds it, such as UTF-8 (`encoding`)"));
            }
        }
    }
}

/// Failure of the in-memory gzip stream (not expected to happen).
fn gzip_failed(file: &str, e: &std::io::Error) -> Diagnostic {
    Diagnostic::error(format!("Can't compress \"{file}\".")).with_detail(e.to_string())
}

/// User-facing form of a storage error while writing `file`.
pub(crate) fn write_problem(file: &str, e: &opendal::Error) -> Diagnostic {
    let summary = match e.kind() {
        ErrorKind::PermissionDenied => format!("Not allowed to write \"{file}\"."),
        ErrorKind::IsADirectory => format!("\"{file}\" is a folder, not a file."),
        _ => format!("Can't write \"{file}\"."),
    };
    Diagnostic::error(summary).with_detail(e.to_string())
}
