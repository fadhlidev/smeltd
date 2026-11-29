//! Reading files inside zip archives: listing them, checking one is there,
//! and opening one as a stream. Archives are read by seeking (central
//! directory first), so only the parts asked for are fetched, also from
//! remote storages.

use std::borrow::Cow;

use async_zip::base::read1::seek::ZipArchiveReader;
use async_zip::base::read1::{ZipFileReader, ZipOptions};
use async_zip::error::ZipError;
use async_zip::spec::constructs::CDR;
use opendal::FuturesAsyncReader;
use smeltd_core::Diagnostic;

use super::source::{io_problem, stat_file};
use crate::vfs::Place;

/// An open archive.
type Archive = ZipArchiveReader<FuturesAsyncReader>;

/// An open file inside an archive.
pub(super) type EntryReader = ZipFileReader<FuturesAsyncReader>;

/// Reader settings: every check of the untrusted preset, and its limits
/// on the central directory (which is held in memory). Entry sizes are
/// not capped: entries are streamed, so a huge one costs time, not memory.
fn options() -> ZipOptions {
    ZipOptions {
        max_uncompressed_size_per_file: u64::MAX,
        max_compressed_size_per_file: u64::MAX,
        ..ZipOptions::untrusted()
    }
}

/// Opens `archive` (`file` as written) and reads its file list.
///
/// # Errors
/// The archive is missing, unreadable, or not a zip archive.
async fn open_archive(file: &str, archive: &Place) -> Result<Archive, Diagnostic> {
    let (op, name, meta) = stat_file(file, archive).await?;
    let raw = op
        .reader(&name)
        .await
        .map_err(|e| io_problem(file, &e))?
        .into_futures_async_read(0..meta.content_length())
        .await
        .map_err(|e| io_problem(file, &e))?;
    ZipArchiveReader::open_with_options(raw, options())
        .await
        .map_err(|e| bad_zip(file, &e))
}

/// The name of the file `cdr` describes; names that aren't UTF-8 are
/// shown with replacement characters.
fn entry_name(cdr: &CDR) -> Cow<'_, str> {
    String::from_utf8_lossy(cdr.insecure_file_name.as_bytes())
}

/// Position of `entry` in the archive's file list.
fn index(zip: &Archive, entry: &str) -> Option<usize> {
    zip.cdrs().iter().position(|c| entry_name(c) == entry)
}

/// Names of the files in `archive` (folders left out), in archive order.
///
/// # Errors
/// As [`open_archive`].
pub(super) async fn entries(file: &str, archive: &Place) -> Result<Vec<String>, Diagnostic> {
    let zip = open_archive(file, archive).await?;
    Ok(zip
        .cdrs()
        .iter()
        .map(entry_name)
        .filter(|n| !n.ends_with('/'))
        .map(Cow::into_owned)
        .collect())
}

/// Checks that `entry` is a file in `archive`.
///
/// # Errors
/// As [`open_archive`], or no such file in it.
pub(super) async fn check(file: &str, archive: &Place, entry: &str) -> Result<(), Diagnostic> {
    let zip = open_archive(file, archive).await?;
    index(&zip, entry)
        .map(drop)
        .ok_or_else(|| missing(file, entry))
}

/// Opens `entry` in `archive` for reading; the bytes come out
/// decompressed, and their checksum is verified at the end.
///
/// # Errors
/// As [`open_archive`], no such file in it, or a method that can't be
/// read.
pub(super) async fn open_entry(
    file: &str,
    archive: &Place,
    entry: &str,
) -> Result<EntryReader, Diagnostic> {
    let zip = open_archive(file, archive).await?;
    let Some(i) = index(&zip, entry) else {
        return Err(missing(file, entry));
    };
    zip.file_oneshot(i).await.map_err(|e| bad_zip(file, &e))
}

/// `entry` isn't in the archive of `file`.
fn missing(file: &str, entry: &str) -> Diagnostic {
    Diagnostic::error(format!("Can't find the file \"{file}\"."))
        .with_detail(format!("the archive has no file \"{entry}\""))
}

/// User-facing form of an archive error on `file`.
fn bad_zip(file: &str, e: &ZipError) -> Diagnostic {
    Diagnostic::error(format!("\"{file}\" isn't a readable zip archive."))
        .with_detail(e.to_string())
}
