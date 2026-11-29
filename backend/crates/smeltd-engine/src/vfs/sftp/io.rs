//! File side of the SFTP service: reading, writing, listing and removing
//! over the session [`super::Core`] keeps open.

use std::io::SeekFrom;
use std::sync::Arc;

use bytes::Bytes;
use opendal::raw::{OpDelete, RpRead, Timestamp, build_rooted_abs_path, new_std_io_error, oio};
use opendal::{Buffer, BytesRange, Error, ErrorKind, Metadata, MetadataBuilder};
use russh_sftp::client::SftpSession;
use russh_sftp::client::error::Error as SftpError;
use russh_sftp::client::fs::File;
use russh_sftp::protocol::{FileAttributes, OpenFlags, StatusCode};
use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _, AsyncWriteExt as _};
use tokio::sync::Mutex;

use super::Core;

/// Bytes asked for per read.
const CHUNK: u64 = 256 * 1024;

/// `e` as a storage error: missing files and refusals keep their kind,
/// lost connections and timeouts may be retried.
pub(crate) fn sftp_error(e: SftpError) -> Error {
    let (kind, temporary) = match &e {
        SftpError::Status(s) => match s.status_code {
            StatusCode::NoSuchFile => (ErrorKind::NotFound, false),
            StatusCode::PermissionDenied => (ErrorKind::PermissionDenied, false),
            StatusCode::NoConnection | StatusCode::ConnectionLost => (ErrorKind::Unexpected, true),
            _ => (ErrorKind::Unexpected, false),
        },
        SftpError::Timeout | SftpError::IO(_) => (ErrorKind::Unexpected, true),
        _ => (ErrorKind::Unexpected, false),
    };
    let err = Error::new(kind, "SFTP failed").set_source(e);
    if temporary { err.set_temporary() } else { err }
}

/// Whether `e` says the file isn't there.
fn missing(e: &SftpError) -> bool {
    matches!(e, SftpError::Status(s) if s.status_code == StatusCode::NoSuchFile)
}

/// Metadata of a file or folder from its SFTP attributes.
pub(crate) fn metadata(attrs: &FileAttributes) -> Metadata {
    let kind = attrs.file_type();
    let mut m = if kind.is_dir() {
        MetadataBuilder::dir()
    } else if kind.is_file() {
        MetadataBuilder::file(attrs.size.unwrap_or(0))
    } else {
        MetadataBuilder::unknown()
    };
    if let Some(t) = attrs
        .mtime
        .and_then(|s| Timestamp::from_second(i64::from(s)).ok())
    {
        m.last_modified(t);
    }
    m.build()
}

/// `path` under `root` as the server takes it: absolute, no trailing `/`.
pub(crate) fn absolute(root: &str, path: &str) -> String {
    let p = build_rooted_abs_path(root, path);
    match p.trim_end_matches('/') {
        "" => "/".to_owned(),
        t => t.to_owned(),
    }
}

/// The folder part of absolute `path` (`/` at the top).
fn parent(path: &str) -> &str {
    match path.rsplit_once('/') {
        Some(("", _)) | None => "/",
        Some((dir, _)) => dir,
    }
}

/// Creates folder `dir` and the ones above it that are missing.
///
/// # Errors
/// A file is in the way, or the server refuses.
pub(crate) async fn make_dirs(sftp: &SftpSession, dir: &str) -> opendal::Result<()> {
    let mut at = String::new();
    for part in dir.split('/').filter(|p| !p.is_empty()) {
        at.push('/');
        at.push_str(part);
        if is_dir(sftp, &at).await? {
            continue;
        }
        if let Err(e) = sftp.create_dir(at.as_str()).await {
            // Another writer may have made it meanwhile.
            if !is_dir(sftp, &at).await? {
                return Err(sftp_error(e));
            }
        }
    }
    Ok(())
}

/// Whether `path` is a folder; `false` when missing.
///
/// # Errors
/// A file is in the way, or the server fails.
async fn is_dir(sftp: &SftpSession, path: &str) -> opendal::Result<bool> {
    match sftp.metadata(path).await {
        Ok(m) if m.file_type().is_dir() => Ok(true),
        Ok(_) => Err(Error::new(
            ErrorKind::NotADirectory,
            format!("{path} is a file, not a folder"),
        )),
        Err(e) if missing(&e) => Ok(false),
        Err(e) => Err(sftp_error(e)),
    }
}

/// Moves `from` to `to`, replacing it: atomically where the server offers
/// it, else by removing `to` first.
///
/// # Errors
/// The server refuses.
pub(crate) async fn replace(sftp: &SftpSession, from: &str, to: &str) -> opendal::Result<()> {
    if sftp.posix_rename(from, to).await.map_err(sftp_error)? {
        return Ok(());
    }
    match sftp.remove_file(to).await {
        Err(e) if !missing(&e) => return Err(sftp_error(e)),
        _ => {}
    }
    sftp.rename(from, to).await.map_err(sftp_error)
}

/// Reader of one file; each range opens it anew.
pub(crate) struct SftpReader {
    /// The service.
    pub core: Arc<Core>,
    /// Absolute path of the file.
    pub path: String,
}

impl oio::StreamRead for SftpReader {
    /// Opens the file at the range's start.
    async fn open(
        &self,
        range: BytesRange,
    ) -> opendal::Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let sftp = self.core.sftp().await?;
        let mut file = sftp.open(self.path.as_str()).await.map_err(sftp_error)?;
        if range.offset() > 0 {
            file.seek(SeekFrom::Start(range.offset()))
                .await
                .map_err(new_std_io_error)?;
        }
        let stream = SftpStream {
            file: Mutex::new(file),
            left: range.size(),
        };
        Ok((RpRead::default(), Box::new(stream)))
    }
}

/// An open file read chunk by chunk.
struct SftpStream {
    /// The file (behind a lock: streams must be `Sync`).
    file: Mutex<File>,
    /// Bytes still wanted; `None` reads to the end.
    left: Option<u64>,
}

impl oio::ReadStream for SftpStream {
    /// The next chunk; empty at the end of the range or file.
    async fn read(&mut self) -> opendal::Result<Buffer> {
        let want = self.left.map_or(CHUNK, |l| l.min(CHUNK));
        if want == 0 {
            return Ok(Buffer::new());
        }
        let mut buf = vec![0; usize::try_from(want).unwrap_or(usize::MAX)];
        let got = self
            .file
            .get_mut()
            .read(&mut buf)
            .await
            .map_err(new_std_io_error)?;
        buf.truncate(got);
        if let Some(l) = &mut self.left {
            *l -= got as u64;
        }
        Ok(Buffer::from(Bytes::from(buf)))
    }
}

/// Writer of one file. A new file is written under a temporary name and
/// moved into place on close, so readers never see half of it; appends
/// go straight to the file.
pub(crate) struct SftpWriter {
    /// The service.
    pub core: Arc<Core>,
    /// Absolute path of the file.
    pub path: String,
    /// Temporary name of a new file; `None` when appending.
    pub temp: Option<String>,
    /// The open file, after the first write.
    pub file: Option<Mutex<File>>,
    /// Bytes written so far.
    pub written: u64,
}

impl SftpWriter {
    /// A writer of `path`; `append` adds to the file instead of replacing it.
    pub(crate) fn new(core: Arc<Core>, path: String, append: bool) -> Self {
        let temp = (!append).then(|| {
            let name = path.rsplit('/').next().unwrap_or_default();
            let dir = parent(&path).trim_end_matches('/');
            format!("{dir}/.{name}.{}.tmp", uuid::Uuid::now_v7().simple())
        });
        Self {
            core,
            path,
            temp,
            file: None,
            written: 0,
        }
    }

    /// The open file, opened (with its folders made) on first use.
    async fn file(&mut self) -> opendal::Result<&mut File> {
        if self.file.is_none() {
            let sftp = self.core.sftp().await?;
            make_dirs(&sftp, parent(&self.path)).await?;
            let (target, flags) = match &self.temp {
                Some(t) => (
                    t.as_str(),
                    OpenFlags::WRITE | OpenFlags::CREATE | OpenFlags::TRUNCATE,
                ),
                None => (
                    self.path.as_str(),
                    OpenFlags::WRITE | OpenFlags::CREATE | OpenFlags::APPEND,
                ),
            };
            let file = sftp
                .open_with_flags(target, flags)
                .await
                .map_err(sftp_error)?;
            self.file = Some(Mutex::new(file));
        }
        Ok(self.file.as_mut().expect("opened above").get_mut())
    }
}

impl oio::Write for SftpWriter {
    /// Sends `bs` to the file.
    async fn write(&mut self, bs: Buffer) -> opendal::Result<()> {
        let file = self.file().await?;
        let mut n = 0;
        for chunk in bs {
            file.write_all(&chunk).await.map_err(new_std_io_error)?;
            n += chunk.len() as u64;
        }
        self.written += n;
        Ok(())
    }

    /// Closes the file and moves a new one into place.
    async fn close(&mut self) -> opendal::Result<Metadata> {
        self.file()
            .await?
            .shutdown()
            .await
            .map_err(new_std_io_error)?;
        self.file = None;
        if let Some(t) = self.temp.take() {
            let sftp = self.core.sftp().await?;
            replace(&sftp, &t, &self.path).await?;
        }
        Ok(MetadataBuilder::file(self.written).build())
    }

    /// Drops the file and removes a temporary one.
    async fn abort(&mut self) -> opendal::Result<()> {
        self.file = None;
        if let Some(t) = self.temp.take() {
            let sftp = self.core.sftp().await?;
            match sftp.remove_file(t.as_str()).await {
                Err(e) if !missing(&e) => return Err(sftp_error(e)),
                _ => {}
            }
        }
        Ok(())
    }
}

/// Lister of one folder, read in full on the first call.
pub(crate) struct SftpLister {
    /// The service.
    pub core: Arc<Core>,
    /// Folder as opendal names it (`/` at the top, else `dir/`).
    pub path: String,
    /// Entries left, once read.
    pub entries: Option<std::vec::IntoIter<oio::Entry>>,
}

impl SftpLister {
    /// The folder's entries; a missing folder has none.
    async fn load(&self) -> opendal::Result<Vec<oio::Entry>> {
        let sftp = self.core.sftp().await?;
        let dir = absolute(&self.core.root, &self.path);
        let read = match sftp.read_dir(dir.as_str()).await {
            Ok(r) => r,
            Err(e) if missing(&e) => return Ok(Vec::new()),
            Err(e) => return Err(sftp_error(e)),
        };
        let prefix = if self.path == "/" {
            ""
        } else {
            self.path.as_str()
        };
        Ok(read
            .map(|d| {
                let meta = metadata(&d.metadata());
                let slash = if meta.is_dir() { "/" } else { "" };
                let path = format!("{prefix}{}{slash}", d.file_name());
                oio::Entry::new(&path, meta)
            })
            .collect())
    }
}

impl oio::List for SftpLister {
    /// The next entry; `None` once all were given.
    async fn next(&mut self) -> opendal::Result<Option<oio::Entry>> {
        if self.entries.is_none() {
            self.entries = Some(self.load().await?.into_iter());
        }
        Ok(self.entries.as_mut().and_then(Iterator::next))
    }
}

/// Remover of files and empty folders.
pub(crate) struct SftpDeleter {
    /// The service.
    pub core: Arc<Core>,
}

impl oio::OneShotDelete for SftpDeleter {
    /// Removes `path`; already gone counts as removed.
    async fn delete_once(&self, path: String, _: OpDelete) -> opendal::Result<()> {
        let sftp = self.core.sftp().await?;
        let abs = absolute(&self.core.root, &path);
        let done = if path.ends_with('/') {
            sftp.remove_dir(abs.as_str()).await
        } else {
            sftp.remove_file(abs.as_str()).await
        };
        match done {
            Err(e) if !missing(&e) => Err(sftp_error(e)),
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use russh_sftp::protocol::Status;

    use super::*;

    /// A status error with `code`.
    fn status(code: StatusCode) -> SftpError {
        SftpError::Status(Status {
            id: 1,
            status_code: code,
            error_message: "m".into(),
            language_tag: String::new(),
        })
    }

    /// Paths are absolute under the root, without trailing `/`.
    #[test]
    fn builds_paths() {
        assert_eq!(absolute("/", "/"), "/");
        assert_eq!(absolute("/", "a.csv"), "/a.csv");
        assert_eq!(absolute("/in/", "sub/"), "/in/sub");
        assert_eq!(absolute("/in/", "/"), "/in");
        assert_eq!(parent("/in/a.csv"), "/in");
        assert_eq!(parent("/a.csv"), "/");
        assert_eq!(parent("a"), "/");
    }

    /// Status codes keep their meaning; lost connections are retried.
    #[test]
    fn maps_errors() {
        assert_eq!(
            sftp_error(status(StatusCode::NoSuchFile)).kind(),
            ErrorKind::NotFound
        );
        assert!(missing(&status(StatusCode::NoSuchFile)));
        assert!(!missing(&SftpError::Timeout));
        assert_eq!(
            sftp_error(status(StatusCode::PermissionDenied)).kind(),
            ErrorKind::PermissionDenied
        );
        assert!(sftp_error(status(StatusCode::ConnectionLost)).is_temporary());
        assert!(!sftp_error(status(StatusCode::Failure)).is_temporary());
        assert!(sftp_error(SftpError::Timeout).is_temporary());
        assert!(sftp_error(SftpError::IO("x".into())).is_temporary());
        assert!(!sftp_error(SftpError::UnexpectedPacket).is_temporary());
    }

    /// Attributes become file, folder or unknown metadata with the time.
    #[test]
    fn reads_attributes() {
        let mut a = FileAttributes::empty();
        a.set_regular(true);
        a.size = Some(7);
        a.mtime = Some(1_700_000_000);
        let m = metadata(&a);
        assert!(m.is_file());
        assert_eq!(m.content_length(), 7);
        assert!(m.last_modified().is_some());
        let mut d = FileAttributes::empty();
        d.set_dir(true);
        assert!(metadata(&d).is_dir());
        let m = metadata(&FileAttributes::empty());
        assert!(!m.is_dir() && !m.is_file());
    }

    /// New files get a hidden temporary name beside them; appends none.
    #[test]
    fn names_temporaries() {
        let core = Arc::new(Core::for_tests());
        let w = SftpWriter::new(core.clone(), "/in/a.csv".into(), false);
        let t = w.temp.expect("temp");
        assert!(t.starts_with("/in/.a.csv.") && t.ends_with(".tmp"), "{t}");
        let w = SftpWriter::new(core.clone(), "/a.csv".into(), false);
        assert!(w.temp.expect("temp").starts_with("/.a.csv."));
        assert!(SftpWriter::new(core, "/a.csv".into(), true).temp.is_none());
    }
}
