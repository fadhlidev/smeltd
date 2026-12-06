//! Remote file transfer workflow tasks (`get_a_file_with_ftp`,
//! `get_a_file_with_sftp`, `put_a_file_with_ftp`, `put_a_file_with_sftp`),
//! backed by Smeltd's unified VFS layer (`opendal` FTP & pure-Rust SFTP).

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::file_mgmt::{collect_files, compile_glob, resolve_local, yes};
use super::handed_on;
use crate::nodes::file_read;
use crate::nodes::file_write::{self, Charset, WriteOptions};
use crate::nodes::postgres::not_blank;
use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// Shared configuration for FTP/SFTP upload and download tasks.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RemoteTransferConfig {
    /// Full remote URL (`ftp://host/path/*.csv` or `sftp://host/path/file.csv`).
    /// Give either `remote_url` or `host` + `remote_path`, not both.
    #[serde(default)]
    pub remote_url: Option<String>,
    /// Remote server hostname (when not using `remote_url`).
    #[serde(default)]
    pub host: Option<String>,
    /// Optional remote server port (defaults to 21 for FTP, 22 for SFTP).
    #[serde(default)]
    pub port: Option<u16>,
    /// Remote file, folder, or glob path (when using `host`).
    #[serde(default)]
    pub remote_path: Option<String>,
    /// Storage credentials profile (`storages/<name>.yaml`).
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
    /// Local file or folder path (destination for `get`, source for `put`).
    pub local_path: String,
    /// Optional filename glob filter.
    #[serde(default)]
    pub pattern: Option<String>,
    /// Overwrite existing destination files (default `true`).
    #[serde(default = "yes")]
    pub overwrite: bool,
    /// Append downloaded local paths to `TaskResult.files` (default `false`).
    #[serde(default)]
    pub add_result_filenames: bool,
}

/// Transfer direction.
#[derive(Clone, Copy)]
enum Direction {
    /// Download from remote to local.
    Get,
    /// Upload from local to remote.
    Put,
}

/// Transfer protocol scheme.
#[derive(Clone, Copy)]
enum Scheme {
    /// FTP (`ftp://`).
    Ftp,
    /// SFTP (`sftp://`).
    Sftp,
}

impl Scheme {
    /// URL scheme prefix.
    fn prefix(self) -> &'static str {
        match self {
            Self::Ftp => "ftp",
            Self::Sftp => "sftp",
        }
    }
}

/// `get_a_file_with_ftp`: downloads files from an FTP server to a local path.
pub struct GetFileWithFtp;

impl TaskSpec for GetFileWithFtp {
    const TYPE: &'static str = "get_a_file_with_ftp";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "download";
    type Config = RemoteTransferConfig;
    const DESCRIPTION: &'static str = "Downloads files from an FTP server to a local folder.";
    const EXAMPLE: &'static str = r#"- id: ftp_get
  type: get_a_file_with_ftp
  remote_url: "ftp://files.example.com/in/*.csv"
  storage: partner_ftp
  local_path: inbox
"#;

    /// Validates FTP download settings.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        build_transfer(Scheme::Ftp, Direction::Get, c)
    }
}

/// `get_a_file_with_sftp`: downloads files from an SFTP server to a local path.
pub struct GetFileWithSftp;

impl TaskSpec for GetFileWithSftp {
    const TYPE: &'static str = "get_a_file_with_sftp";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "download";
    type Config = RemoteTransferConfig;
    const DESCRIPTION: &'static str = "Downloads files from an SFTP server to a local folder.";
    const EXAMPLE: &'static str = r#"- id: sftp_get
  type: get_a_file_with_sftp
  remote_url: "sftp://files.example.com/in/*.csv"
  storage: partner_sftp
  local_path: inbox
"#;

    /// Validates SFTP download settings.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        build_transfer(Scheme::Sftp, Direction::Get, c)
    }
}

/// `put_a_file_with_ftp`: uploads local files to an FTP server.
pub struct PutFileWithFtp;

impl TaskSpec for PutFileWithFtp {
    const TYPE: &'static str = "put_a_file_with_ftp";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "upload";
    type Config = RemoteTransferConfig;
    const DESCRIPTION: &'static str = "Uploads local files to an FTP server.";
    const EXAMPLE: &'static str = r#"- id: ftp_put
  type: put_a_file_with_ftp
  remote_url: "ftp://files.example.com/out"
  storage: partner_ftp
  local_path: "out/*.csv"
"#;

    /// Validates FTP upload settings.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        build_transfer(Scheme::Ftp, Direction::Put, c)
    }
}

/// `put_a_file_with_sftp`: uploads local files to an SFTP server.
pub struct PutFileWithSftp;

impl TaskSpec for PutFileWithSftp {
    const TYPE: &'static str = "put_a_file_with_sftp";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "upload";
    type Config = RemoteTransferConfig;
    const DESCRIPTION: &'static str = "Uploads local files to an SFTP server.";
    const EXAMPLE: &'static str = r#"- id: sftp_put
  type: put_a_file_with_sftp
  remote_url: "sftp://files.example.com/out"
  storage: partner_sftp
  local_path: "out/*.csv"
"#;

    /// Validates SFTP upload settings.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        build_transfer(Scheme::Sftp, Direction::Put, c)
    }
}

/// Resolves and validates the remote URL (`remote_url` or `host` + `remote_path`)
/// and returns a runnable transfer task.
fn build_transfer(
    scheme: Scheme,
    direction: Direction,
    c: RemoteTransferConfig,
) -> Result<Box<dyn Task>, Diagnostic> {
    not_blank("local_path", &c.local_path)?;
    let prefix = scheme.prefix();
    let url = match (c.remote_url, c.host, c.remote_path) {
        (Some(_), Some(_), _) | (Some(_), _, Some(_)) => {
            return Err(Diagnostic::error(
                "Give \"remote_url\" or \"host\" + \"remote_path\", not both.",
            )
            .at_path(KeyPath::root().key("remote_url")));
        }
        (Some(u), None, None) => {
            let trimmed = u.trim();
            let expected = format!("{prefix}://");
            if !trimmed.starts_with(&expected) {
                return Err(Diagnostic::error(format!(
                    "\"remote_url\" must start with \"{expected}\"."
                ))
                .at_path(KeyPath::root().key("remote_url")));
            }
            file_read::check_file(trimmed)?;
            trimmed.to_owned()
        }
        (None, Some(h), Some(p)) => {
            not_blank("host", &h)?;
            not_blank("remote_path", &p)?;
            let host_port = match c.port {
                Some(port) => format!("{}:{port}", h.trim()),
                None => h.trim().to_owned(),
            };
            let rel = p.trim().trim_start_matches('/');
            let full = format!("{prefix}://{host_port}/{rel}");
            file_read::check_file(&full)?;
            full
        }
        _ => {
            return Err(Diagnostic::error(
                "Give either \"remote_url\" or both \"host\" and \"remote_path\".",
            )
            .at_path(KeyPath::root().key("remote_url")));
        }
    };
    let matcher = compile_glob(c.pattern.as_deref(), "pattern")?;
    Ok(Box::new(TransferRunner {
        direction,
        remote_url: url,
        storage: c.storage,
        local_path: c.local_path,
        matcher,
        overwrite: c.overwrite,
        add_result: c.add_result_filenames,
    }))
}

/// Runnable FTP/SFTP transfer task.
struct TransferRunner {
    /// Download or upload.
    direction: Direction,
    /// Resolved `ftp://...` or `sftp://...` URL.
    remote_url: String,
    /// Optional storage profile.
    storage: Option<crate::vfs::StorageRef>,
    /// Local file or folder path.
    local_path: String,
    /// Optional filename glob.
    matcher: Option<globset::GlobMatcher>,
    /// Overwrite existing files.
    overwrite: bool,
    /// Add downloaded local paths to result files.
    add_result: bool,
}

impl Task for TransferRunner {
    /// Executes the remote download or upload via Smeltd VFS.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let direction = self.direction;
        let remote_url = self.remote_url.clone();
        let storage = self.storage.clone();
        let local_path = self.local_path.clone();
        let matcher = self.matcher.clone();
        let overwrite = self.overwrite;
        let add_result = self.add_result;

        Box::pin(async move {
            let local = resolve_local(&cx, &local_path, "local_path")?;
            let mut out = handed_on(&cx);
            match direction {
                Direction::Get => {
                    let remote_place = cx.vars.place(&remote_url, storage.as_ref())?;
                    let sources = file_read::find(&remote_url, &remote_place).await?;
                    let multi = sources.len() > 1 || local.is_dir();
                    if multi {
                        std::fs::create_dir_all(&local).map_err(|e| {
                            Diagnostic::error(format!(
                                "Could not create local folder \"{local_path}\"."
                            ))
                            .with_detail(e.to_string())
                        })?;
                    }
                    for item in sources {
                        let name = item.name().unwrap_or("file");
                        if let Some(ref m) = matcher
                            && !m.is_match(name)
                        {
                            continue;
                        }
                        let dst = if multi {
                            local.join(name)
                        } else {
                            if let Some(parent) = local.parent() {
                                std::fs::create_dir_all(parent).map_err(|e| {
                                    Diagnostic::error(format!(
                                        "Could not create folder for \"{local_path}\"."
                                    ))
                                    .with_detail(e.to_string())
                                })?;
                            }
                            local.clone()
                        };
                        if dst.exists() && !overwrite {
                            return Err(Diagnostic::error(format!(
                                "Local file \"{}\" already exists and \"overwrite\" is false.",
                                dst.display()
                            )));
                        }
                        let mut raw =
                            file_read::open_raw(&remote_url, &item, file_read::CHUNK_BYTES).await?;
                        let mut buf = Vec::new();
                        while let Some(chunk) = raw.next().await? {
                            buf.extend_from_slice(&chunk.to_bytes());
                        }
                        std::fs::write(&dst, &buf).map_err(|e| {
                            Diagnostic::error(format!("Could not write \"{}\".", dst.display()))
                                .with_detail(e.to_string())
                        })?;
                        if add_result {
                            out.files.push(dst);
                        }
                    }
                }
                Direction::Put => {
                    let mut files = Vec::new();
                    collect_files(&local, matcher.as_ref(), false, &mut files)?;
                    let base = remote_url.trim_end_matches('/');
                    for f in files {
                        let fname = f
                            .file_name()
                            .and_then(|n| n.to_str())
                            .ok_or_else(|| Diagnostic::error("Local file has no name."))?;
                        let target_url = format!("{base}/{fname}");
                        let place = cx.vars.place(&target_url, storage.as_ref())?;
                        let bytes = std::fs::read(&f).map_err(|e| {
                            Diagnostic::error(format!("Could not read \"{}\".", f.display()))
                                .with_detail(e.to_string())
                        })?;
                        let (mut sink, _) = file_write::create(
                            &target_url,
                            &place,
                            WriteOptions {
                                charset: Charset::Utf8,
                                gzip: false,
                                append: false,
                            },
                        )
                        .await?;
                        sink.write_bytes(bytes).await?;
                        sink.finish().await?;
                    }
                }
            }
            Ok(out)
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::tasks::testing::error;

    /// Config validation checks scheme prefixes, missing/both URL & host, and blank local_path.
    #[test]
    fn checks_configs() {
        assert_eq!(
            error::<GetFileWithFtp>(json!({ "remote_url": "sftp://h/a", "local_path": "x" })).1,
            "remote_url"
        );
        assert_eq!(
            error::<GetFileWithSftp>(json!({ "remote_url": "ftp://h/a", "local_path": "x" })).1,
            "remote_url"
        );
        assert_eq!(
            error::<PutFileWithFtp>(json!({ "local_path": "x" })).1,
            "remote_url"
        );
        assert_eq!(
            error::<PutFileWithSftp>(
                json!({ "host": "h", "remote_path": "/out", "local_path": "" })
            )
            .1,
            "local_path"
        );
        let ok: RemoteTransferConfig = serde_json::from_value(json!({
            "host": "sftp.example.com",
            "port": 2222,
            "remote_path": "/uploads",
            "local_path": "out/*.csv"
        }))
        .expect("cfg");
        assert!(PutFileWithSftp::build(ok).is_ok());
    }
}
