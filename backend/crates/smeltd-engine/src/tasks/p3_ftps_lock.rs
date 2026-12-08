//! P3 FTP/FTPS transfer and file-lock workflow tasks:
//! `ftp_delete`, `get_a_file_with_ftps`, `upload_files_to_ftps`, and `check_files_locked`.

use std::fs::OpenOptions;
use std::path::PathBuf;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::handed_on;
use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// `ftp_delete`: deletes a remote file on an FTP/FTPS server via `opendal`.
pub struct FtpDelete;

/// Config of [`FtpDelete`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FtpDeleteConfig {
    /// FTP server endpoint (`host:port`, e.g. `ftp.example.com:21`).
    pub endpoint: String,
    /// Login username.
    pub user: String,
    /// Login password (`${secret:NAME}`).
    #[serde(default)]
    pub password: Option<String>,
    /// Remote file path to delete.
    pub remote_path: String,
}

impl TaskSpec for FtpDelete {
    const TYPE: &'static str = "ftp_delete";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "trash-2";
    type Config = FtpDeleteConfig;
    const DESCRIPTION: &'static str = "Deletes a file from a remote FTP server.";
    const EXAMPLE: &'static str = r#"- id: rm_ftp
  type: ftp_delete
  endpoint: ftp.example.com:21
  user: etl
  password: ${secret:FTP_PASS}
  remote_path: /incoming/old.csv
"#;

    /// Validates non-blank `endpoint`, `user`, and `remote_path`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        for (k, v) in [
            ("endpoint", &c.endpoint),
            ("user", &c.user),
            ("remote_path", &c.remote_path),
        ] {
            if v.trim().is_empty() {
                return Err(Diagnostic::error(format!("`{k}` must not be blank."))
                    .at_path(KeyPath::root().key(k)));
            }
        }
        Ok(Box::new(FtpDeleteRunner(c)))
    }
}

/// Builds an `opendal::Operator` for an FTP/FTPS endpoint.
fn ftp_operator(
    endpoint: &str,
    user: &str,
    password: Option<&str>,
) -> Result<opendal::Operator, Diagnostic> {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(opendal::install_default);
    let builder = opendal::services::Ftp::default()
        .endpoint(endpoint)
        .user(user)
        .password(password.unwrap_or(""));
    opendal::Operator::new(builder)
        .map_err(|e| Diagnostic::error(format!("Invalid FTP operator config: {e}")))
}

/// Runnable [`FtpDelete`].
struct FtpDeleteRunner(FtpDeleteConfig);

impl Task for FtpDeleteRunner {
    /// Connects to the FTP server and deletes `remote_path`.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            let op = ftp_operator(&cfg.endpoint, &cfg.user, cfg.password.as_deref())?;
            op.delete(&cfg.remote_path).await.map_err(|e| {
                Diagnostic::error(format!("FTP delete \"{}\" failed: {e}", cfg.remote_path))
            })?;
            Ok(handed_on(&cx))
        })
    }
}

/// Shared config for [`GetAFileWithFtps`] and [`UploadFilesToFtps`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FtpsTransferConfig {
    /// FTPS server endpoint (`ftps://host:port` or `host:port`).
    pub endpoint: String,
    /// Login username.
    pub user: String,
    /// Login password (`${secret:NAME}`).
    #[serde(default)]
    pub password: Option<String>,
    /// Remote file path.
    pub remote_path: String,
    /// Local file path.
    pub local_path: String,
}

/// `get_a_file_with_ftps`: downloads a file from an FTPS server to `local_path`.
pub struct GetAFileWithFtps;

impl TaskSpec for GetAFileWithFtps {
    const TYPE: &'static str = "get_a_file_with_ftps";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "download";
    type Config = FtpsTransferConfig;
    const DESCRIPTION: &'static str =
        "Downloads a file from an FTPS (FTP over TLS) server to a local path.";
    const EXAMPLE: &'static str = r#"- id: ftps_get
  type: get_a_file_with_ftps
  endpoint: ftps://files.example.com:990
  user: etl
  password: ${secret:FTPS_PASS}
  remote_path: /export/orders.csv
  local_path: data/orders.csv
"#;

    /// Validates non-blank fields.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        validate_ftps(&c)?;
        Ok(Box::new(FtpsRunner {
            cfg: c,
            upload: false,
        }))
    }
}

/// `upload_files_to_ftps`: uploads a local file to an FTPS server.
pub struct UploadFilesToFtps;

impl TaskSpec for UploadFilesToFtps {
    const TYPE: &'static str = "upload_files_to_ftps";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "upload";
    type Config = FtpsTransferConfig;
    const DESCRIPTION: &'static str = "Uploads a local file to an FTPS (FTP over TLS) server.";
    const EXAMPLE: &'static str = r#"- id: ftps_put
  type: upload_files_to_ftps
  endpoint: ftps://files.example.com:990
  user: etl
  password: ${secret:FTPS_PASS}
  local_path: out/orders.csv
  remote_path: /incoming/orders.csv
"#;

    /// Validates non-blank fields.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        validate_ftps(&c)?;
        Ok(Box::new(FtpsRunner {
            cfg: c,
            upload: true,
        }))
    }
}

/// Validates [`FtpsTransferConfig`].
fn validate_ftps(c: &FtpsTransferConfig) -> Result<(), Diagnostic> {
    for (k, v) in [
        ("endpoint", &c.endpoint),
        ("user", &c.user),
        ("remote_path", &c.remote_path),
        ("local_path", &c.local_path),
    ] {
        if v.trim().is_empty() {
            return Err(Diagnostic::error(format!("`{k}` must not be blank."))
                .at_path(KeyPath::root().key(k)));
        }
    }
    Ok(())
}

/// Runnable FTPS download/upload task.
struct FtpsRunner {
    /// Validated config.
    cfg: FtpsTransferConfig,
    /// `true` for upload, `false` for download.
    upload: bool,
}

impl Task for FtpsRunner {
    /// Transfers bytes between `local_path` and `remote_path` via `opendal::services::Ftp`.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.cfg.clone();
        let upload = self.upload;
        Box::pin(async move {
            let op = ftp_operator(&cfg.endpoint, &cfg.user, cfg.password.as_deref())?;
            let local = PathBuf::from(cx.vars.place(&cfg.local_path, None)?.shown());
            if upload {
                let bytes = std::fs::read(&local).map_err(|e| {
                    Diagnostic::error(format!("Cannot read \"{}\": {e}", local.display()))
                })?;
                op.write(&cfg.remote_path, bytes).await.map_err(|e| {
                    Diagnostic::error(format!("FTPS upload \"{}\" failed: {e}", cfg.remote_path))
                })?;
            } else {
                let data = op.read(&cfg.remote_path).await.map_err(|e| {
                    Diagnostic::error(format!("FTPS download \"{}\" failed: {e}", cfg.remote_path))
                })?;
                if let Some(parent) = local.parent()
                    && !parent.as_os_str().is_empty()
                {
                    std::fs::create_dir_all(parent).map_err(|e| {
                        Diagnostic::error(format!("Cannot create \"{}\": {e}", parent.display()))
                    })?;
                }
                std::fs::write(&local, data.to_bytes()).map_err(|e| {
                    Diagnostic::error(format!("Cannot write \"{}\": {e}", local.display()))
                })?;
            }
            Ok(handed_on(&cx))
        })
    }
}

/// `check_files_locked`: succeeds only when none of the configured local files
/// are locked by another process.
pub struct CheckFilesLocked;

/// Config of [`CheckFilesLocked`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CheckFilesLockedConfig {
    /// One or more local file paths to test.
    pub files: Vec<String>,
}

impl TaskSpec for CheckFilesLocked {
    const TYPE: &'static str = "check_files_locked";
    const CATEGORY: Category = Category::Conditions;
    const ICON: &'static str = "lock-open";
    type Config = CheckFilesLockedConfig;
    const DESCRIPTION: &'static str =
        "Checks that none of the configured local files are locked by another process.";
    const EXAMPLE: &'static str = r#"- id: check_locks
  type: check_files_locked
  files:
    - data/orders.csv
"#;

    /// Validates non-empty `files`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        if c.files.is_empty() {
            return Err(Diagnostic::error("`files` must contain at least one path.")
                .at_path(KeyPath::root().key("files")));
        }
        Ok(Box::new(CheckLockedRunner(c)))
    }
}

/// Runnable [`CheckFilesLocked`].
struct CheckLockedRunner(CheckFilesLockedConfig);

impl Task for CheckLockedRunner {
    /// Attempts a non-blocking exclusive lock on every file; fails if any is locked.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            for raw in &cfg.files {
                let p = PathBuf::from(cx.vars.place(raw, None)?.shown());
                if !p.exists() {
                    continue;
                }
                let f = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&p)
                    .map_err(|e| {
                        Diagnostic::error(format!(
                            "File \"{}\" is locked/unwritable: {e}",
                            p.display()
                        ))
                    })?;
                if f.try_lock().is_err() {
                    return Err(Diagnostic::error(format!(
                        "File \"{}\" is currently locked by another process.",
                        p.display()
                    )));
                }
            }
            Ok(handed_on(&cx))
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::report::RunStatus;
    use crate::tasks::testing::run;

    #[tokio::test]
    async fn check_files_locked_succeeds_for_unlocked_file() {
        let dir = tempfile::tempdir().expect("tmp");
        let f = dir.path().join("ok.csv");
        std::fs::write(&f, "a,b\n1,2\n").expect("w");

        let yaml = format!(
            "{{ id: t, type: check_files_locked, files: [\"{}\"] }}",
            f.display()
        );
        assert_eq!(run(dir.path(), &yaml).await.status, RunStatus::Succeeded);
    }
}
