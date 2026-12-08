//! `sftp_put`: uploads local files named in `source_filename_field` to a remote
//! directory over SFTP (`russh` + `russh-sftp`).
//!
//! ```yaml
//! - id: upload_sftp
//!   type: sftp_put
//!   host: sftp.example.com
//!   user: upload
//!   password: ${secret:SFTP_PASS}
//!   source_filename_field: local_file
//!   remote_directory: /incoming
//! ```

use std::path::PathBuf;

use arrow_cast::display::array_value_to_string;
use russh_sftp::client::SftpSession;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use tokio::io::AsyncWriteExt as _;

use super::run_ssh_commands::connect_ssh;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct SftpPut;

/// Config of [`SftpPut`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SftpPutConfig {
    /// SFTP server hostname or IP.
    pub host: String,
    /// SSH/SFTP port (default `22`).
    #[serde(default = "default_port")]
    pub port: u16,
    /// Login username.
    pub user: String,
    /// Password authentication (`${secret:NAME}`).
    #[serde(default)]
    pub password: Option<String>,
    /// Private key file path for public-key authentication.
    #[serde(default)]
    pub private_key_file: Option<String>,
    /// Optional passphrase for `private_key_file`.
    #[serde(default)]
    pub passphrase: Option<String>,
    /// Input column containing local file paths to upload.
    pub source_filename_field: String,
    /// Destination directory on the remote SFTP server.
    pub remote_directory: String,
}

/// Default SFTP port `22`.
fn default_port() -> u16 {
    22
}

impl NodeSpec for SftpPut {
    const TYPE: &'static str = "sftp_put";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "upload";
    type Config = SftpPutConfig;
    const DESCRIPTION: &'static str =
        "Uploads local files referenced in `source_filename_field` to a remote SFTP directory.";
    const EXAMPLE: &'static str = r#"- id: upload_sftp
  type: sftp_put
  host: sftp.example.com
  user: upload
  password: ${secret:SFTP_PASS}
  source_filename_field: local_file
  remote_directory: /incoming
"#;

    /// Validates non-blank `host`, `user`, `source_filename_field`, and `remote_directory`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        for (k, v) in [
            ("host", &config.host),
            ("user", &config.user),
            ("source_filename_field", &config.source_filename_field),
            ("remote_directory", &config.remote_directory),
        ] {
            if v.trim().is_empty() {
                return Err(Diagnostic::error(format!("`{k}` must not be blank."))
                    .at_path(KeyPath::root().key(k)));
            }
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `sftp_put` node.
struct Runner {
    /// Validated config.
    config: SftpPutConfig,
}

impl Node for Runner {
    /// Opens an SFTP subsystem session, uploads each record's local file, and forwards batches.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let handle = connect_ssh(
                &self.config.host,
                self.config.port,
                &self.config.user,
                self.config.password.as_deref(),
                self.config.private_key_file.as_deref(),
                self.config.passphrase.as_deref(),
            )
            .await?;
            let chan = handle
                .channel_open_session()
                .await
                .map_err(|e| Diagnostic::error(format!("SFTP channel open failed: {e}")))?;
            chan.request_subsystem(true, "sftp")
                .await
                .map_err(|e| Diagnostic::error(format!("SFTP subsystem request failed: {e}")))?;
            let sftp = SftpSession::new(chan.into_stream())
                .await
                .map_err(|e| Diagnostic::error(format!("SFTP session init failed: {e}")))?;

            let remote_dir = self.config.remote_directory.trim_end_matches('/');
            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let idx = batch
                    .schema()
                    .index_of(&self.config.source_filename_field)
                    .map_err(|_| {
                        Diagnostic::error(format!(
                            "Column \"{}\" not found in input.",
                            self.config.source_filename_field
                        ))
                    })?;
                let col = batch.column(idx);
                for row in 0..batch.num_rows() {
                    if col.is_null(row) {
                        continue;
                    }
                    let local =
                        PathBuf::from(array_value_to_string(col, row).unwrap_or_default().trim());
                    let fname = local.file_name().and_then(|s| s.to_str()).ok_or_else(|| {
                        Diagnostic::error(format!("Invalid filename \"{}\".", local.display()))
                    })?;
                    let bytes = std::fs::read(&local).map_err(|e| {
                        Diagnostic::error(format!("Cannot read \"{}\": {e}", local.display()))
                    })?;
                    let remote_path = format!("{remote_dir}/{fname}");
                    let mut remote_file = sftp.create(&remote_path).await.map_err(|e| {
                        Diagnostic::error(format!("Cannot create remote \"{remote_path}\": {e}"))
                    })?;
                    remote_file.write_all(&bytes).await.map_err(|e| {
                        Diagnostic::error(format!("Failed uploading \"{remote_path}\": {e}"))
                    })?;
                    let _ = remote_file.shutdown().await;
                }
                if !io.output.send(batch).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::config;

    #[test]
    fn validates_sftp_put_config() {
        let bad: SftpPutConfig = config(json!({
            "host": "sftp.example.com",
            "user": "u",
            "source_filename_field": "f",
            "remote_directory": ""
        }));
        assert!(SftpPut::build(bad).is_err());
    }
}
