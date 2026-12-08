//! `run_ssh_commands`: executes remote shell commands over SSH (`russh`) for
//! each incoming record (or once as a source when `command` is given) and
//! captures stdout, stderr, and exit code.
//!
//! ```yaml
//! - id: ssh_exec
//!   type: run_ssh_commands
//!   host: 10.0.0.10
//!   user: deploy
//!   password: ${secret:SSH_PASS}
//!   command_field: cmd
//! ```

use std::sync::Arc;
use std::time::Duration;

use arrow_array::builder::{Int64Builder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use russh::ChannelMsg;
use russh::client::{self, Handler};
use russh::keys::{HashAlg, PrivateKeyWithHashAlg, PublicKeyOrCertificate};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct RunSshCommands;

/// Config of [`RunSshCommands`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunSshCommandsConfig {
    /// SSH server hostname or IP.
    pub host: String,
    /// SSH port (default `22`).
    #[serde(default = "default_port")]
    pub port: u16,
    /// SSH login username.
    pub user: String,
    /// Password authentication (`${secret:NAME}`).
    #[serde(default)]
    pub password: Option<String>,
    /// Path to a private key file for public-key authentication.
    #[serde(default)]
    pub private_key_file: Option<String>,
    /// Optional passphrase for `private_key_file`.
    #[serde(default)]
    pub passphrase: Option<String>,
    /// Input column containing the remote command to execute (mutually optional with `command`).
    #[serde(default)]
    pub command_field: Option<String>,
    /// Static command to execute when `command_field` is omitted.
    #[serde(default)]
    pub command: Option<String>,
    /// Output column for stdout (default `"stdout"`).
    #[serde(default = "default_stdout_field")]
    pub stdout_field: String,
    /// Output column for stderr (default `"stderr"`).
    #[serde(default = "default_stderr_field")]
    pub stderr_field: String,
    /// Output column for exit status (default `"exit_code"`).
    #[serde(default = "default_exit_code_field")]
    pub exit_code_field: String,
}

/// Default SSH port `22`.
fn default_port() -> u16 {
    22
}

/// Default `stdout_field`.
fn default_stdout_field() -> String {
    "stdout".to_string()
}

/// Default `stderr_field`.
fn default_stderr_field() -> String {
    "stderr".to_string()
}

/// Default `exit_code_field`.
fn default_exit_code_field() -> String {
    "exit_code".to_string()
}

impl NodeSpec for RunSshCommands {
    const TYPE: &'static str = "run_ssh_commands";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "terminal";
    type Config = RunSshCommandsConfig;
    const DESCRIPTION: &'static str = "Executes commands on a remote host over SSH (password or private key auth) and captures stdout, stderr, and exit code.";
    const EXAMPLE: &'static str = r#"- id: ssh_exec
  type: run_ssh_commands
  host: 10.0.0.10
  user: deploy
  password: ${secret:SSH_PASS}
  command_field: cmd
"#;

    /// Validates host, user, and that either `command` or `command_field` is provided.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.host.trim().is_empty() {
            return Err(
                Diagnostic::error("`host` must not be blank.").at_path(KeyPath::root().key("host"))
            );
        }
        if config.user.trim().is_empty() {
            return Err(
                Diagnostic::error("`user` must not be blank.").at_path(KeyPath::root().key("user"))
            );
        }
        if config
            .command
            .as_deref()
            .is_none_or(|s| s.trim().is_empty())
            && config
                .command_field
                .as_deref()
                .is_none_or(|s| s.trim().is_empty())
        {
            return Err(
                Diagnostic::error("Provide either `command` or `command_field`.")
                    .at_path(KeyPath::root().key("command")),
            );
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Minimal `russh` client handler accepting the server host key.
pub(crate) struct SshClientHandler;

impl Handler for SshClientHandler {
    type Error = russh::Error;

    /// Accepts server host key during session establishment.
    async fn check_server_key(
        &mut self,
        _key: &PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        Ok(true)
    }
}

/// Opens and authenticates an SSH session using password or private key.
pub(crate) async fn connect_ssh(
    host: &str,
    port: u16,
    user: &str,
    password: Option<&str>,
    private_key_file: Option<&str>,
    passphrase: Option<&str>,
) -> Result<client::Handle<SshClientHandler>, Diagnostic> {
    let cfg = Arc::new(client::Config {
        inactivity_timeout: Some(Duration::from_secs(60)),
        ..Default::default()
    });
    let mut handle = client::connect(cfg, (host, port), SshClientHandler)
        .await
        .map_err(|e| Diagnostic::error(format!("SSH connect to {host}:{port} failed: {e}")))?;

    let authed = if let Some(key_path) = private_key_file {
        let key = russh::keys::load_secret_key(key_path, passphrase).map_err(|e| {
            Diagnostic::error(format!("Failed loading SSH key \"{key_path}\": {e}"))
        })?;
        let key_with_alg = PrivateKeyWithHashAlg::new(Arc::new(key), Some(HashAlg::Sha256));
        handle
            .authenticate_publickey(user, key_with_alg)
            .await
            .map_err(|e| Diagnostic::error(format!("SSH key auth failed: {e}")))?
    } else {
        handle
            .authenticate_password(user, password.unwrap_or(""))
            .await
            .map_err(|e| Diagnostic::error(format!("SSH password auth failed: {e}")))?
    };

    if !authed.success() {
        return Err(Diagnostic::error(format!(
            "SSH authentication rejected for user \"{user}\"."
        )));
    }
    Ok(handle)
}

/// Runs one remote shell command over an open SSH session and returns `(stdout, stderr, exit_code)`.
async fn exec_remote(
    handle: &client::Handle<SshClientHandler>,
    cmd: &str,
) -> Result<(String, String, i64), Diagnostic> {
    let mut chan = handle
        .channel_open_session()
        .await
        .map_err(|e| Diagnostic::error(format!("SSH channel open failed: {e}")))?;
    chan.exec(true, cmd)
        .await
        .map_err(|e| Diagnostic::error(format!("SSH exec failed: {e}")))?;

    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let mut code = 0i64;
    while let Some(msg) = chan.wait().await {
        match msg {
            ChannelMsg::Data { data } => stdout.extend_from_slice(&data),
            ChannelMsg::ExtendedData { data, ext: 1 } => stderr.extend_from_slice(&data),
            ChannelMsg::ExitStatus { exit_status } => code = i64::from(exit_status),
            _ => {}
        }
    }
    Ok((
        String::from_utf8_lossy(&stdout).trim_end().to_string(),
        String::from_utf8_lossy(&stderr).trim_end().to_string(),
        code,
    ))
}

/// Runnable `run_ssh_commands` node.
struct Runner {
    /// Validated config.
    config: RunSshCommandsConfig,
}

impl Node for Runner {
    /// Connects over SSH and executes either a single static command or one per incoming row.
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

            if io.input.is_source() {
                let cmd = self.config.command.as_deref().unwrap_or("");
                let (out, err, code) = exec_remote(&handle, cmd).await?;
                let mut ob = StringBuilder::new();
                let mut eb = StringBuilder::new();
                let mut cb = Int64Builder::new();
                ob.append_value(out);
                eb.append_value(err);
                cb.append_value(code);
                let schema = Arc::new(Schema::new(vec![
                    Field::new(&self.config.stdout_field, DataType::Utf8, false),
                    Field::new(&self.config.stderr_field, DataType::Utf8, false),
                    Field::new(&self.config.exit_code_field, DataType::Int64, false),
                ]));
                let batch = RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(ob.finish()) as ArrayRef,
                        Arc::new(eb.finish()) as ArrayRef,
                        Arc::new(cb.finish()) as ArrayRef,
                    ],
                )
                .map_err(|e| Diagnostic::error(e.to_string()))?;
                let _ = io.output.send(batch).await;
                return Ok(());
            }

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let cmd_idx = match &self.config.command_field {
                    Some(cf) => Some(schema.index_of(cf).map_err(|_| {
                        Diagnostic::error(format!("Command column \"{cf}\" not found."))
                    })?),
                    None => None,
                };
                let mut ob = StringBuilder::new();
                let mut eb = StringBuilder::new();
                let mut cb = Int64Builder::with_capacity(batch.num_rows());
                for row in 0..batch.num_rows() {
                    let cmd = match cmd_idx {
                        Some(i) => array_value_to_string(batch.column(i), row).unwrap_or_default(),
                        None => self.config.command.clone().unwrap_or_default(),
                    };
                    let (out, err, code) = exec_remote(&handle, &cmd).await?;
                    ob.append_value(out);
                    eb.append_value(err);
                    cb.append_value(code);
                }
                let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
                fields.push(Arc::new(Field::new(
                    &self.config.stdout_field,
                    DataType::Utf8,
                    false,
                )));
                fields.push(Arc::new(Field::new(
                    &self.config.stderr_field,
                    DataType::Utf8,
                    false,
                )));
                fields.push(Arc::new(Field::new(
                    &self.config.exit_code_field,
                    DataType::Int64,
                    false,
                )));
                let mut cols = batch.columns().to_vec();
                cols.push(Arc::new(ob.finish()) as ArrayRef);
                cols.push(Arc::new(eb.finish()) as ArrayRef);
                cols.push(Arc::new(cb.finish()) as ArrayRef);
                let out_batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)
                    .map_err(|e| Diagnostic::error(e.to_string()))?;
                if !io.output.send(out_batch).await {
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
    fn validates_ssh_config() {
        let bad: RunSshCommandsConfig = config(json!({
            "host": "127.0.0.1",
            "user": "deploy"
        }));
        assert!(RunSshCommands::build(bad).is_err());
    }
}
