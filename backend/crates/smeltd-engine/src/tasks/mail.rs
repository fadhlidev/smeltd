//! `mail` task: sends an email through an SMTP server.
//!
//! ```yaml
//! - id: notify
//!   type: mail
//!   server:
//!     host: smtp.example.com
//!     port: 587                  # default by security: 587, 465, 25
//!     security: starttls         # starttls (default) | tls | none
//!     user: etl@example.com
//!     password: ${secret:SMTP}
//!   from: Smeltd <etl@example.com>
//!   to: [ops@example.com]
//!   cc: [lead@example.com]       # optional; so are bcc and reply_to
//!   subject: Nightly load of ${day} failed
//!   body: See the attached log.
//!   html: false                  # body is HTML
//!   attachments: ["logs/${day}.log"]
//!   attach_previous_files: true  # files the previous task found or wrote
//! ```
//!
//! `starttls` and `tls` check the server's certificate against the public
//! roots; `none` sends in clear text and is meant for a relay on the same
//! machine or network. The task fails when the server refuses the login,
//! the sender or every recipient. The previous result is handed on
//! unchanged.

use std::fmt;
use std::sync::Arc;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

mod send;

/// `mail`: sends an email.
pub struct Mail;

/// Config of [`Mail`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MailConfig {
    /// SMTP server to send through.
    pub server: SmtpServer,
    /// Sender, `Name <address>` or `address`.
    pub from: String,
    /// Recipients.
    #[serde(default)]
    pub to: Vec<String>,
    /// Copy recipients.
    #[serde(default)]
    pub cc: Vec<String>,
    /// Hidden copy recipients.
    #[serde(default)]
    pub bcc: Vec<String>,
    /// Where replies go.
    #[serde(default)]
    pub reply_to: Option<String>,
    /// Subject line.
    pub subject: String,
    /// Message text.
    #[serde(default)]
    pub body: String,
    /// `body` is HTML.
    #[serde(default)]
    pub html: bool,
    /// Files to attach, relative to the workflow's folder.
    #[serde(default)]
    pub attachments: Vec<String>,
    /// Also attach the files the previous task found or wrote.
    #[serde(default)]
    pub attach_previous_files: bool,
}

/// How to reach and log in to the SMTP server.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SmtpServer {
    /// Host name or address.
    pub host: String,
    /// Port; default 587 for `starttls`, 465 for `tls`, 25 for `none`.
    #[serde(default)]
    pub port: Option<u16>,
    /// How the connection is secured.
    #[serde(default)]
    pub security: Security,
    /// Login name; no login without it.
    #[serde(default)]
    pub user: Option<String>,
    /// Login password; use `${secret:NAME}`.
    #[serde(default)]
    pub password: Option<String>,
    /// Seconds to wait for the server on each step (default 60).
    #[serde(default)]
    pub timeout: Option<f64>,
}

impl fmt::Debug for SmtpServer {
    /// Shows every key but the password, which reads `***` when set.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SmtpServer")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("security", &self.security)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "***"))
            .field("timeout", &self.timeout)
            .finish()
    }
}

/// How the SMTP connection is secured.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum Security {
    /// Plain connection upgraded with `STARTTLS`; refused without it.
    #[default]
    Starttls,
    /// TLS from the first byte.
    Tls,
    /// No encryption.
    None,
}

impl TaskSpec for Mail {
    const TYPE: &'static str = "mail";
    const CATEGORY: Category = Category::Mail;
    const ICON: &'static str = "mail";
    type Config = MailConfig;
    const DESCRIPTION: &'static str = "Sends an email through an SMTP server.";
    const EXAMPLE: &'static str = r#"- id: notify
  type: mail
  server:
    host: smtp.example.com
    port: 587                  # default by security: 587, 465, 25
    security: starttls         # starttls (default) | tls | none
    user: etl@example.com
    password: ${secret:SMTP}
  from: Smeltd <etl@example.com>
  to: [ops@example.com]
  cc: [lead@example.com]       # optional; so are bcc and reply_to
  subject: Nightly load of ${day} failed
  body: See the attached log.
  html: false                  # body is HTML
  attachments: ["logs/${day}.log"]
  attach_previous_files: true  # files the previous task found or wrote
"#;

    /// Checks addresses, that someone receives the mail, the login and
    /// the server keys, and builds the transport (nothing connects yet).
    fn build(c: MailConfig) -> Result<Box<dyn Task>, Diagnostic> {
        let at = |key: &str| KeyPath::root().key(key);
        if c.to.is_empty() && c.cc.is_empty() && c.bcc.is_empty() {
            return Err(Diagnostic::error(
                "Give at least one recipient in \"to\", \"cc\" or \"bcc\".",
            )
            .at_path(at("to")));
        }
        if c.attachments.iter().any(|f| f.trim().is_empty()) {
            return Err(
                Diagnostic::error("An attachment needs a file name.").at_path(at("attachments"))
            );
        }
        let mail = send::Prepared::new(&c)?;
        Ok(Box::new(Arc::new(Running {
            mail,
            attachments: c.attachments,
            attach_previous_files: c.attach_previous_files,
        })))
    }
}

/// Sends the mail `c` describes once, outside any run, the way the task
/// does: the server's run notifications use it. `attachments` and
/// `attach_previous_files` are ignored.
///
/// # Errors
/// What [`Mail`]'s build refuses (no recipient, a bad address, half a
/// login, ...), or the server can't be reached or refuses the mail.
pub async fn send_mail(c: &MailConfig) -> Result<(), Diagnostic> {
    if c.to.is_empty() && c.cc.is_empty() && c.bcc.is_empty() {
        return Err(Diagnostic::error(
            "Give at least one recipient in \"to\", \"cc\" or \"bcc\".",
        ));
    }
    send::Prepared::new(c)?.send(&[]).await
}

/// Runnable [`Mail`].
struct Running {
    /// Transport and message headers.
    mail: send::Prepared,
    /// Files to attach as written.
    attachments: Vec<String>,
    /// Attach the previous task's files.
    attach_previous_files: bool,
}

impl Task for Arc<Running> {
    /// Reads the attachments, builds the message and sends it.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let me = Arc::clone(self);
        Box::pin(async move {
            let mut files = Vec::new();
            for f in &me.attachments {
                files.push((f.clone(), cx.vars.place(f, None)?));
            }
            if me.attach_previous_files {
                files.extend(cx.previous.files.iter().map(|p| {
                    let shown = p.display().to_string();
                    let place = crate::vfs::Place::from_shown(&shown);
                    (shown, place)
                }));
            }
            me.mail.send(&files).await?;
            Ok(super::handed_on(&cx))
        })
    }
}

#[cfg(test)]
mod tests;
