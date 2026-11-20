//! Building and sending one `mail` message with `lettre`.

use std::path::PathBuf;
use std::time::Duration;

use lettre::message::header::ContentType;
use lettre::message::{Attachment, Mailbox, MultiPart, SinglePart};
use lettre::transport::smtp::authentication::Credentials;
use lettre::transport::smtp::client::{Tls, TlsParameters};
use lettre::{AsyncSmtpTransport, AsyncTransport, Message, Tokio1Executor};
use smeltd_core::{Diagnostic, KeyPath};

use super::{MailConfig, Security};

/// Longest allowed server `timeout`: an hour.
const MAX_TIMEOUT: f64 = 3600.0;

/// Transport and headers of a mail, ready to send many times.
pub(super) struct Prepared {
    /// SMTP client (holds the login).
    transport: AsyncSmtpTransport<Tokio1Executor>,
    /// Sender.
    from: Mailbox,
    /// Recipients by header: `To`, `Cc`, `Bcc`.
    to: [Vec<Mailbox>; 3],
    /// Reply address.
    reply_to: Option<Mailbox>,
    /// Subject line.
    subject: String,
    /// Text.
    body: String,
    /// `body` is HTML.
    html: bool,
}

impl Prepared {
    /// Parses the addresses and builds the transport for `c`.
    ///
    /// # Errors
    /// A bad address, a password without user (or the other way round), a
    /// blank host or a timeout out of range, pointed at its key.
    pub(super) fn new(c: &MailConfig) -> Result<Self, Diagnostic> {
        let s = &c.server;
        let at = |key: &str| KeyPath::root().key("server").key(key);
        if s.host.trim().is_empty() {
            return Err(Diagnostic::error("\"host\" can't be empty.").at_path(at("host")));
        }
        if s.port == Some(0) {
            return Err(Diagnostic::error("\"port\" can't be 0.").at_path(at("port")));
        }
        let timeout = match s.timeout {
            None => None,
            Some(t) if t > 0.0 && t <= MAX_TIMEOUT => Some(Duration::from_secs_f64(t)),
            Some(t) => {
                return Err(Diagnostic::error(format!(
                    "Wait for the server more than 0 and up to {MAX_TIMEOUT} seconds, not {t}."
                ))
                .at_path(at("timeout")));
            }
        };
        let tls = |params: fn(TlsParameters) -> Tls| {
            TlsParameters::new(s.host.clone()).map(params).map_err(|e| {
                Diagnostic::error("Could not set up TLS for the mail server.")
                    .with_detail(e.to_string())
                    .at_path(at("security"))
            })
        };
        let (tls, port) = match s.security {
            Security::Starttls => (tls(Tls::Required)?, 587),
            Security::Tls => (tls(Tls::Wrapper)?, 465),
            Security::None => (Tls::None, 25),
        };
        let mut builder = AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous(s.host.clone())
            .port(s.port.unwrap_or(port))
            .tls(tls);
        if timeout.is_some() {
            builder = builder.timeout(timeout);
        }
        match (&s.user, &s.password) {
            (Some(u), Some(p)) => {
                builder = builder.credentials(Credentials::new(u.clone(), p.clone()))
            }
            (None, None) => {}
            (Some(_), None) => {
                return Err(Diagnostic::error("Give the \"password\" for \"user\".")
                    .at_path(at("password")));
            }
            (None, Some(_)) => {
                return Err(
                    Diagnostic::error("Give the \"user\" the password is for.").at_path(at("user"))
                );
            }
        }
        let list = |key: &str, all: &[String]| -> Result<Vec<Mailbox>, Diagnostic> {
            all.iter()
                .enumerate()
                .map(|(i, a)| mailbox(a, KeyPath::root().key(key).index(i)))
                .collect()
        };
        Ok(Self {
            transport: builder.build(),
            from: mailbox(&c.from, KeyPath::root().key("from"))?,
            to: [list("to", &c.to)?, list("cc", &c.cc)?, list("bcc", &c.bcc)?],
            reply_to: c
                .reply_to
                .as_deref()
                .map(|a| mailbox(a, KeyPath::root().key("reply_to")))
                .transpose()?,
            subject: c.subject.clone(),
            body: c.body.clone(),
            html: c.html,
        })
    }

    /// Builds the message with `files` (name as written, path) attached
    /// and sends it.
    ///
    /// # Errors
    /// A file can't be read, or the server can't be reached or refuses
    /// the login, the sender or the recipients.
    pub(super) async fn send(&self, files: &[(String, PathBuf)]) -> Result<(), Diagnostic> {
        let mut m = Message::builder()
            .from(self.from.clone())
            .subject(&self.subject)
            .date_now();
        for mb in &self.to[0] {
            m = m.to(mb.clone());
        }
        for mb in &self.to[1] {
            m = m.cc(mb.clone());
        }
        for mb in &self.to[2] {
            m = m.bcc(mb.clone());
        }
        if let Some(r) = &self.reply_to {
            m = m.reply_to(r.clone());
        }
        let text = if self.html {
            SinglePart::html(self.body.clone())
        } else {
            SinglePart::plain(self.body.clone())
        };
        let built = if files.is_empty() {
            m.singlepart(text)
        } else {
            let mut parts = MultiPart::mixed().singlepart(text);
            for (file, path) in files {
                let bytes = super::super::read_bytes(file, path).await?;
                let name = path
                    .file_name()
                    .map_or_else(|| file.clone(), |n| n.to_string_lossy().into_owned());
                let kind = ContentType::parse("application/octet-stream").expect("valid type");
                parts = parts.singlepart(Attachment::new(name).body(bytes, kind));
            }
            m.multipart(parts)
        };
        let message = built.map_err(|e| {
            Diagnostic::error("Could not put the mail together.").with_detail(e.to_string())
        })?;
        self.transport.send(message).await.map(drop).map_err(|e| {
            let summary = if e.is_permanent() || e.is_transient() {
                "The mail server refused the mail."
            } else {
                "Could not reach the mail server."
            };
            Diagnostic::error(summary).with_detail(e.to_string())
        })
    }
}

/// Parses mail address `text` (`Name <address>` or `address`).
///
/// # Errors
/// It isn't one address, pointed at `path`.
fn mailbox(text: &str, path: KeyPath) -> Result<Mailbox, Diagnostic> {
    text.parse()
        .map_err(|_| Diagnostic::error(format!("\"{text}\" isn't a mail address.")).at_path(path))
}
