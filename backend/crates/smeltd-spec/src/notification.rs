//! Notification files: `notifications/<name>.yaml`, a message sent when a
//! run ends the way the file asks for.
//!
//! ```yaml
//! on: [failed, cancelled]        # succeeded, failed, cancelled (default failed)
//! paths: [flows/nightly.workflow.yaml]   # only these runs (default every run)
//! schedules: [nightly]           # only runs these schedules started
//! channel:
//!   type: webhook
//!   url: ${secret:SLACK_HOOK}
//!   format: slack                # json (default), slack, teams or text
//!   headers: { Authorization: "Bearer ${secret:GATEWAY_TOKEN}" }
//!   body: { phone: "62811...", message: "${run.message}" }   # replaces format
//!   timeout: 10s
//! ```
//!
//! ```yaml
//! channel:
//!   type: email
//!   server: { host: smtp.example.com, user: ops, password: ${secret:SMTP_PASSWORD} }
//!   from: smeltd <ops@example.com>
//!   to: [team@example.com]
//!   subject: "${run.name} ${run.status}"   # optional
//! ```
//!
//! Texts may use `${run.*}` (see [`RUN_VARS`]) and `${secret:NAME}`. A
//! password is only ever a `${secret:NAME}` reference, so the file can be
//! committed. This module reads the file and checks what needs no server.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use smeltd_core::{Diagnostic, Diagnostics, KeyPath};
use utoipa::ToSchema;

use crate::timing::Span;
use crate::vars::{Piece, Ref, TemplateError, parse};

/// Folder of notification files in a project.
pub const DIR: &str = "notifications";

/// Values a notification's texts can use as `${run.<name>}`.
pub const RUN_VARS: [&str; 12] = [
    "run.id",
    "run.name",
    "run.kind",
    "run.status",
    "run.path",
    "run.schedule",
    "run.started",
    "run.finished",
    "run.duration_ms",
    "run.error",
    "run.message",
    "notification.name",
];

/// How a run ended, as a notification listens for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Event {
    /// Every step succeeded.
    Succeeded,
    /// A step failed, or the run couldn't run at all.
    Failed,
    /// The run was stopped.
    Cancelled,
}

impl Event {
    /// The event of a run that ended with `status` (`succeeded`, `failed`,
    /// `cancelled` or `error`); `None` for a run that hasn't ended.
    pub fn of_status(status: &str) -> Option<Self> {
        match status {
            "succeeded" => Some(Self::Succeeded),
            "failed" | "error" => Some(Self::Failed),
            "cancelled" => Some(Self::Cancelled),
            _ => None,
        }
    }
}

/// Shape of a webhook's JSON body when no `body` is given.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum WebhookFormat {
    /// `{ "event", "text", "run": {...} }`: every field of the run.
    #[default]
    Json,
    /// `{ "text": ... }`, read by Slack and most chat webhooks.
    Slack,
    /// A message holding an Adaptive Card, read by Teams workflows.
    Teams,
    /// The message as plain text.
    Text,
}

/// An HTTP POST to a URL.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct Webhook {
    /// Where to POST; may be `${secret:NAME}` (chat webhook URLs are keys).
    pub url: String,
    /// Body shape when `body` isn't given.
    #[serde(default, skip_serializing_if = "is_default")]
    pub format: WebhookFormat,
    /// Extra request headers; values may use `${secret:NAME}`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    /// JSON body to send instead of `format`, with `${run.*}` filled in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub body: Option<Value>,
    /// Longest the request may take (default 10s).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, example = "10s")]
    pub timeout: Option<Span>,
}

/// How an SMTP connection is secured.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum SmtpSecurity {
    /// Plain connection upgraded with `STARTTLS`; refused without it.
    #[default]
    Starttls,
    /// TLS from the first byte.
    Tls,
    /// No encryption.
    None,
}

/// How to reach and log in to the SMTP server.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SmtpSettings {
    /// Host name or address.
    pub host: String,
    /// Port; default 587 for `starttls`, 465 for `tls`, 25 for `none`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    /// How the connection is secured.
    #[serde(default, skip_serializing_if = "is_default")]
    pub security: SmtpSecurity,
    /// Login name; no login without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    /// Login password, always `${secret:NAME}`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
    /// Longest each step with the server may take (default 60s).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, example = "30s")]
    pub timeout: Option<Span>,
}

/// An email.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct Email {
    /// SMTP server to send through.
    pub server: SmtpSettings,
    /// Sender, `Name <address>` or `address`.
    pub from: String,
    /// Recipients.
    pub to: Vec<String>,
    /// Subject line (default `[smeltd] <name> <status>`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    /// Message text (default a summary of the run).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
}

/// Where a notification goes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Channel {
    /// An HTTP POST: Slack, Teams, a WhatsApp gateway or any other service.
    Webhook(Webhook),
    /// An email through an SMTP server.
    Email(Email),
}

/// One notification file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct Notification {
    /// Run endings it is sent for (default `[failed]`).
    #[serde(default = "on_failure", skip_serializing_if = "is_on_failure")]
    pub on: Vec<Event>,
    /// Only runs of these project files; empty = every run.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub paths: Vec<String>,
    /// Only runs these schedules started; empty = any run.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schedules: Vec<String>,
    /// Whether it is sent; a disabled notification is kept but quiet.
    #[serde(default = "yes", skip_serializing_if = "is_true")]
    #[schema(default = true)]
    pub enabled: bool,
    /// Where it goes.
    pub channel: Channel,
}

impl Notification {
    /// Whether a run of `path` started by `schedule` that ended with
    /// `event` is one this notification is sent for.
    pub fn wants(&self, event: Event, path: Option<&str>, schedule: Option<&str>) -> bool {
        let listed = |list: &[String], v: Option<&str>| {
            list.is_empty() || v.is_some_and(|v| list.iter().any(|x| x == v))
        };
        self.enabled
            && self.on.contains(&event)
            && listed(&self.paths, path)
            && listed(&self.schedules, schedule)
    }
}

/// Default of [`Notification::on`].
fn on_failure() -> Vec<Event> {
    vec![Event::Failed]
}

/// Leaves `on: [failed]` out of written files.
fn is_on_failure(v: &[Event]) -> bool {
    v == [Event::Failed]
}

/// Default of [`Notification::enabled`].
const fn yes() -> bool {
    true
}

/// Leaves `enabled: true` out of written files.
#[allow(clippy::trivially_copy_pass_by_ref)] // serde passes a reference
const fn is_true(b: &bool) -> bool {
    *b
}

/// Leaves default choices out of written files.
fn is_default<T: Default + PartialEq>(v: &T) -> bool {
    *v == T::default()
}

/// The problem of text `s` at `at` as a template: unclosed or bad
/// references, and `${NAME}` other than [`RUN_VARS`].
fn check_text(s: &str, at: &KeyPath, out: &mut Diagnostics) {
    match parse(s) {
        Err(e) => {
            let why = match e {
                TemplateError::Unclosed => "a \"${\" has no closing \"}\"".to_owned(),
                TemplateError::BadName(n) => format!("\"${{{n}}}\" isn't a valid reference"),
            };
            let d = Diagnostic::error(format!("\"{s}\" can't be filled in: {why}."));
            out.push(d.at_path(at.clone()));
        }
        Ok(pieces) => {
            for p in pieces {
                if let Piece::Ref(Ref::Var(n)) = p
                    && !RUN_VARS.contains(&n)
                {
                    let d = Diagnostic::error(format!(
                        "\"${{{n}}}\" isn't known here. Use ${{secret:NAME}} or one of: {}.",
                        RUN_VARS.join(", ")
                    ));
                    out.push(d.at_path(at.clone()));
                }
            }
        }
    }
}

/// [`check_text`] on every string inside `v`.
fn check_value(v: &Value, at: &KeyPath, out: &mut Diagnostics) {
    match v {
        Value::String(s) => check_text(s, at, out),
        Value::Array(items) => {
            for (i, x) in items.iter().enumerate() {
                check_value(x, &at.clone().index(i), out);
            }
        }
        Value::Object(map) => {
            for (k, x) in map {
                check_value(x, &at.clone().key(k), out);
            }
        }
        _ => {}
    }
}

/// Whether `s` is exactly one `${secret:NAME}` reference.
pub fn is_secret_ref(s: &str) -> bool {
    matches!(parse(s).as_deref(), Ok([Piece::Ref(Ref::Secret(_))]))
}

/// Pushes an error at `at` when `s` is blank.
fn need(s: &str, what: &str, at: KeyPath, out: &mut Diagnostics) {
    if s.trim().is_empty() {
        out.push(Diagnostic::error(format!("Give {what}.")).at_path(at));
    }
}

/// Rules of a webhook channel, below `at`.
fn check_webhook(w: &Webhook, at: &KeyPath, out: &mut Diagnostics) {
    let url = w.url.trim();
    let has_ref = url.contains("${");
    if url.is_empty() {
        let d = Diagnostic::error("Give the webhook \"url\".");
        out.push(d.at_path(at.clone().key("url")));
    } else if !has_ref && !(url.starts_with("https://") || url.starts_with("http://")) {
        let d = Diagnostic::error(format!(
            "\"{url}\" isn't a web address. Start it with https:// (or http://), or use ${{secret:NAME}}."
        ));
        out.push(d.at_path(at.clone().key("url")));
    } else {
        check_text(url, &at.clone().key("url"), out);
    }
    for (name, v) in &w.headers {
        let here = at.clone().key("headers").key(name);
        if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
            let d = Diagnostic::error(format!(
                "\"{name}\" can't name a header. Use letters, digits and \"-\"."
            ));
            out.push(d.at_path(here.clone()));
        }
        check_text(v, &here, out);
    }
    if let Some(b) = &w.body {
        check_value(b, &at.clone().key("body"), out);
    }
    if w.timeout.is_some_and(|t| t.0.is_zero()) {
        let d = Diagnostic::error("\"timeout\" must be longer than 0.");
        out.push(d.at_path(at.clone().key("timeout")));
    }
}

/// Rules of an email channel, below `at`.
fn check_email(e: &Email, at: &KeyPath, out: &mut Diagnostics) {
    let server = at.clone().key("server");
    need(
        &e.server.host,
        "the SMTP \"host\"",
        server.clone().key("host"),
        out,
    );
    if e.server.port == Some(0) {
        let d = Diagnostic::error("\"port\" can't be 0.");
        out.push(d.at_path(server.clone().key("port")));
    }
    match (&e.server.user, &e.server.password) {
        (None, Some(_)) => {
            let d = Diagnostic::error("A \"password\" needs a \"user\".");
            out.push(d.at_path(server.clone().key("user")));
        }
        (_, Some(p)) if !is_secret_ref(p) => {
            let d = Diagnostic::error(
                "Write the password as ${secret:NAME} and keep its value in the secret store.",
            );
            out.push(d.at_path(server.clone().key("password")));
        }
        _ => {}
    }
    if e.server.timeout.is_some_and(|t| t.0.is_zero()) {
        let d = Diagnostic::error("\"timeout\" must be longer than 0.");
        out.push(d.at_path(server.key("timeout")));
    }
    need(&e.from, "a sender in \"from\"", at.clone().key("from"), out);
    if e.to.iter().all(|t| t.trim().is_empty()) {
        let d = Diagnostic::error("Give at least one recipient in \"to\".");
        out.push(d.at_path(at.clone().key("to")));
    }
    for (key, text) in [("subject", &e.subject), ("body", &e.body)] {
        if let Some(t) = text {
            check_text(t, &at.clone().key(key), out);
        }
    }
}

/// Rules [`parse_notification_file`] checks beyond the shape: at least one
/// event, filled channel keys, known references, a secret password and
/// project paths of pipelines or workflows.
pub fn check_notification(n: &Notification) -> Diagnostics {
    let mut out = Diagnostics::new();
    let root = KeyPath::root();
    if n.on.is_empty() {
        let d = Diagnostic::error("Give at least one of succeeded, failed or cancelled in \"on\".");
        out.push(d.at_path(root.clone().key("on")));
    }
    for (i, p) in n.paths.iter().enumerate() {
        if !(p.ends_with(".pipeline.yaml") || p.ends_with(".workflow.yaml")) {
            let d = Diagnostic::error(format!(
                "\"{p}\" isn't a pipeline or workflow. Give the project path of a *.pipeline.yaml or *.workflow.yaml file."
            ));
            out.push(d.at_path(root.clone().key("paths").index(i)));
        }
    }
    for (i, s) in n.schedules.iter().enumerate() {
        if !crate::connection::is_connection_name(s) {
            let d = Diagnostic::error(format!("\"{s}\" can't name a schedule."));
            out.push(d.at_path(root.clone().key("schedules").index(i)));
        }
    }
    let at = root.key("channel");
    match &n.channel {
        Channel::Webhook(w) => check_webhook(w, &at, &mut out),
        Channel::Email(e) => check_email(e, &at, &mut out),
    }
    out
}

/// Reads a notification file. Every problem is reported with its line.
///
/// # Errors
/// Bad YAML, an empty file, unknown keys, wrong types, or a broken rule
/// (see [`check_notification`]).
pub fn parse_notification_file(src: &str) -> Result<Notification, Diagnostics> {
    let Some(n) = crate::document::read_document::<Notification>(src)? else {
        let d = Diagnostic::error("A notification file needs at least a \"channel\".");
        return Err(Diagnostics::from(d));
    };
    let mut problems = check_notification(&n);
    if problems.is_empty() {
        Ok(n)
    } else {
        crate::source::fill_locations(src, &mut problems);
        Err(problems)
    }
}

#[cfg(test)]
mod tests;
