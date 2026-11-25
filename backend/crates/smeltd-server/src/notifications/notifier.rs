//! Sending notifications: when a run ends, every notification file that
//! wants it is filled in and sent, off the run's task, and the outcome is
//! kept (see [`super::state`]).

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use smeltd_engine::secrets::{Secrets, StoreLocation};
use smeltd_engine::tasks::{MailConfig, Security, SmtpServer, send_mail};
use smeltd_spec::notification::{Channel, Email, Notification, SmtpSecurity, Webhook};
use tokio_util::task::TaskTracker;

use super::render::{Facts, Filler};
use super::state::{Deliveries, LastSent};
use crate::files::Files;
use crate::runs::Detail;

/// Longest a webhook may take when its file doesn't say.
pub const WEBHOOK_TIMEOUT: Duration = Duration::from_secs(10);

/// Sends the notifications of one project.
#[derive(Debug)]
pub struct Notifier {
    /// Project folder (for the delivery states).
    project: PathBuf,
    /// The project's files (for the notification files).
    files: Arc<Files>,
    /// Secret store `${secret:NAME}` reads, opened per send so new secrets
    /// apply without a restart.
    secrets: StoreLocation,
    /// Sends still going, so shutdown can wait for them.
    tasks: TaskTracker,
}

impl Notifier {
    /// A notifier for the project in `project`.
    pub fn new(project: PathBuf, files: Arc<Files>, secrets: StoreLocation) -> Arc<Self> {
        Arc::new(Self {
            project,
            files,
            secrets,
            tasks: TaskTracker::new(),
        })
    }

    /// What [`crate::runs::Runs::with_on_finish`] calls: starts sending
    /// for the run `d` on its own task, so the run never waits for it.
    pub fn hook(self: &Arc<Self>) -> crate::runs::OnFinish {
        let me = Arc::clone(self);
        Arc::new(move |d: &Detail| {
            if let Some(facts) = Facts::of(d) {
                let me2 = Arc::clone(&me);
                me.tasks.spawn(async move { me2.notify(&facts).await });
            }
        })
    }

    /// Waits until every send started has ended; for shutdown.
    pub async fn wait(&self) {
        self.tasks.close();
        self.tasks.wait().await;
    }

    /// Sends every notification that wants the run of `facts` and keeps
    /// each outcome. A file that can't be read is skipped (the API shows
    /// its problems).
    pub async fn notify(&self, facts: &Facts) {
        let names = match super::names(&self.files).await {
            Ok(n) => n,
            Err(e) => {
                tracing::warn!(error = %e.message, "can't list the notifications");
                return;
            }
        };
        for name in names {
            let Ok(Some(n)) = super::read(&self.files, &name).await else {
                continue;
            };
            if !n.wants(
                facts.event,
                facts.path.as_deref(),
                facts.schedule.as_deref(),
            ) {
                continue;
            }
            let outcome = self.send(&n, &name, facts).await;
            if let Err(e) = &outcome {
                tracing::warn!(notification = %name, error = %e, "notification not sent");
            }
            let state = last_sent(facts, outcome);
            if let Err(e) = Deliveries::new(&self.project).write(&name, &state) {
                tracing::warn!(notification = %name, error = %e, "can't store what was sent");
            }
        }
    }

    /// Sends `n` (named `name`) about `facts` now.
    ///
    /// # Errors
    /// The secret store can't be opened, or see [`deliver`].
    pub async fn send(&self, n: &Notification, name: &str, facts: &Facts) -> Result<(), String> {
        let secrets = Secrets::for_run(std::env::vars(), &self.secrets)
            .map_err(|e| format!("Can't open the secret store: {e}"))?;
        deliver(n, name, facts, &secrets).await
    }
}

/// The state kept after sending about `facts` with `outcome`.
pub fn last_sent(facts: &Facts, outcome: Result<(), String>) -> LastSent {
    let event = serde_json::to_value(facts.event)
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned));
    LastSent {
        sent_at: Some(chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)),
        run_id: facts.vars.get("run.id").cloned(),
        event,
        ok: Some(outcome.is_ok()),
        error: outcome.err(),
    }
}

/// Fills in and sends `n` (named `name`) about `facts`, reading
/// `${secret:NAME}` from `secrets`.
///
/// # Errors
/// A reference can't be filled in, or the service or mail server can't be
/// reached or refuses it; secret values in the message read `***`.
pub async fn deliver(
    n: &Notification,
    name: &str,
    facts: &Facts,
    secrets: &Secrets,
) -> Result<(), String> {
    let mut f = Filler::new(facts, name, secrets);
    let sent = match &n.channel {
        Channel::Webhook(w) => webhook(w, &mut f).await,
        Channel::Email(e) => email(e, &mut f).await,
    };
    sent.map_err(|e| f.hide(&e))
}

/// Posts the webhook `w`.
async fn webhook(w: &Webhook, f: &mut Filler<'_>) -> Result<(), String> {
    let url = f.fill(&w.url)?;
    let headers = w
        .headers
        .iter()
        .map(|(k, v)| Ok((k.clone(), f.fill(v)?)))
        .collect::<Result<Vec<_>, String>>()?;
    let (kind, body) = match &w.body {
        Some(b) => ("application/json", f.fill_value(b)?.to_string()),
        None => f.webhook_body(w.format),
    };
    let timeout = w.timeout.map_or(WEBHOOK_TIMEOUT, |t| t.0);
    let posted = tokio::task::spawn_blocking(move || {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(timeout))
            .build()
            .into();
        let mut req = agent.post(url.as_str()).content_type(kind);
        for (k, v) in &headers {
            req = req.header(k.as_str(), v.as_str());
        }
        req.send(body.as_str()).map(drop)
    })
    .await
    .map_err(|e| format!("The webhook send stopped: {e}"))?;
    posted.map_err(|e| match e {
        ureq::Error::StatusCode(code) => format!("The webhook answered HTTP {code}."),
        other => format!("Could not reach the webhook: {other}"),
    })
}

/// Sends the mail `e`.
async fn email(e: &Email, f: &mut Filler<'_>) -> Result<(), String> {
    let s = &e.server;
    let opt = |f: &mut Filler<'_>, v: &Option<String>| v.as_deref().map(|t| f.fill(t)).transpose();
    let subject = match &e.subject {
        Some(t) => f.fill(t)?,
        None => f.subject(),
    };
    let body = match &e.body {
        Some(t) => f.fill(t)?,
        None => f.body(),
    };
    let c = MailConfig {
        server: SmtpServer {
            host: f.fill(&s.host)?,
            port: s.port,
            security: match s.security {
                SmtpSecurity::Starttls => Security::Starttls,
                SmtpSecurity::Tls => Security::Tls,
                SmtpSecurity::None => Security::None,
            },
            user: opt(f, &s.user)?,
            password: opt(f, &s.password)?,
            timeout: s.timeout.map(|t| t.0.as_secs_f64()),
        },
        from: f.fill(&e.from)?,
        to: e.to.iter().map(|t| f.fill(t)).collect::<Result<_, _>>()?,
        cc: Vec::new(),
        bcc: Vec::new(),
        reply_to: None,
        subject,
        body,
        html: false,
        attachments: Vec::new(),
        attach_previous_files: false,
    };
    send_mail(&c).await.map_err(|d| match d.detail {
        Some(detail) => format!("{} {detail}", d.summary),
        None => d.summary,
    })
}
