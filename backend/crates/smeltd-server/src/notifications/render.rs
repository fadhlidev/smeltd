//! What a notification says: the facts of a finished run as `${run.*}`
//! values, texts with those and `${secret:NAME}` filled in, and the
//! default message, subject and webhook bodies.

use std::collections::BTreeMap;

use serde_json::{Value, json};
use smeltd_engine::secrets::Secrets;
use smeltd_spec::notification::{Event, WebhookFormat};
use smeltd_spec::vars::{Piece, Ref, parse};

use crate::runs::Detail;

/// A finished run as a notification sees it.
#[derive(Debug, Clone, PartialEq)]
pub struct Facts {
    /// How it ended.
    pub event: Event,
    /// Project file it ran; `None` for an inline definition.
    pub path: Option<String>,
    /// Schedule that started it.
    pub schedule: Option<String>,
    /// Values of `${run.*}` (and `notification.name` once sent), by name.
    pub vars: BTreeMap<&'static str, String>,
}

impl Facts {
    /// The facts of the finished run `d`; `None` while it hasn't ended.
    pub fn of(d: &Detail) -> Option<Self> {
        let s = &d.summary;
        let event = Event::of_status(&s.status)?;
        let opt = |v: &Option<String>| v.clone().unwrap_or_default();
        let mut vars = BTreeMap::from([
            ("run.id", s.run_id.clone()),
            ("run.name", s.name.clone()),
            ("run.kind", s.kind.clone()),
            ("run.status", s.status.clone()),
            ("run.path", opt(&s.path)),
            ("run.schedule", opt(&s.schedule)),
            ("run.started", s.started_at.clone()),
            ("run.finished", opt(&s.finished_at)),
            (
                "run.duration_ms",
                s.duration_ms.map(|ms| ms.to_string()).unwrap_or_default(),
            ),
            ("run.error", opt(&d.error)),
        ]);
        vars.insert("run.message", message(&vars));
        Some(Self {
            event,
            path: s.path.clone(),
            schedule: s.schedule.clone(),
            vars,
        })
    }

    /// Made-up facts of a run that ended with `event`, for a test send.
    pub fn sample(event: Event) -> Self {
        let status = match event {
            Event::Succeeded => "succeeded",
            Event::Failed => "failed",
            Event::Cancelled => "cancelled",
        };
        let error = if event == Event::Failed {
            "This is a test notification: nothing failed."
        } else {
            ""
        };
        let mut vars = BTreeMap::from([
            ("run.id", "test".to_owned()),
            ("run.name", "test".to_owned()),
            ("run.kind", "pipeline".to_owned()),
            ("run.status", status.to_owned()),
            ("run.path", String::new()),
            ("run.schedule", String::new()),
            ("run.started", String::new()),
            ("run.finished", String::new()),
            ("run.duration_ms", "0".to_owned()),
            ("run.error", error.to_owned()),
        ]);
        vars.insert("run.message", message(&vars));
        Self {
            event,
            path: None,
            schedule: None,
            vars,
        }
    }

    /// Value of `${name}`; empty when unknown.
    fn var(&self, name: &str) -> &str {
        self.vars.get(name).map_or("", String::as_str)
    }
}

/// One line saying how the run in `vars` ended, e.g. `pipeline "load"
/// (flows/load.pipeline.yaml) failed in 2.5s: no such table. Run 0190...`.
fn message(vars: &BTreeMap<&'static str, String>) -> String {
    let get = |k: &str| vars.get(k).map_or("", String::as_str);
    let mut out = format!("{} \"{}\"", get("run.kind"), get("run.name"));
    if !get("run.path").is_empty() {
        out.push_str(&format!(" ({})", get("run.path")));
    }
    if !get("run.schedule").is_empty() {
        out.push_str(&format!(" started by schedule {}", get("run.schedule")));
    }
    out.push_str(&format!(" {}", get("run.status")));
    if let Ok(ms) = get("run.duration_ms").parse::<u64>() {
        #[allow(clippy::cast_precision_loss)] // a run never lasts 2^52 ms
        let secs = ms as f64 / 1000.0;
        out.push_str(&format!(" in {secs}s"));
    }
    if !get("run.error").is_empty() {
        out.push_str(&format!(": {}", get("run.error")));
    }
    out.push_str(&format!(". Run {}.", get("run.id")));
    out
}

/// Fills references in a notification's texts and remembers the secret
/// values it used, so errors can hide them.
pub struct Filler<'a> {
    /// The run.
    facts: &'a Facts,
    /// Name of the notification, `${notification.name}`.
    name: &'a str,
    /// Where `${secret:NAME}` values come from.
    secrets: &'a Secrets,
    /// Secret values filled in so far.
    used: Vec<String>,
}

impl<'a> Filler<'a> {
    /// A filler for notification `name` about `facts`.
    pub fn new(facts: &'a Facts, name: &'a str, secrets: &'a Secrets) -> Self {
        Self {
            facts,
            name,
            secrets,
            used: Vec::new(),
        }
    }

    /// `text` with every `${run.*}`, `${notification.name}` and
    /// `${secret:NAME}` replaced.
    ///
    /// # Errors
    /// A secret isn't set or can't be read, or the text is broken.
    pub fn fill(&mut self, text: &str) -> Result<String, String> {
        let pieces = parse(text).map_err(|e| format!("\"{text}\" can't be filled in: {e:?}"))?;
        let mut out = String::with_capacity(text.len());
        for p in pieces {
            match p {
                Piece::Text(t) => out.push_str(t),
                Piece::Ref(Ref::Var("notification.name")) => out.push_str(self.name),
                Piece::Ref(Ref::Var(n)) => out.push_str(self.facts.var(n)),
                Piece::Ref(Ref::Secret(n)) => match self.secrets.get(n) {
                    Ok(Some(v)) => {
                        out.push_str(&v);
                        if !v.is_empty() {
                            self.used.push(v);
                        }
                    }
                    Ok(None) => return Err(format!("The secret \"{n}\" isn't set.")),
                    Err(e) => return Err(format!("The secret \"{n}\" can't be read: {e}")),
                },
            }
        }
        Ok(out)
    }

    /// [`Filler::fill`] on every string inside `v`.
    ///
    /// # Errors
    /// See [`Filler::fill`].
    pub fn fill_value(&mut self, v: &Value) -> Result<Value, String> {
        Ok(match v {
            Value::String(s) => Value::String(self.fill(s)?),
            Value::Array(items) => Value::Array(
                items
                    .iter()
                    .map(|x| self.fill_value(x))
                    .collect::<Result<_, _>>()?,
            ),
            Value::Object(map) => Value::Object(
                map.iter()
                    .map(|(k, x)| Ok((k.clone(), self.fill_value(x)?)))
                    .collect::<Result<_, String>>()?,
            ),
            other => other.clone(),
        })
    }

    /// `text` with every secret value filled in so far shown as `***`.
    pub fn hide(&self, text: &str) -> String {
        self.used
            .iter()
            .fold(text.to_owned(), |t, s| t.replace(s.as_str(), "***"))
    }

    /// The run's one-line message.
    pub fn message(&self) -> &str {
        self.facts.var("run.message")
    }

    /// Default subject of a mail: `[smeltd] <name> <status>`.
    pub fn subject(&self) -> String {
        format!(
            "[smeltd] {} {}",
            self.facts.var("run.name"),
            self.facts.var("run.status")
        )
    }

    /// Default text of a mail: the message and the run's times.
    pub fn body(&self) -> String {
        let mut out = format!("{}\n", self.message());
        for (label, key) in [("Started", "run.started"), ("Finished", "run.finished")] {
            let v = self.facts.var(key);
            if !v.is_empty() {
                out.push_str(&format!("{label}: {v}\n"));
            }
        }
        out
    }

    /// Content type and text of a webhook body of `format`.
    pub fn webhook_body(&self, format: WebhookFormat) -> (&'static str, String) {
        let text = self.message();
        let json = |v: Value| ("application/json", v.to_string());
        match format {
            WebhookFormat::Text => ("text/plain; charset=utf-8", text.to_owned()),
            WebhookFormat::Slack => json(json!({ "text": text })),
            WebhookFormat::Teams => json(json!({
                "type": "message",
                "attachments": [{
                    "contentType": "application/vnd.microsoft.card.adaptive",
                    "content": {
                        "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
                        "type": "AdaptiveCard",
                        "version": "1.4",
                        "body": [{ "type": "TextBlock", "text": text, "wrap": true }],
                    },
                }],
            })),
            WebhookFormat::Json => {
                let run: serde_json::Map<String, Value> = self
                    .facts
                    .vars
                    .iter()
                    .filter_map(|(k, v)| Some((k.strip_prefix("run.")?.to_owned(), json!(v))))
                    .collect();
                json(json!({
                    "event": self.facts.event,
                    "notification": self.name,
                    "text": text,
                    "run": run,
                }))
            }
        }
    }
}
