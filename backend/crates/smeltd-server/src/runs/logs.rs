//! Log lines of a run for its watchers: a `tracing` layer that sends every
//! event written inside a `run` span to that run's [`Live`].
//!
//! The binary installs [`layer`] next to its own log output; runs register
//! while they go. Without the layer, watchers get no `log` events and
//! everything else still works.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, PoisonError, RwLock};

use serde_json::{Map, Value};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::Context;
use tracing_subscriber::registry::LookupSpan;

use super::live::{Live, LogLine};

/// Runs whose log lines are wanted, by run id.
static RUNS: LazyLock<RwLock<HashMap<String, Arc<Live>>>> = LazyLock::new(RwLock::default);

/// Sends log lines of run `id` to `live` until the returned guard drops.
pub fn register(id: &str, live: &Arc<Live>) -> Registered {
    let mut runs = RUNS.write().unwrap_or_else(PoisonError::into_inner);
    runs.insert(id.to_owned(), Arc::clone(live));
    Registered(id.to_owned())
}

/// Stops sending a run's log lines when dropped.
#[derive(Debug)]
pub struct Registered(String);

impl Drop for Registered {
    /// Unregisters the run.
    fn drop(&mut self) {
        let mut runs = RUNS.write().unwrap_or_else(PoisonError::into_inner);
        runs.remove(&self.0);
    }
}

/// The layer to install in the process's subscriber.
pub fn layer() -> RunLogs {
    RunLogs
}

/// The `tracing` layer; see the module docs.
#[derive(Debug, Clone, Copy)]
pub struct RunLogs;

/// Run id kept on a `run` span.
struct RunId(String);
/// Step id kept on a `node` or `task` span.
struct StepId(String);

/// Reads one field of a span or event as a string.
struct FieldText<'a> {
    /// Field wanted.
    name: &'a str,
    /// Its value, once seen.
    value: Option<String>,
}

impl Visit for FieldText<'_> {
    /// Keeps the wanted field's value.
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == self.name {
            self.value = Some(format!("{value:?}"));
        }
    }

    /// Keeps the wanted field's value, without the quotes `Debug` adds.
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == self.name {
            self.value = Some(value.to_owned());
        }
    }
}

/// `field` of `attrs`, as a string.
fn field(attrs: &Attributes<'_>, name: &str) -> Option<String> {
    let mut v = FieldText { name, value: None };
    attrs.record(&mut v);
    v.value
}

/// Collects an event's message and other fields as JSON.
#[derive(Default)]
struct Fields {
    /// The `message` field.
    message: String,
    /// Every other field.
    rest: Map<String, Value>,
}

impl Fields {
    /// Stores `value` under the field's name, or as the message.
    fn put(&mut self, field: &Field, value: Value) {
        if field.name() == "message" {
            self.message = match value {
                Value::String(s) => s,
                other => other.to_string(),
            };
        } else {
            self.rest.insert(field.name().to_owned(), value);
        }
    }
}

impl Visit for Fields {
    /// Any value, as its `Debug` text.
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.put(field, Value::String(format!("{value:?}")));
    }

    /// Strings as is.
    fn record_str(&mut self, field: &Field, value: &str) {
        self.put(field, Value::String(value.to_owned()));
    }

    /// Integers as numbers.
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.put(field, Value::from(value));
    }

    /// Integers as numbers.
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.put(field, Value::from(value));
    }

    /// Numbers as numbers (`null` when not finite).
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.put(field, Value::from(value));
    }

    /// Booleans as booleans.
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.put(field, Value::Bool(value));
    }
}

/// Upper-case name of `level`.
fn level_name(level: Level) -> &'static str {
    match level {
        Level::ERROR => "ERROR",
        Level::WARN => "WARN",
        Level::INFO => "INFO",
        Level::DEBUG => "DEBUG",
        Level::TRACE => "TRACE",
    }
}

impl<S> Layer<S> for RunLogs
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    /// Remembers the run id of `run` spans and the step id of step spans.
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else { return };
        match attrs.metadata().name() {
            "run" => {
                if let Some(run) = field(attrs, "run_id") {
                    span.extensions_mut().insert(RunId(run));
                }
            }
            "node" | "task" => {
                if let Some(step) = field(attrs, "step") {
                    span.extensions_mut().insert(StepId(step));
                }
            }
            _ => {}
        }
    }

    /// Sends the event to its run, when that run is registered. The
    /// outermost `run` span wins, so lines of a child pipeline go to the
    /// run that started it.
    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let Some(scope) = ctx.event_scope(event) else {
            return;
        };
        let (mut run, mut step) = (None, None);
        for span in scope {
            let ext = span.extensions();
            if let Some(RunId(r)) = ext.get::<RunId>() {
                run = Some(r.clone());
            }
            if step.is_none() {
                step = ext.get::<StepId>().map(|StepId(s)| s.clone());
            }
        }
        let Some(run) = run else { return };
        let live = {
            let runs = RUNS.read().unwrap_or_else(PoisonError::into_inner);
            match runs.get(&run) {
                Some(live) => Arc::clone(live),
                None => return,
            }
        };
        let mut fields = Fields::default();
        event.record(&mut fields);
        live.log(&LogLine {
            time: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            level: level_name(*event.metadata().level()),
            step,
            message: fields.message,
            fields: fields.rest,
        });
    }
}
