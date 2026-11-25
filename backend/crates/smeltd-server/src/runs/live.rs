//! What a run's watchers see: step starts and ends, periodic record
//! counters, log lines and the end, as JSON events over a broadcast
//! channel. Someone who connects late first gets the state so far.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use serde::{Deserialize, Serialize};
use smeltd_engine::StepReport;
use smeltd_engine::debug::Pause;
use smeltd_engine::observe::Observer;
use smeltd_engine::pipeline::Stats;
use smeltd_engine::report::throughput;
use tokio::sync::broadcast;

use super::history::LogFile;
use super::pause::Paused;
use super::view::Detail;

/// Log lines kept per run for watchers who connect late.
pub const LOG_KEEP: usize = 1000;
/// Events a slow watcher may fall behind before it misses some.
const CHANNEL: usize = 1024;

/// One event, sent as a JSON text message with a `type` field.
#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event<'a> {
    /// A step started (a workflow task: one firing of it).
    StepStarted {
        /// Step id.
        id: &'a str,
    },
    /// A step ended; same shape as a step of the run report.
    StepFinished {
        /// What it did.
        step: &'a StepReport,
    },
    /// Record counters of every pipeline node so far, about once a second.
    Metrics {
        /// One entry per node, in file order.
        nodes: &'a [NodeMetrics],
    },
    /// A log line written by the run.
    Log(&'a LogLine),
    /// A breakpoint holds the run; it waits for `POST /runs/{id}/resume`.
    Paused(&'a Paused),
    /// The run goes on after a pause.
    Resumed,
    /// The watcher was too slow and missed `missed` events.
    Lagged {
        /// How many.
        missed: u64,
    },
    /// The run ended; same shape as `GET /runs/{id}`. Last event.
    Done(&'a Detail),
}

impl Event<'_> {
    /// The JSON text of the event.
    pub fn text(&self) -> Arc<str> {
        // Every field serializes; a failure would be a bug in this file.
        serde_json::to_string(self)
            .unwrap_or_else(|e| format!("{{\"type\":\"error\",\"detail\":\"{e}\"}}"))
            .into()
    }
}

/// Live counters of one pipeline node.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct NodeMetrics {
    /// Node id.
    pub id: String,
    /// Records received so far.
    pub records_in: u64,
    /// Records sent so far.
    pub records_out: u64,
    /// Records rejected so far.
    pub records_error: u64,
    /// Records per second since the previous metrics event.
    pub records_per_sec: f64,
}

/// One log line of a run.
#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct LogLine {
    /// When it was written, RFC 3339 UTC.
    pub time: String,
    /// `ERROR`, `WARN`, `INFO`, `DEBUG` or `TRACE`.
    pub level: &'static str,
    /// Step that wrote it, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub step: Option<String>,
    /// The message.
    pub message: String,
    /// Other fields of the line.
    #[serde(skip_serializing_if = "serde_json::Map::is_empty")]
    #[schema(value_type = Object)]
    pub fields: serde_json::Map<String, serde_json::Value>,
}

/// A [`LogLine`] as read back from a worker: the level is any text.
#[derive(Deserialize)]
struct LineWire {
    /// See [`LogLine::time`].
    time: String,
    /// See [`LogLine::level`].
    level: String,
    /// See [`LogLine::step`].
    #[serde(default)]
    step: Option<String>,
    /// See [`LogLine::message`].
    message: String,
    /// See [`LogLine::fields`].
    #[serde(default)]
    fields: serde_json::Map<String, serde_json::Value>,
}

impl From<LineWire> for LogLine {
    /// Same line; an unknown level reads as `INFO`.
    fn from(w: LineWire) -> Self {
        let level = match w.level.as_str() {
            "ERROR" => "ERROR",
            "WARN" => "WARN",
            "DEBUG" => "DEBUG",
            "TRACE" => "TRACE",
            _ => "INFO",
        };
        Self {
            time: w.time,
            level,
            step: w.step,
            message: w.message,
            fields: w.fields,
        }
    }
}

/// State a late watcher is caught up with, plus counters for metrics.
#[derive(Default)]
struct State {
    /// Steps by first start: `None` while running, the report once ended.
    steps: Vec<(String, Option<StepReport>)>,
    /// Latest log lines (JSON events), at most [`LOG_KEEP`].
    logs: VecDeque<Arc<str>>,
    /// The `done` event, once the run ended.
    done: Option<Arc<str>>,
    /// The `paused` event while a breakpoint holds the run.
    paused: Option<(Arc<str>, Paused)>,
    /// Live counters of pipeline nodes.
    counters: Vec<(String, Arc<Stats>)>,
    /// Counter totals (in + out + error, per node) at the previous metrics
    /// event and when it was.
    last: Option<(Instant, Vec<[u64; 3]>)>,
    /// Where log lines are stored, when the run is kept in the history.
    log_file: Option<LogFile>,
}

/// The events of one run.
pub struct Live {
    /// Catch-up state; also serializes sending, so a watcher never sees an
    /// event twice or misses one between catching up and following.
    state: Mutex<State>,
    /// Live events.
    tx: broadcast::Sender<Arc<str>>,
}

impl std::fmt::Debug for Live {
    /// Shows only how many are watching.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Live")
            .field("watchers", &self.tx.receiver_count())
            .finish_non_exhaustive()
    }
}

impl Default for Live {
    /// No events yet.
    fn default() -> Self {
        Self {
            state: Mutex::default(),
            tx: broadcast::channel(CHANNEL).0,
        }
    }
}

/// What a new watcher gets: events so far, then the live ones.
pub struct Watch {
    /// Step and log events so far, then `done` if the run ended.
    pub backlog: Vec<Arc<str>>,
    /// Events from now on; `None` when the run already ended.
    pub live: Option<broadcast::Receiver<Arc<str>>>,
}

impl Live {
    /// Locks the state; a panic while holding it leaves it usable.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Sends `text` to every watcher; nobody watching is fine.
    fn send(&self, text: Arc<str>) {
        let _ = self.tx.send(text);
    }

    /// Catches a new watcher up and subscribes it.
    pub fn watch(&self) -> Watch {
        let st = self.lock();
        let mut backlog = Vec::with_capacity(st.steps.len() + st.logs.len() + 1);
        for (id, report) in &st.steps {
            backlog.push(match report {
                None => Event::StepStarted { id }.text(),
                Some(step) => Event::StepFinished { step }.text(),
            });
        }
        backlog.extend(st.logs.iter().cloned());
        if let Some((text, _)) = &st.paused {
            backlog.push(Arc::clone(text));
        }
        let live = match &st.done {
            Some(done) => {
                backlog.push(Arc::clone(done));
                None
            }
            None => Some(self.tx.subscribe()),
        };
        Watch { backlog, live }
    }

    /// Stores every following log line in `file` too, until the run ends.
    pub fn store_logs(&self, file: LogFile) {
        self.lock().log_file = Some(file);
    }

    /// Adds a log line.
    pub fn log(&self, line: &LogLine) {
        let text = Event::Log(line).text();
        let mut st = self.lock();
        if let Some(f) = st.log_file.as_mut() {
            f.write(&serde_json::to_string(line).unwrap_or_default());
        }
        if st.logs.len() == LOG_KEEP {
            st.logs.pop_front();
        }
        st.logs.push_back(Arc::clone(&text));
        self.send(text);
    }

    /// Sends the counters of every pipeline node now; nothing for
    /// workflows or before the nodes started.
    pub fn metrics(&self) {
        let mut st = self.lock();
        if st.counters.is_empty() {
            return;
        }
        let now = Instant::now();
        let totals: Vec<[u64; 3]> = st
            .counters
            .iter()
            .map(|(_, s)| [s.records_in(), s.records_out(), s.records_error()])
            .collect();
        let nodes: Vec<NodeMetrics> = st
            .counters
            .iter()
            .zip(&totals)
            .enumerate()
            .map(|(i, ((id, _), &[r_in, r_out, r_err]))| {
                let (before, took) = match &st.last {
                    Some((at, was)) => (was[i], now - *at),
                    None => ([0; 3], std::time::Duration::ZERO),
                };
                NodeMetrics {
                    id: id.clone(),
                    records_in: r_in,
                    records_out: r_out,
                    records_error: r_err,
                    records_per_sec: throughput(
                        r_in - before[0],
                        r_out - before[1],
                        r_err - before[2],
                        took,
                    ),
                }
            })
            .collect();
        st.last = Some((now, totals));
        self.send(Event::Metrics { nodes: &nodes }.text());
    }

    /// A breakpoint paused the run (`Some`) or let it go on (`None`): sends
    /// `paused` or `resumed`, and keeps the pause for late watchers.
    pub fn pause(&self, pause: Option<&Pause>) {
        let mut st = self.lock();
        match pause {
            Some(p) => {
                let shown = Paused::of(p);
                let text = Event::Paused(&shown).text();
                st.paused = Some((Arc::clone(&text), shown));
                self.send(text);
            }
            None => {
                if st.paused.take().is_some() {
                    self.send(Event::Resumed.text());
                }
            }
        }
    }

    /// Where the run is paused, if it is.
    pub fn paused(&self) -> Option<Paused> {
        self.lock().paused.as_ref().map(|(_, p)| p.clone())
    }

    /// Sends counters measured elsewhere (by the worker running the run).
    pub fn relay_metrics(&self, nodes: &[NodeMetrics]) {
        let _st = self.lock();
        self.send(Event::Metrics { nodes }.text());
    }

    /// Applies one event a worker's own [`Live`] sent (the JSON of
    /// [`Event`]), as if the run went here: `step_started`,
    /// `step_finished`, `log` and `metrics`; anything else (and a
    /// malformed event) is ignored.
    pub fn relay(&self, event: &serde_json::Value) {
        /// A field of `event` read as `T`.
        fn field<T: serde::de::DeserializeOwned>(v: &serde_json::Value, key: &str) -> Option<T> {
            serde_json::from_value(v.get(key)?.clone()).ok()
        }
        match event.get("type").and_then(serde_json::Value::as_str) {
            Some("step_started") => {
                if let Some(id) = event.get("id").and_then(serde_json::Value::as_str) {
                    self.step_started(id);
                }
            }
            Some("step_finished") => {
                if let Some(step) = field::<StepReport>(event, "step") {
                    self.step_finished(&step);
                }
            }
            Some("log") => {
                if let Ok(line) = serde_json::from_value::<LineWire>(event.clone()) {
                    self.log(&line.into());
                }
            }
            Some("metrics") => {
                if let Some(nodes) = field::<Vec<NodeMetrics>>(event, "nodes") {
                    self.relay_metrics(&nodes);
                }
            }
            _ => {}
        }
    }

    /// The run ended: sends `done` as the last event.
    pub fn finish(&self, detail: &Detail) {
        let text = Event::Done(detail).text();
        let mut st = self.lock();
        st.paused = None;
        st.done = Some(Arc::clone(&text));
        if let Some(f) = st.log_file.take() {
            f.close();
        }
        self.send(text);
    }
}

impl Observer for Live {
    /// Remembers and sends the start.
    fn step_started(&self, id: &str) {
        let text = Event::StepStarted { id }.text();
        let mut st = self.lock();
        match st.steps.iter_mut().find(|(s, _)| s == id) {
            Some(slot) => slot.1 = None,
            None => st.steps.push((id.to_owned(), None)),
        }
        self.send(text);
    }

    /// Remembers and sends the end.
    fn step_finished(&self, step: &StepReport) {
        let text = Event::StepFinished { step }.text();
        let mut st = self.lock();
        match st.steps.iter_mut().find(|(s, _)| *s == step.id) {
            Some(slot) => slot.1 = Some(step.clone()),
            None => st.steps.push((step.id.clone(), Some(step.clone()))),
        }
        self.send(text);
    }

    /// Keeps the counters for [`Live::metrics`].
    fn counters(&self, nodes: &[(String, Arc<Stats>)]) {
        self.lock().counters = nodes.to_vec();
    }
}
