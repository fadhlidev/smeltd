//! Fake step types used only by tests, so registry and schema logic can be
//! tested without depending on real nodes.
//!
//! Config fields are only read by serde and schemars, never by Rust code.
//! Every fake node runs as a pass-through ([`PassThrough`]).
#![allow(dead_code)]

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use super::{NodeSpec, Registry, TaskSpec};
use crate::pipeline::{Node, NodeFuture, NodeIo, Rejection};
use crate::workflow::{Task, TaskContext, TaskFuture, TaskResult};

/// Forwards every batch it receives.
pub struct PassThrough;

impl Node for PassThrough {
    /// Copies input to output until either side ends.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            while let Some(b) = io.input.recv().await {
                if !io.output.send(b).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

/// Shared `build` of the fake nodes.
fn pass<C>(_: C) -> Result<Box<dyn Node>, Diagnostic> {
    Ok(Box::new(PassThrough))
}

/// Node with only optional keys.
pub struct Echo;

/// Config of [`Echo`].
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EchoConfig {
    /// Text put before each message.
    #[serde(default)]
    pub prefix: Option<String>,
}

impl NodeSpec for Echo {
    const TYPE: &'static str = "echo";
    type Config = EchoConfig;

    /// Runs as a pass-through.
    fn build(c: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        pass(c)
    }
}

/// Node with a required key.
pub struct Repeat;

/// Config of [`Repeat`].
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RepeatConfig {
    /// How many copies of each record to emit.
    pub times: u32,
    /// Optional label.
    #[serde(default)]
    pub label: Option<String>,
}

impl NodeSpec for Repeat {
    const TYPE: &'static str = "repeat";
    type Config = RepeatConfig;

    /// Runs as a pass-through; `times: 0` is refused, to test build checks.
    fn build(c: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if c.times == 0 {
            return Err(Diagnostic::error("\"times\" must be at least 1.")
                .at_path(smeltd_core::KeyPath::root().key("times")));
        }
        pass(c)
    }
}

/// Node with two named output ports.
pub struct Branch;

impl NodeSpec for Branch {
    const TYPE: &'static str = "branch";
    type Config = EchoConfig;
    const OUTPUTS: &'static [&'static str] = &["yes", "no"];

    /// Runs as a pass-through on the single output (so nothing reaches the ports).
    fn build(c: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        pass(c)
    }
}

/// Node (not in [`registry`]) whose output ports come from its config, and which sends each batch
/// to every one of them.
pub struct Route;

/// Config of [`Route`].
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RouteConfig {
    /// Output port names.
    pub ports: Vec<String>,
}

/// Runnable [`Route`].
struct Router(Vec<String>);

impl Node for Router {
    /// Sends every batch on every configured port.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            while let Some(b) = io.input.recv().await {
                for port in &self.0 {
                    io.output.send_to(port, b.clone()).await;
                }
            }
            Ok(())
        })
    }
}

impl NodeSpec for Route {
    const TYPE: &'static str = "route";
    type Config = RouteConfig;

    /// One port per configured name.
    fn outputs(config: &Self::Config) -> Vec<String> {
        config.ports.clone()
    }

    /// Keeps the port names for `run`.
    fn build(c: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Router(c.ports)))
    }
}

/// Node (not in [`registry`]) with a named `lookup` input: reads all of it first, then sends one
/// batch per main batch, sized main rows + lookup rows seen (so tests can tell
/// every copy saw the whole lookup).
pub struct Lookup;

/// Runnable [`Lookup`].
struct Looker;

impl Node for Looker {
    /// Drains `lookup`, then answers each main batch.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut info = io.info.take("lookup");
            let mut seen = 0;
            while let Some(b) = info.recv().await {
                seen += b.num_rows();
            }
            while let Some(b) = io.input.recv().await {
                let n = i64::try_from(b.num_rows() + seen).unwrap_or_default();
                let col: arrow_array::ArrayRef =
                    std::sync::Arc::new(arrow_array::Int64Array::from_iter_values(0..n));
                let out = arrow_array::RecordBatch::try_from_iter([("n", col)])
                    .map_err(|e| Diagnostic::error("batch").with_detail(e.to_string()))?;
                if !io.output.send(out).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

impl NodeSpec for Lookup {
    const TYPE: &'static str = "lookup";
    type Config = EchoConfig;
    const INPUTS: &'static [&'static str] = &["lookup"];

    /// Always builds.
    fn build(_: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Looker))
    }
}

/// Node that adds every batch it receives to the run's result.
pub struct Keep;

/// Runnable [`Keep`].
struct Keeper;

impl Node for Keeper {
    /// Adds each batch to the result, then forwards it.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            while let Some(b) = io.input.recv().await {
                io.result.add_records(b.clone());
                if !io.output.send(b).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

impl NodeSpec for Keep {
    const TYPE: &'static str = "keep";
    type Config = EmptyConfig;

    /// No settings.
    fn build(_: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Keeper))
    }
}

/// Source node that sends the previous task's records.
pub struct Recall;

/// Runnable [`Recall`].
struct Recaller;

impl Node for Recaller {
    /// Sends every record of the previous result.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            for b in io.result.previous_records().to_vec() {
                if !io.output.send(b).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

impl NodeSpec for Recall {
    const TYPE: &'static str = "recall";
    type Config = EmptyConfig;

    /// No settings.
    fn build(_: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Recaller))
    }
}

/// Source node that adds one file name to the result.
pub struct NoteFile;

/// Config of [`NoteFile`].
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NoteFileConfig {
    /// File name to add.
    pub path: String,
}

/// Runnable [`NoteFile`].
struct Noting(String);

impl Node for Noting {
    /// Adds the file name.
    fn run(self: Box<Self>, io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            io.result.add_file(self.0);
            Ok(())
        })
    }
}

impl NodeSpec for NoteFile {
    const TYPE: &'static str = "note_file";
    type Config = NoteFileConfig;

    /// Keeps the name.
    fn build(c: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Noting(c.path)))
    }
}

/// Source node that hands the previous task's files on.
pub struct PassFiles;

/// Runnable [`PassFiles`].
struct FilePasser;

impl Node for FilePasser {
    /// Adds every previous file again.
    fn run(self: Box<Self>, io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            for f in io.result.previous_files() {
                io.result.add_file(f.clone());
            }
            Ok(())
        })
    }
}

impl NodeSpec for PassFiles {
    const TYPE: &'static str = "pass_files";
    type Config = EmptyConfig;

    /// No settings.
    fn build(_: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(FilePasser))
    }
}

/// Config with no keys.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EmptyConfig {}

/// Task that checks how many files the previous result holds.
pub struct ExpectFiles;

/// Config of [`ExpectFiles`].
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExpectFilesConfig {
    /// Files expected.
    pub count: usize,
}

/// Runnable [`ExpectFiles`].
struct FileCheck(usize);

impl Task for FileCheck {
    /// Fails unless the previous result has the expected number of files.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let (want, got) = (self.0, cx.previous.files.len());
        Box::pin(async move {
            if want == got {
                Ok(TaskResult::default())
            } else {
                Err(Diagnostic::error(format!(
                    "Expected {want} files, got {got}."
                )))
            }
        })
    }
}

impl TaskSpec for ExpectFiles {
    const TYPE: &'static str = "expect_files";
    type Config = ExpectFilesConfig;

    /// Keeps the count.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        Ok(Box::new(FileCheck(c.count)))
    }
}

/// Task with a numeric key.
pub struct Wait;

/// Config of [`Wait`].
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WaitConfig {
    /// Seconds to sleep.
    pub seconds: f64,
}

/// Runnable [`Wait`]: sleeps, then succeeds.
struct Sleeping(std::time::Duration);

impl Task for Sleeping {
    /// Sleeps for the configured time.
    fn run(&self, _: TaskContext) -> TaskFuture {
        let d = self.0;
        Box::pin(async move {
            tokio::time::sleep(d).await;
            Ok(TaskResult::default())
        })
    }
}

impl TaskSpec for Wait {
    const TYPE: &'static str = "wait";
    type Config = WaitConfig;

    /// Keeps the duration.
    fn build(c: WaitConfig) -> Result<Box<dyn Task>, Diagnostic> {
        Ok(Box::new(Sleeping(std::time::Duration::from_secs_f64(
            c.seconds,
        ))))
    }
}

/// Task that succeeds `from` times, then fails on every later run.
pub struct Countdown;

/// Config of [`Countdown`].
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CountdownConfig {
    /// Successful runs before it starts failing.
    pub from: u32,
}

/// Runnable [`Countdown`]: runs left before failing.
struct Counting(std::sync::atomic::AtomicU32);

impl Task for Counting {
    /// Succeeds while runs are left, then fails.
    fn run(&self, _: TaskContext) -> TaskFuture {
        use std::sync::atomic::Ordering::SeqCst;
        let left = self.0.try_update(SeqCst, SeqCst, |n| n.checked_sub(1));
        Box::pin(async move {
            match left {
                Ok(_) => Ok(TaskResult::default()),
                Err(_) => Err(Diagnostic::error("Countdown reached zero.")),
            }
        })
    }
}

impl TaskSpec for Countdown {
    const TYPE: &'static str = "countdown";
    type Config = CountdownConfig;

    /// Starts the counter.
    fn build(c: CountdownConfig) -> Result<Box<dyn Task>, Diagnostic> {
        Ok(Box::new(Counting(c.from.into())))
    }
}

/// Task that fails its first `fails` tries (counted over the whole run),
/// then succeeds on every later one.
pub struct Flaky;

/// Config of [`Flaky`].
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FlakyConfig {
    /// Tries that fail before the first success.
    pub fails: u32,
}

/// Runnable [`Flaky`]: tries made so far and tries that fail.
struct Flaking(std::sync::atomic::AtomicU32, u32);

impl Task for Flaking {
    /// Fails with the try number while within `fails`, then succeeds.
    fn run(&self, _: TaskContext) -> TaskFuture {
        let n = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        let fails = self.1;
        Box::pin(async move {
            if n <= fails {
                Err(Diagnostic::error(format!("Flaky try {n} failed.")))
            } else {
                Ok(TaskResult::default())
            }
        })
    }
}

impl TaskSpec for Flaky {
    const TYPE: &'static str = "flaky";
    type Config = FlakyConfig;

    /// Starts the try counter at zero.
    fn build(c: FlakyConfig) -> Result<Box<dyn Task>, Diagnostic> {
        Ok(Box::new(Flaking(0.into(), c.fails)))
    }
}

/// Task whose result holds `rows` records (one `n` column, split in two batches).
pub struct Emit;

/// Config of [`Emit`].
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EmitConfig {
    /// Records to hand on.
    pub rows: i64,
}

/// Runnable [`Emit`].
struct Emitting(i64);

impl Task for Emitting {
    /// Hands on `0..rows` as two batches.
    fn run(&self, _: TaskContext) -> TaskFuture {
        let rows = self.0;
        Box::pin(async move {
            let batch = |r: std::ops::Range<i64>| {
                arrow_array::RecordBatch::try_from_iter([(
                    "n",
                    std::sync::Arc::new(arrow_array::Int64Array::from_iter_values(r))
                        as arrow_array::ArrayRef,
                )])
                .expect("batch")
            };
            let half = rows / 2;
            Ok(TaskResult {
                records: vec![batch(0..half), batch(half..rows)],
                records_out: u64::try_from(rows).unwrap_or(0),
                ..TaskResult::default()
            })
        })
    }
}

impl TaskSpec for Emit {
    const TYPE: &'static str = "emit";
    type Config = EmitConfig;

    /// Keeps the count.
    fn build(c: EmitConfig) -> Result<Box<dyn Task>, Diagnostic> {
        Ok(Box::new(Emitting(c.rows)))
    }
}

/// Registry with [`Echo`], [`Branch`], [`Repeat`] and [`Wait`].
pub fn registry() -> Registry {
    let mut r = Registry::default();
    register(&mut r);
    r
}

/// Adds the fake step types to `r`.
pub fn register(r: &mut Registry) {
    r.register_node::<Echo>()
        .register_node::<Branch>()
        .register_node::<Repeat>()
        .register_task::<Wait>();
}

/// Adds the fake nodes kept out of [`registry`] (so schema snapshots stay
/// stable): [`Route`], [`Lookup`], [`Fail`], [`RejectOdd`], [`Keep`],
/// [`Recall`], [`NoteFile`], [`PassFiles`], [`Countdown`], [`Emit`],
/// [`Flaky`] and [`ExpectFiles`].
pub fn register_extra(r: &mut Registry) {
    r.register_node::<Route>()
        .register_node::<Lookup>()
        .register_node::<Fail>()
        .register_node::<RejectOdd>()
        .register_node::<Keep>()
        .register_node::<Recall>()
        .register_node::<NoteFile>()
        .register_node::<PassFiles>()
        .register_task::<Countdown>()
        .register_task::<Emit>()
        .register_task::<Flaky>()
        .register_task::<ExpectFiles>();
}

/// Node that fails as soon as it runs (not in [`registry`], to keep schema
/// snapshots stable; tests add it themselves).
pub struct Fail;

/// Config of [`Fail`].
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FailConfig {}

/// Runnable [`Fail`].
struct Failing;

impl Node for Failing {
    /// Returns an error straight away.
    fn run(self: Box<Self>, _: NodeIo) -> NodeFuture {
        Box::pin(async { Err(Diagnostic::error("This node always fails.")) })
    }
}

/// Node that rejects every odd row of each batch and forwards the even ones
/// (not in [`registry`], like [`Fail`]).
pub struct RejectOdd;

/// Runnable [`RejectOdd`].
struct OddRejecter;

impl Node for OddRejecter {
    /// Splits each batch into even rows (sent on) and odd rows (rejected).
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            while let Some(b) = io.input.recv().await {
                let rows = b.num_rows();
                let even: Vec<u32> = (0..rows).step_by(2).map(|i| i as u32).collect();
                let odd: Vec<Rejection> = (1..rows)
                    .step_by(2)
                    .map(|i| Rejection::new(i, "odd", "odd row"))
                    .collect();
                // Built by hand so batches without columns keep their row count.
                let picked = arrow_array::UInt32Array::from(even);
                let columns = b
                    .columns()
                    .iter()
                    .map(|c| arrow_select::take::take(c, &picked, None))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| Diagnostic::error("take").with_detail(e.to_string()))?;
                let options =
                    arrow_array::RecordBatchOptions::new().with_row_count(Some(picked.len()));
                let keep =
                    arrow_array::RecordBatch::try_new_with_options(b.schema(), columns, &options)
                        .map_err(|e| Diagnostic::error("take").with_detail(e.to_string()))?;
                if !io.output.reject(&b, &odd).await? || !io.output.send(keep).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

impl NodeSpec for RejectOdd {
    const TYPE: &'static str = "reject_odd";
    type Config = FailConfig;

    /// Always builds.
    fn build(_: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(OddRejecter))
    }
}

impl NodeSpec for Fail {
    const TYPE: &'static str = "fail";
    type Config = FailConfig;

    /// Always builds; fails when run.
    fn build(_: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Failing))
    }
}
