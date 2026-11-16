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

/// Task with a numeric key.
pub struct Wait;

/// Config of [`Wait`].
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WaitConfig {
    /// Seconds to sleep.
    pub seconds: f64,
}

impl TaskSpec for Wait {
    const TYPE: &'static str = "wait";
    type Config = WaitConfig;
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
                let keep = arrow_select::take::take_record_batch(
                    &b,
                    &arrow_array::UInt32Array::from(even),
                )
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
