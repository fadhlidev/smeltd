//! Fake step types used only by tests, so registry and schema logic can be
//! tested without depending on real nodes.
//!
//! Config fields are only read by serde and schemars, never by Rust code.
#![allow(dead_code)]

use schemars::JsonSchema;
use serde::Deserialize;

use super::{NodeSpec, Registry, TaskSpec};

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
}

/// Node with two named output ports.
pub struct Branch;

impl NodeSpec for Branch {
    const TYPE: &'static str = "branch";
    type Config = EchoConfig;
    const OUTPUTS: &'static [&'static str] = &["yes", "no"];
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
    r.register_node::<Echo>()
        .register_node::<Branch>()
        .register_node::<Repeat>()
        .register_task::<Wait>();
    r
}
