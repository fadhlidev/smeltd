//! Traits a step type implements to join the [`Registry`](super::Registry).
//!
//! A node type keeps config, implementation and tests in one file: the config
//! struct, a [`NodeSpec`] impl that builds a runnable [`Node`] from it, and the
//! node itself.

use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use smeltd_core::Diagnostic;

use crate::pipeline::Node;

/// A pipeline node type (`type:` of an entry under `nodes:`).
///
/// `Config` should use `#[serde(deny_unknown_fields)]` so typos in YAML are
/// errors, and doc comments on its fields, which become the schema descriptions
/// Studio shows in forms.
pub trait NodeSpec {
    /// Registry id, written as `type:` in YAML. snake_case, never renamed after release.
    const TYPE: &'static str;
    /// Typed node config: every YAML key of the node except `id` and `type`.
    type Config: DeserializeOwned + JsonSchema;
    /// Named output ports (e.g. `["true", "false"]`). Empty means one unnamed
    /// output, and links from the node must not set `port`. Non-empty means every
    /// main link from the node must pick one of these.
    const OUTPUTS: &'static [&'static str] = &[];

    /// Turns a config into a runnable node, checking what serde can't (e.g. a
    /// value that must match its declared type).
    ///
    /// It also runs while a file is only being checked, so problems show up in
    /// Studio before anyone presses run. Keep it cheap and free of side effects:
    /// no connections, no files. Those belong in [`Node::run`].
    ///
    /// # Errors
    /// A [`Diagnostic`] whose key path is relative to the node (`fields[0].value`).
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic>;
}

/// A workflow task type (`type:` of an entry under `tasks:`). Same rules as [`NodeSpec`].
pub trait TaskSpec {
    /// Registry id, written as `type:` in YAML.
    const TYPE: &'static str;
    /// Typed task config: every YAML key of the task except `id` and `type`.
    type Config: DeserializeOwned + JsonSchema;
}
