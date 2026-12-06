//! Traits a step type implements to join the [`Registry`](super::Registry).
//!
//! A node type keeps config, implementation and tests in one file: the config
//! struct, a [`NodeSpec`] impl that builds a runnable [`Node`] from it, and the
//! node itself.

use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use smeltd_core::Diagnostic;

use super::Category;
use crate::pipeline::Node;
use crate::workflow::Task;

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
    /// Named extra inputs (info streams, e.g. `["lookup"]`), read with
    /// [`InfoInputs::take`](crate::pipeline::InfoInputs::take). Links pick one
    /// with `input:`; links without it feed the main input. Every copy of the
    /// node receives the whole info stream.
    const INPUTS: &'static [&'static str] = &[];
    /// True when the node only works as one copy, e.g. because it keeps an
    /// order or reads whole info streams that copies would each repeat.
    /// `copies` above 1 is then a definition error.
    const SINGLE_COPY: bool = false;
    /// True when each plain link into the node keeps its own input stream in
    /// [`NodeIo::streams`](crate::pipeline::NodeIo::streams) instead of
    /// sharing [`NodeIo::input`](crate::pipeline::NodeIo::input). For nodes
    /// such as `sorted_merge` that read several unnamed inputs while keeping
    /// each input's own order.
    const SEPARATE_INPUTS: bool = false;
    /// Palette group the node is listed under.
    const CATEGORY: Category = Category::Utility;
    /// Icon Studio draws for the node: a Lucide icon name in kebab-case
    /// (`file-text`). Tests check that every built-in type sets one.
    const ICON: &'static str = "";
    /// One-paragraph summary shown by `smeltd describe` and Studio's palette.
    /// Plain text, no Markdown beyond `code` spans.
    const DESCRIPTION: &'static str = "";
    /// A YAML snippet of one `nodes:` entry using the type, shown by
    /// `smeltd describe`. Tests check that every built-in example reads and builds.
    const EXAMPLE: &'static str = "";

    /// Output ports for this config. Defaults to [`NodeSpec::OUTPUTS`];
    /// override it when the ports depend on the config (e.g. one per switch case).
    fn outputs(_config: &Self::Config) -> Vec<String> {
        Self::OUTPUTS.iter().map(|p| (*p).to_owned()).collect()
    }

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
    /// Palette group the task is listed under.
    const CATEGORY: Category = Category::Utility;
    /// Icon Studio draws for the task (see [`NodeSpec::ICON`]).
    const ICON: &'static str = "";
    /// One-paragraph summary shown by `smeltd describe` and Studio's palette.
    /// Plain text, no Markdown beyond `code` spans.
    const DESCRIPTION: &'static str = "";
    /// A YAML snippet of one `tasks:` entry using the type, shown by
    /// `smeltd describe`. Tests check that every built-in example reads and builds.
    const EXAMPLE: &'static str = "";

    /// Turns a config into a runnable task. Same rules as [`NodeSpec::build`]:
    /// cheap, no side effects, problems relative to the task.
    ///
    /// # Errors
    /// A [`Diagnostic`] whose key path is relative to the task.
    fn build(config: Self::Config) -> Result<Box<dyn Task>, Diagnostic>;
}
