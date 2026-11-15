//! Traits a step type implements to join the [`Registry`](super::Registry).
//!
//! Only the config side exists so far. Execution hooks (init, process batch,
//! dispose) are added here when the pipeline executor lands, so every node keeps
//! one file with config, implementation and tests.

use schemars::JsonSchema;
use serde::de::DeserializeOwned;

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
}

/// A workflow task type (`type:` of an entry under `tasks:`). Same rules as [`NodeSpec`].
pub trait TaskSpec {
    /// Registry id, written as `type:` in YAML.
    const TYPE: &'static str;
    /// Typed task config: every YAML key of the task except `id` and `type`.
    type Config: DeserializeOwned + JsonSchema;
}
