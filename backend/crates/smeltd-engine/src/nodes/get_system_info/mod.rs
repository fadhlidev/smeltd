//! `get_system_info`: fields holding facts about the machine and the moment
//! the node started.
//!
//! ```yaml
//! - id: info
//!   type: get_system_info
//!   fields:
//!     - { name: loaded_at, info: now }
//!     - { name: host, info: host_name }
//! ```
//!
//! Without incoming links the node sends one record; otherwise it appends the
//! fields to every incoming record. Values are read once, when the node
//! starts, so every record of a run carries the same ones. Facts about the
//! run itself (`${run.id}`, `${run.started}`, `${env.name}`) are variables:
//! use them in `add_constants`.

mod info;
#[cfg(test)]
mod tests;

use std::collections::HashSet;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::append::NewField;
use super::constant::ConstantField;
use super::stamp::Stamp;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
pub use info::SystemInfo;

/// Node type marker.
pub struct GetSystemInfo;

/// Config of [`GetSystemInfo`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GetSystemInfoConfig {
    /// Fields to add, in order.
    pub fields: Vec<InfoField>,
}

/// One field and the fact it holds.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InfoField {
    /// Field name.
    pub name: String,
    /// Which fact.
    pub info: SystemInfo,
}

impl NodeSpec for GetSystemInfo {
    const TYPE: &'static str = "get_system_info";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "cpu";
    type Config = GetSystemInfoConfig;
    const DESCRIPTION: &'static str =
        "Fields holding facts about the machine and the moment the node started.";
    const EXAMPLE: &'static str = r#"- id: info
  type: get_system_info
  fields:
    - { name: loaded_at, info: now }
    - { name: host, info: host_name }
"#;

    /// Checks names; values are read when the node starts.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let root = KeyPath::root().key("fields");
        if config.fields.is_empty() {
            return Err(Diagnostic::error("Add at least one field.").at_path(root));
        }
        let mut seen = HashSet::new();
        for (i, f) in config.fields.iter().enumerate() {
            let at = root.clone().index(i).key("name");
            if f.name.trim().is_empty() {
                return Err(Diagnostic::error("A field needs a name.").at_path(at));
            }
            if !seen.insert(f.name.as_str()) {
                return Err(Diagnostic::error(format!(
                    "\"{}\" is added twice. Each field needs its own name.",
                    f.name
                ))
                .at_path(at));
            }
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable [`GetSystemInfo`].
struct Runner {
    /// Checked config.
    config: GetSystemInfoConfig,
}

/// Reads every fact now, as fields to stamp.
///
/// # Errors
/// A fact that doesn't fit its own type (a bug), at the field's path.
fn read(fields: &[InfoField]) -> Result<Stamp, Diagnostic> {
    let now = chrono::Local::now().fixed_offset();
    let mut stamped = Vec::with_capacity(fields.len());
    for (i, f) in fields.iter().enumerate() {
        let at = KeyPath::root().key("fields").index(i);
        let c = ConstantField {
            name: f.name.clone(),
            ty: f.info.value_type(),
            value: f.info.value(now),
            format: Default::default(),
        };
        let (field, value) = c.column(1).map_err(|d| d.under(&at))?;
        stamped.push((
            NewField {
                field,
                at: at.key("name"),
            },
            value,
        ));
    }
    Stamp::new(stamped)
}

impl Node for Runner {
    /// Sends one record as a source, else appends the facts to every batch.
    fn run(self: Box<Self>, io: NodeIo) -> NodeFuture {
        let fields = self.config.fields;
        Box::pin(async move { read(&fields)?.run(io).await })
    }
}
