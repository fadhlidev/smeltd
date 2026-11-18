//! `sort`: orders all records by one or more fields, ascending or
//! descending. Records with equal keys keep their arrival order, so a run
//! gives the same output every time.
//!
//! Sorting needs every record before the first one can leave, so the node
//! holds them. Above `memory_mb` it spills sorted runs to temporary files and
//! merges them at the end, so input larger than memory still sorts. The
//! sorting itself is DataFusion's external sort ([`exec`]).

mod exec;
#[cfg(test)]
mod tests;

use std::collections::HashSet;
use std::path::PathBuf;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::NodeSpec;

/// Memory a sort may hold before it spills, when the config doesn't say.
const DEFAULT_MEMORY_MB: u32 = 256;

/// Node type marker.
pub struct Sort;

/// Config of [`Sort`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SortConfig {
    /// Sort keys, most significant first.
    pub fields: Vec<SortKey>,
    /// Memory in MiB the node may hold before spilling to temporary files.
    #[serde(default = "default_memory_mb")]
    pub memory_mb: u32,
    /// Folder for spill files, relative to the definition. Defaults to the
    /// system temporary folder.
    #[serde(default)]
    pub temp_folder: Option<String>,
}

/// One sort key.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SortKey {
    /// Field to sort by.
    pub name: String,
    /// Direction.
    #[serde(default)]
    pub order: Order,
    /// Where empty (null) values go.
    #[serde(default)]
    pub nulls: Nulls,
}

/// Sort direction.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Order {
    /// Smallest first.
    #[default]
    Ascending,
    /// Largest first.
    Descending,
}

/// Placement of nulls, independent of the direction.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Nulls {
    /// Nulls before every value.
    First,
    /// Nulls after every value.
    #[default]
    Last,
}

/// Serde default for [`SortConfig::memory_mb`].
fn default_memory_mb() -> u32 {
    DEFAULT_MEMORY_MB
}

impl NodeSpec for Sort {
    const TYPE: &'static str = "sort";
    type Config = SortConfig;
    // Copies would each sort their share: the output would not be in order.
    const SINGLE_COPY: bool = true;

    /// Checks the keys and the memory limit; fields are checked against the
    /// first records.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        check(&config)?;
        let memory = usize::try_from(config.memory_mb)
            .unwrap_or(usize::MAX)
            .saturating_mul(1024 * 1024);
        Ok(Box::new(Sorter {
            keys: config.fields,
            memory,
            temp_folder: config.temp_folder,
        }))
    }
}

/// Rejects configs that can't sort: no keys, a key twice, no memory.
fn check(config: &SortConfig) -> Result<(), Diagnostic> {
    if config.fields.is_empty() {
        return Err(Diagnostic::error("Name at least one field to sort by.")
            .at_path(KeyPath::root().key("fields")));
    }
    let mut seen = HashSet::new();
    for (i, key) in config.fields.iter().enumerate() {
        if !seen.insert(key.name.as_str()) {
            return Err(Diagnostic::error(format!(
                "The field \"{}\" is listed twice. Sort by each field once.",
                key.name
            ))
            .at_path(KeyPath::root().key("fields").index(i).key("name")));
        }
    }
    if config.memory_mb == 0 {
        return Err(
            Diagnostic::error("The memory limit must be at least 1 MiB.")
                .at_path(KeyPath::root().key("memory_mb")),
        );
    }
    Ok(())
}

/// Runnable [`Sort`].
struct Sorter {
    /// Sort keys, most significant first.
    keys: Vec<SortKey>,
    /// Bytes the sort may hold before spilling.
    memory: usize,
    /// Spill folder as written in the config.
    temp_folder: Option<String>,
}

impl Node for Sorter {
    /// Sorts everything that arrives, then sends it on in order.
    fn run(self: Box<Self>, io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let spill = self
                .temp_folder
                .as_deref()
                .map(|f| spill_dir(&io, f))
                .transpose()?;
            exec::sort(io, &self.keys, self.memory, spill).await
        })
    }
}

/// Resolves the spill folder, which must exist (a missing one would be
/// created by the sort, hiding a typo).
fn spill_dir(io: &NodeIo, folder: &str) -> Result<PathBuf, Diagnostic> {
    let at = KeyPath::root().key("temp_folder");
    let dir = io.vars.locate(folder).map_err(|d| d.at_path(at.clone()))?;
    if dir.is_dir() {
        Ok(dir)
    } else {
        Err(Diagnostic::error(format!(
            "Can't find the folder \"{folder}\" for temporary files. Create it or pick another one."
        ))
        .with_detail(format!("{} is not a folder", dir.display()))
        .at_path(at))
    }
}
