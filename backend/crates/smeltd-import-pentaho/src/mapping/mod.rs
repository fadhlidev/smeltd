//! Which Smeltd node or task each source plugin id becomes, and how.
//!
//! One [`MappingEntry`] per catalog node or task id, listing the source
//! plugin ids that become it. A [`Status::Supported`] entry carries the
//! converter that fills the config; a [`Status::Planned`] one becomes a
//! `dummy` placeholder that names the phase its counterpart arrives in; a
//! [`Status::Skip`] one groups source ids that were retired upstream and
//! will never get a counterpart (also a placeholder, with its own message).
//!
//! The rows live in [`nodes`](self::nodes) and [`tasks`](self::tasks); a
//! test keeps them in step with the catalog and the engine registry.

mod nodes;
mod steps;
mod tasks;

use crate::convert::Ctx;

/// Fills the config of one node or task from its source element.
pub type Convert = fn(&mut Ctx<'_, '_>);

/// What the importer does with one source plugin id.
#[derive(Debug, Clone, Copy)]
pub enum Status {
    /// Converted by the given function.
    Supported(Convert),
    /// No counterpart yet: a `dummy` placeholder, with the plan phase that
    /// adds the real one.
    Planned {
        /// Plan phase, e.g. `"3"`.
        phase: &'static str,
    },
    /// Retired upstream; it never gets a counterpart.
    Skip,
}

/// One row of the mapping table.
#[derive(Debug, Clone, Copy)]
pub struct MappingEntry {
    /// Plugin ids as written in the source `<type>` element. Empty when the
    /// source id is not public; such rows document the catalog id only.
    pub plugin_ids: &'static [&'static str],
    /// Smeltd node or task type it becomes (or will become); `dummy` for
    /// [`Status::Skip`] rows.
    pub smeltd_id: &'static str,
    /// How it is handled today.
    pub status: Status,
}

/// Row converted by `convert` into `smeltd_id`.
const fn supported(
    smeltd_id: &'static str,
    plugin_ids: &'static [&'static str],
    convert: Convert,
) -> MappingEntry {
    MappingEntry {
        plugin_ids,
        smeltd_id,
        status: Status::Supported(convert),
    }
}

/// Row whose counterpart `smeltd_id` arrives in plan phase `phase`.
const fn planned(
    smeltd_id: &'static str,
    plugin_ids: &'static [&'static str],
    phase: &'static str,
) -> MappingEntry {
    MappingEntry {
        plugin_ids,
        smeltd_id,
        status: Status::Planned { phase },
    }
}

/// Row of source ids retired upstream, with no counterpart ever.
const fn retired(plugin_ids: &'static [&'static str]) -> MappingEntry {
    MappingEntry {
        plugin_ids,
        smeltd_id: "dummy",
        status: Status::Skip,
    }
}

/// The row of `table` that lists `plugin_id`, if any.
fn find(table: &'static [MappingEntry], plugin_id: &str) -> Option<&'static MappingEntry> {
    table.iter().find(|e| e.plugin_ids.contains(&plugin_id))
}

/// The mapping of the pipeline step plugin `plugin_id`, if it is known.
pub fn node(plugin_id: &str) -> Option<&'static MappingEntry> {
    find(nodes::NODES, plugin_id)
}

/// The mapping of the workflow entry plugin `plugin_id`, if it is known.
pub fn task(plugin_id: &str) -> Option<&'static MappingEntry> {
    find(tasks::TASKS, plugin_id)
}

/// Every pipeline node mapping, for consistency tests and docs.
pub fn nodes() -> &'static [MappingEntry] {
    nodes::NODES
}

/// Every workflow task mapping, for consistency tests and docs.
pub fn tasks() -> &'static [MappingEntry] {
    tasks::TASKS
}

#[cfg(test)]
mod tests;
