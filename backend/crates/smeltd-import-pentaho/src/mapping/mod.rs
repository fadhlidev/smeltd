//! Which Smeltd node or task each source plugin id becomes, and how.
//!
//! One [`MappingEntry`] per source plugin id. A [`Status::Supported`] entry
//! carries the converter that fills the config; a [`Status::Planned`] one
//! becomes a `dummy` placeholder that names the phase its counterpart
//! arrives in; a [`Status::Skip`] one is left out (with a report entry).

mod steps;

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
    /// Left out on purpose (it has no effect in Smeltd).
    Skip,
}

/// One row of the mapping table.
#[derive(Debug, Clone, Copy)]
pub struct MappingEntry {
    /// Plugin id as written in the source `<type>` element.
    pub plugin_id: &'static str,
    /// Smeltd node or task type it becomes (or will become).
    pub smeltd_id: &'static str,
    /// How it is handled today.
    pub status: Status,
}

/// Pipeline node mappings, by source plugin id.
const NODES: &[MappingEntry] = &[
    MappingEntry {
        plugin_id: "Dummy",
        smeltd_id: "dummy",
        status: Status::Supported(steps::dummy),
    },
    MappingEntry {
        plugin_id: "RowGenerator",
        smeltd_id: "generate_records",
        status: Status::Supported(steps::generate_records),
    },
    MappingEntry {
        plugin_id: "WriteToLog",
        smeltd_id: "write_to_log",
        status: Status::Supported(steps::write_to_log),
    },
];

/// The mapping of the pipeline step plugin `plugin_id`, if it is known.
pub fn node(plugin_id: &str) -> Option<&'static MappingEntry> {
    NODES.iter().find(|e| e.plugin_id == plugin_id)
}

/// Every pipeline node mapping, for consistency tests and docs.
pub fn nodes() -> &'static [MappingEntry] {
    NODES
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    /// Lookups find known ids and nothing else.
    #[test]
    fn lookup() {
        assert_eq!(node("Dummy").map(|e| e.smeltd_id), Some("dummy"));
        assert!(node("NoSuchStep").is_none());
    }

    /// Plugin ids are unique and every supported target exists in the
    /// engine's registry.
    #[test]
    fn table_is_consistent() {
        let reg = smeltd_engine::Registry::builtin();
        let known: BTreeSet<&str> = reg.node_types().collect();
        let mut seen = BTreeSet::new();
        for e in nodes() {
            assert!(seen.insert(e.plugin_id), "duplicate {}", e.plugin_id);
            if matches!(e.status, Status::Supported(_)) {
                assert!(known.contains(e.smeltd_id), "unknown node {}", e.smeltd_id);
            }
        }
    }
}
