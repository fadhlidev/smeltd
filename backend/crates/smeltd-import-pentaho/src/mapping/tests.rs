//! Consistency of the mapping table with the catalog and the engine.

use std::collections::{BTreeMap, BTreeSet};

use super::*;

/// Catalog ids and phases (`kind<TAB>id<TAB>phase`), copied from the plan.
const CATALOG: &str = include_str!("catalog.tsv");

/// Catalog rows of `kind` (`node` or `task`), id to phase.
fn catalog(kind: &str) -> BTreeMap<&'static str, &'static str> {
    CATALOG
        .lines()
        .filter_map(|l| {
            let mut p = l.split('\t');
            (p.next()? == kind).then_some(())?;
            Some((p.next()?, p.next()?))
        })
        .collect()
}

/// Checks one table against the catalog and the registry's `known` ids.
fn check(table: &[MappingEntry], kind: &str, known: &BTreeSet<&str>) {
    let cat = catalog(kind);
    assert!(!cat.is_empty(), "no {kind} rows in catalog.tsv");
    let mut plugins = BTreeSet::new();
    let mut ids = BTreeSet::new();
    for e in table {
        for p in e.plugin_ids {
            assert!(plugins.insert(*p), "{kind}: plugin id {p} listed twice");
        }
        match e.status {
            Status::Skip => assert!(!e.plugin_ids.is_empty(), "{kind}: empty retired row"),
            Status::Supported(_) => {
                assert!(ids.insert(e.smeltd_id), "{kind}: {} twice", e.smeltd_id);
                assert!(
                    cat.contains_key(e.smeltd_id),
                    "{kind}: {} not in catalog",
                    e.smeltd_id
                );
                assert!(
                    known.contains(e.smeltd_id),
                    "{kind}: {} not in registry",
                    e.smeltd_id
                );
            }
            Status::Planned { phase } => {
                assert!(ids.insert(e.smeltd_id), "{kind}: {} twice", e.smeltd_id);
                assert_eq!(
                    cat.get(e.smeltd_id),
                    Some(&phase),
                    "{kind}: {}",
                    e.smeltd_id
                );
            }
        }
    }
    let missing: Vec<_> = cat.keys().filter(|id| !ids.contains(*id)).collect();
    assert!(
        missing.is_empty(),
        "{kind}: catalog ids without a row: {missing:?}"
    );
}

/// Every catalog node id has one row; supported ones exist in the engine.
#[test]
fn nodes_match_catalog() {
    let reg = smeltd_engine::Registry::builtin();
    check(nodes(), "node", &reg.node_types().collect());
}

/// Every catalog task id has one row; supported ones exist in the engine.
#[test]
fn tasks_match_catalog() {
    let reg = smeltd_engine::Registry::builtin();
    check(tasks(), "task", &reg.task_types().collect());
}

/// Lookups find every listed plugin id and nothing else.
#[test]
fn lookup() {
    assert_eq!(node("Dummy").map(|e| e.smeltd_id), Some("dummy"));
    assert_eq!(
        node("TextFileInput").map(|e| e.smeltd_id),
        Some("text_file_input")
    );
    assert!(matches!(
        node("SAPINPUT").map(|e| e.status),
        Some(Status::Skip)
    ));
    assert_eq!(task("SPECIAL").map(|e| e.smeltd_id), Some("start"));
    assert!(matches!(
        task("MS_ACCESS_BULK_LOAD").map(|e| e.status),
        Some(Status::Skip)
    ));
    assert!(node("NoSuchStep").is_none());
    assert!(task("Dummy").is_none());
}

/// The constructors fill the row they describe.
#[test]
fn constructors() {
    let e = retired(&["X"]);
    assert_eq!((e.smeltd_id, e.plugin_ids), ("dummy", &["X"][..]));
    let e = planned("y", &[], "3");
    assert!(matches!(e.status, Status::Planned { phase: "3" }));
}
