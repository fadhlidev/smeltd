//! Guard that every built-in node has a throughput bench, so a new node
//! cannot land without one (perf rule: every hot path is benchmarked).

use super::Registry;

/// Sources of the criterion benches, read at compile time so the guard
/// needs no file access at test time.
const BENCHES: [&str; 4] = [
    include_str!("../../benches/nodes.rs"),
    include_str!("../../benches/database.rs"),
    include_str!("../../benches/dialects.rs"),
    include_str!("../../benches/engine.rs"),
];

/// Node types of `registry` that no bench source names as a quoted string.
fn unbenched(registry: &Registry, benches: &[&str]) -> Vec<&'static str> {
    let mut missing: Vec<_> = registry
        .node_types()
        .filter(|t| {
            let quoted = format!("\"{t}\"");
            !benches.iter().any(|b| b.contains(&quoted))
        })
        .collect();
    missing.sort_unstable();
    missing
}

/// Every built-in node is named by some bench.
#[test]
fn every_node_has_a_bench() {
    let missing = unbenched(&Registry::builtin(), &BENCHES);
    assert!(missing.is_empty(), "nodes without a bench: {missing:?}");
}

/// A node no bench names is reported; a quoted name counts, a bare word
/// does not.
#[test]
fn reports_unbenched_nodes() {
    let registry = Registry::builtin();
    let mut all: Vec<_> = registry.node_types().collect();
    all.sort_unstable();
    let first = all[0];
    let bare = format!("{first} is mentioned bare");
    assert_eq!(unbenched(&registry, &[&bare]), all);
    let quoted = format!("build(\"{first}\", ..)");
    let rest = unbenched(&registry, &[&quoted]);
    assert_eq!(rest.len(), all.len() - 1);
    assert!(!rest.contains(&first));
}
