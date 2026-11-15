//! Definition model for smeltd files.
//!
//! One YAML document per file, identified by its `kind`:
//! - `Pipeline` (`*.pipeline.yaml`): streaming dataflow of nodes joined by links.
//! - `Workflow` (`*.workflow.yaml`): control flow of tasks joined by edges.
//!
//! Modules: [`model`] holds the serde types, [`params`] the run parameter
//! declarations, [`load`] parses files and strings, [`validate`] runs
//! structural checks and `graph` the graph-shape rules it calls.

mod graph;
pub mod load;
pub mod model;
pub mod params;
pub mod validate;

pub use model::{Definition, Edge, EdgeCondition, Link, LinkKind, Node, Pipeline, Task, Workflow};
pub use params::Param;

/// Only accepted `apiVersion` today. Bump it and add a migration when the format changes.
pub const API_VERSION: &str = "smeltd/v1";

/// Shared fixtures for unit tests across the crate's modules.
#[cfg(test)]
pub(crate) mod fixtures {
    /// Minimal valid pipeline: two nodes and one link.
    pub const PIPELINE: &str = r#"
apiVersion: smeltd/v1
kind: Pipeline
name: demo
nodes:
  - { id: gen, type: generate_records, limit: 3 }
  - { id: log, type: write_to_log }
links:
  - { from: gen, to: log }
"#;

    /// Minimal valid workflow: two tasks and one conditional edge.
    pub const WORKFLOW: &str = r#"
apiVersion: smeltd/v1
kind: Workflow
name: nightly
tasks:
  - { id: start, type: start }
  - { id: load, type: run_pipeline, file: hello.pipeline.yaml }
edges:
  - { from: start, to: load, when: on_success }
"#;
}
