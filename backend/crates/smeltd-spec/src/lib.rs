//! Definition model for smeltd files.
//!
//! One YAML document per file, identified by its `kind`:
//! - `Pipeline` (`*.pipeline.yaml`): streaming dataflow of nodes joined by links.
//! - `Workflow` (`*.workflow.yaml`): control flow of tasks joined by edges.
//!
//! Modules: [`model`] holds the serde types, [`params`] the run parameter
//! declarations, [`load`] parses files and strings, [`validate`] runs
//! structural checks and `graph` the graph-shape rules it calls.
//! Problems are reported as [`smeltd_core::Diagnostic`]s: [`shape`] words serde
//! errors for humans, [`suggest`] adds "did you mean" hints and [`source`]
//! maps key paths back to lines and columns. [`vars`] reads `${...}` references
//! in step configs. [`fmt`] rewrites a file in canonical form; [`version`]
//! upgrades files written in older formats. [`project`] reads the
//! project file `smeltd.yaml`. [`timing`] reads the `timeout` and `retry`
//! keys of workflow tasks. [`document`] reads other small project YAML
//! files into a typed value with lines; [`schedule`] reads schedule files
//! and [`notification`] notification files. [`connection`] and
//! [`storage`] read the project's connection and storage files.

pub mod connection;
pub mod document;
pub mod env_file;
pub mod fmt;
mod graph;
pub mod load;
pub mod model;
pub mod notification;
pub mod params;
pub mod project;
pub mod schedule;
pub mod shape;
pub mod source;
pub mod storage;
pub mod suggest;
pub mod timing;
pub mod validate;
pub mod vars;
pub mod version;

pub use model::{
    Definition, Edge, EdgeCondition, ExecutionMode, Link, LinkKind, Movement, Node, Note, Pipeline,
    Task, Workflow,
};
pub use params::Param;

pub use version::API_VERSION;

/// Shared fixtures for unit tests across the crate's modules.
#[cfg(test)]
pub(crate) mod fixtures {
    use serde::de::DeserializeOwned;

    /// Reads YAML with the same settings as the loader (strict booleans).
    pub fn yaml<T: DeserializeOwned>(src: &str) -> T {
        serde_saphyr::from_str_with_options(src, crate::load::yaml_options()).expect("yaml")
    }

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
