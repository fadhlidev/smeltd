//! Serde types that mirror the YAML file format one-to-one.
//!
//! Keep this module free of behaviour beyond trivial accessors. Parsing lives in
//! [`crate::load`] and rules live in [`crate::validate`].

use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::params::Param;
use crate::timing::{Retry, Span};

/// A parsed definition file. The YAML `kind` key selects the variant.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind")]
pub enum Definition {
    /// Streaming dataflow (`*.pipeline.yaml`).
    Pipeline(Pipeline),
    /// Control flow orchestration (`*.workflow.yaml`).
    Workflow(Workflow),
}

/// Dataflow graph: records stream from node to node along links.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Pipeline {
    /// Format version, must equal [`crate::API_VERSION`].
    pub api_version: String,
    /// Human name shown in Studio and run history.
    pub name: String,
    /// One-line summary shown under the name in Studio lists.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Free-form labels for search and filtering in Studio.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    /// Named parameters, overridable per run. See [`crate::params`].
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub params: BTreeMap<String, Param>,
    /// Longest the whole run may take when this file is run on its own
    /// (`smeltd run`, `POST /api/v1/runs`): past it the run stops like a
    /// cancel and reports `timed_out`. A timeout given for the run wins; run
    /// as a child, a parent task's `timeout` bounds it instead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<Span>,
    /// Execution engine mode: `streaming` (default row-batch graph),
    /// `columnar` (DataFusion with SQL pushdown), or `auto` (uses columnar
    /// when eligible, otherwise falls back to streaming).
    #[serde(default, skip_serializing_if = "is_default")]
    pub execution_mode: ExecutionMode,
    /// Processing steps. Ids must be unique.
    pub nodes: Vec<Node>,
    /// Record channels between nodes.
    #[serde(default)]
    pub links: Vec<Link>,
    /// Canvas positions by node id. Kept separate so logic diffs stay clean.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub layout: BTreeMap<String, [f64; 2]>,
    /// Sticky notes on the canvas. Documentation only: runs ignore them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<Note>,
}

/// One processing step inside a pipeline.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct Node {
    /// Unique id within the pipeline. Links refer to it.
    pub id: String,
    /// Registry id of the node implementation (e.g. `generate_records`).
    #[serde(rename = "type")]
    pub node_type: String,
    /// How many instances run side by side. They share the incoming records,
    /// so each record is handled by exactly one of them.
    #[serde(default = "one", skip_serializing_if = "is_one")]
    #[schemars(range(min = 1))]
    pub copies: u32,
    /// How records leave when several links share an output.
    #[serde(default, skip_serializing_if = "is_default")]
    pub movement: Movement,
    /// Fields whose values pick the copy each record goes to: records with
    /// the same values always reach the same copy. Empty: copies share the
    /// records in arrival order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub partition_by: Vec<String>,
    /// Node-specific config, validated against the node's JSON Schema.
    #[serde(flatten)]
    pub config: BTreeMap<String, serde_json::Value>,
}

/// Default for [`Node::copies`].
fn one() -> u32 {
    1
}

/// Leaves `copies: 1` out of written files.
#[allow(clippy::trivially_copy_pass_by_ref)] // serde passes a reference
fn is_one(n: &u32) -> bool {
    *n == 1
}

/// Leaves default values out of written files.
fn is_default<T: Default + PartialEq>(v: &T) -> bool {
    *v == T::default()
}

/// Execution engine mode for a [`Pipeline`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMode {
    /// Default streaming dataflow graph (one task per node).
    #[default]
    Streaming,
    /// Columnar DataFusion execution with SQL predicate/projection pushdown.
    Columnar,
    /// Uses DataFusion columnar execution when the pipeline is eligible and
    /// falls back to streaming otherwise.
    Auto,
}

/// How a node hands records to the links leaving one output.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Movement {
    /// Every link gets every record.
    #[default]
    Copy,
    /// Links take turns: each batch of records goes to one link only.
    Distribute,
}

/// Directed record channel between two nodes.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Link {
    /// Source node id.
    pub from: String,
    /// Target node id.
    pub to: String,
    /// Named output port, for nodes with several outputs (e.g. `true` / `false`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<String>,
    /// Named input of the target node (an info stream, e.g. the `lookup`
    /// records of a lookup node). Omitted for the target's main input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<String>,
    /// Whether the link carries normal records or rejected ones.
    #[serde(default)]
    pub kind: LinkKind,
}

/// Which records travel on a [`Link`].
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum LinkKind {
    /// Normal output records.
    #[default]
    Main,
    /// Records the source node rejected (error handling).
    Error,
}

/// Control-flow graph: tasks run one after another along edges.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Workflow {
    /// Format version, must equal [`crate::API_VERSION`].
    pub api_version: String,
    /// Human name shown in Studio and run history.
    pub name: String,
    /// One-line summary shown under the name in Studio lists.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Free-form labels for search and filtering in Studio.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    /// Named parameters, overridable per run. See [`crate::params`].
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub params: BTreeMap<String, Param>,
    /// Longest the whole run may take when this file is run on its own
    /// (`smeltd run`, `POST /api/v1/runs`): past it the run stops like a
    /// cancel and reports `timed_out`. A timeout given for the run wins; run
    /// as a child, a parent task's `timeout` bounds it instead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<Span>,
    /// Units of work. Ids must be unique.
    pub tasks: Vec<Task>,
    /// Ordering and conditions between tasks.
    #[serde(default)]
    pub edges: Vec<Edge>,
    /// Canvas positions by task id.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub layout: BTreeMap<String, [f64; 2]>,
    /// Sticky notes on the canvas. Documentation only: runs ignore them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<Note>,
}

/// A sticky note on the canvas: free text placed beside the steps, to explain
/// a part of the graph. It never changes what a run does.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Note {
    /// The note's text (plain, may span lines).
    pub text: String,
    /// Canvas position `[x, y]` of the note's top-left corner.
    pub at: [f64; 2],
}

/// One unit of work inside a workflow.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct Task {
    /// Unique id within the workflow. Edges refer to it.
    pub id: String,
    /// Registry id of the task implementation (e.g. `run_pipeline`).
    #[serde(rename = "type")]
    pub task_type: String,
    /// Run the task once per record of the previous task's result, one
    /// record at a time, stopping at the first run that fails.
    #[serde(default, skip_serializing_if = "is_default")]
    pub for_each_record: bool,
    /// Longest one try of the task may take; past it the try is stopped
    /// and counts as failed. Per record with `for_each_record`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<Span>,
    /// Runs the task again when a try fails (a stopped run never retries).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<Retry>,
    /// Task-specific config, validated against the task's JSON Schema.
    #[serde(flatten)]
    pub config: BTreeMap<String, serde_json::Value>,
}

/// Directed transition between two tasks.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Edge {
    /// Source task id.
    pub from: String,
    /// Target task id.
    pub to: String,
    /// When the transition fires, based on the source task's outcome.
    #[serde(default)]
    pub when: EdgeCondition,
}

/// Condition on an [`Edge`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum EdgeCondition {
    /// Fires whatever the outcome.
    #[default]
    Always,
    /// Fires only if the source task succeeded.
    OnSuccess,
    /// Fires only if the source task failed.
    OnFailure,
}

impl EdgeCondition {
    /// Whether an edge with this condition fires after a task that
    /// succeeded (`true`) or failed (`false`).
    pub fn fires(self, succeeded: bool) -> bool {
        match self {
            Self::Always => true,
            Self::OnSuccess => succeeded,
            Self::OnFailure => !succeeded,
        }
    }
}

impl Definition {
    /// Declared run parameters of either kind.
    pub fn params(&self) -> &BTreeMap<String, Param> {
        match self {
            Self::Pipeline(p) => &p.params,
            Self::Workflow(w) => &w.params,
        }
    }

    /// Display name of the pipeline or workflow.
    pub fn name(&self) -> &str {
        match self {
            Self::Pipeline(p) => &p.name,
            Self::Workflow(w) => &w.name,
        }
    }

    /// Lowercase kind (`"pipeline"` / `"workflow"`), used in reports and logs.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Pipeline(_) => "pipeline",
            Self::Workflow(_) => "workflow",
        }
    }

    /// Number of executable steps (nodes or tasks).
    pub fn step_count(&self) -> usize {
        match self {
            Self::Pipeline(p) => p.nodes.len(),
            Self::Workflow(w) => w.tasks.len(),
        }
    }

    /// Longest the whole run may take (`timeout:` at the root), if set.
    pub fn timeout(&self) -> Option<std::time::Duration> {
        match self {
            Self::Pipeline(p) => p.timeout,
            Self::Workflow(w) => w.timeout,
        }
        .map(|s| s.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::{PIPELINE, WORKFLOW};

    /// Parses a fixture without validation. These tests focus on the serde shape.
    fn raw(src: &str) -> Definition {
        Definition::parse(src).expect("fixture parses")
    }

    /// Accessors report the right name, kind and step count for both kinds.
    #[test]
    fn accessors_cover_both_kinds() {
        let p = raw(PIPELINE);
        assert_eq!(
            (p.name(), p.kind(), p.step_count()),
            ("demo", "pipeline", 2)
        );
        let w = raw(WORKFLOW);
        assert_eq!(
            (w.name(), w.kind(), w.step_count()),
            ("nightly", "workflow", 2)
        );
    }

    /// Unknown keys on a node end up in `config` instead of being dropped.
    #[test]
    fn node_config_is_flattened() {
        let Definition::Pipeline(p) = raw(PIPELINE) else {
            panic!("expected pipeline")
        };
        assert_eq!(p.nodes[0].node_type, "generate_records");
        assert_eq!(p.nodes[0].config.get("limit"), Some(&serde_json::json!(3)));
        assert!(p.nodes[1].config.is_empty());
    }

    /// Omitted optional keys take their documented defaults.
    #[test]
    fn defaults_apply() {
        let Definition::Pipeline(p) = raw(PIPELINE) else {
            panic!("expected pipeline")
        };
        assert_eq!(p.links[0].kind, LinkKind::Main);
        assert!(p.links[0].port.is_none() && p.links[0].input.is_none());
        assert!(p.params.is_empty() && p.layout.is_empty() && p.tags.is_empty());
        assert!(p.description.is_none());

        let edge: Edge = serde_saphyr::from_str("{ from: a, to: b }").expect("edge");
        assert_eq!(edge.when, EdgeCondition::Always);
    }

    /// Explicit enum values parse from snake_case.
    #[test]
    fn enums_parse_snake_case() {
        let link: Link =
            serde_saphyr::from_str("{ from: a, to: b, kind: error, port: x, input: y }")
                .expect("link");
        assert_eq!(link.kind, LinkKind::Error);
        assert_eq!(link.port.as_deref(), Some("x"));
        assert_eq!(link.input.as_deref(), Some("y"));
        let Definition::Workflow(w) = raw(WORKFLOW) else {
            panic!("expected workflow")
        };
        assert_eq!(w.edges[0].when, EdgeCondition::OnSuccess);
        assert!(serde_saphyr::from_str::<Edge>("{ from: a, to: b, when: sometimes }").is_err());
    }

    /// An unknown `kind`, a missing `nodes` list or an unknown key is a parse error.
    #[test]
    fn rejects_unknown_kind_and_missing_steps() {
        assert!(Definition::parse(&PIPELINE.replace("Pipeline", "Job")).is_err());
        let no_nodes = "apiVersion: smeltd/v1\nkind: Pipeline\nname: x\n";
        assert!(Definition::parse(no_nodes).is_err());
        assert!(serde_saphyr::from_str::<Link>("{ from: a, to: b, prot: x }").is_err());
        assert!(serde_saphyr::from_str::<Edge>("{ from: a, to: b, wen: always }").is_err());
    }

    /// Metadata keys and params parse on both kinds and are exposed via `params()`.
    #[test]
    fn reads_metadata_and_params() {
        let extra = "description: Daily load\ntags: [sales, daily]\nparams:\n  A: x\n";
        let Definition::Pipeline(p) = raw(&format!("{PIPELINE}{extra}")) else {
            panic!("expected pipeline")
        };
        assert_eq!(p.description.as_deref(), Some("Daily load"));
        assert_eq!(p.tags, ["sales", "daily"]);
        let w = raw(&format!("{WORKFLOW}{extra}"));
        assert_eq!(w.params()["A"].default, Some(serde_json::json!("x")));
    }

    /// `copies` and `movement` default to 1 / copy, are not part of `config`,
    /// and are written back only when set to something else.
    #[test]
    fn copies_and_movement() {
        let n: Node = serde_saphyr::from_str("{ id: a, type: x }").expect("node");
        assert_eq!((n.copies, n.movement), (1, Movement::Copy));
        let json = serde_json::to_value(&n).expect("serialise");
        assert!(json.get("copies").is_none() && json.get("movement").is_none());

        let n: Node = serde_saphyr::from_str("{ id: a, type: x, copies: 3, movement: distribute }")
            .expect("node");
        assert_eq!((n.copies, n.movement), (3, Movement::Distribute));
        assert!(n.config.is_empty());
        let json = serde_json::to_value(&n).expect("serialise");
        assert_eq!(
            (json["copies"].clone(), json["movement"].clone()),
            (3.into(), "distribute".into())
        );
        assert!(serde_saphyr::from_str::<Node>("{ id: a, type: x, movement: shuffle }").is_err());
    }

    /// `partition_by` is its own key, not config, and is left out when empty.
    #[test]
    fn partition_by() {
        let n: Node = serde_saphyr::from_str("{ id: a, type: x }").expect("node");
        assert!(n.partition_by.is_empty());
        let json = serde_json::to_value(&n).expect("serialise");
        assert!(json.get("partition_by").is_none());
        let n: Node = serde_saphyr::from_str("{ id: a, type: x, copies: 2, partition_by: [k, j] }")
            .expect("node");
        assert_eq!(n.partition_by, ["k", "j"]);
        assert!(n.config.is_empty());
        let json = serde_json::to_value(&n).expect("serialise");
        assert_eq!(json["partition_by"], serde_json::json!(["k", "j"]));
    }

    /// Each condition fires on the outcomes it names.
    #[test]
    fn edge_conditions_fire() {
        let fires = |c: EdgeCondition| (c.fires(true), c.fires(false));
        assert_eq!(fires(EdgeCondition::Always), (true, true));
        assert_eq!(fires(EdgeCondition::OnSuccess), (true, false));
        assert_eq!(fires(EdgeCondition::OnFailure), (false, true));
    }

    /// `for_each_record` defaults to off, isn't config, and is written only when on.
    #[test]
    fn for_each_record_is_a_task_key() {
        let t: Task = serde_saphyr::from_str("{ id: a, type: x }").expect("task");
        assert!(!t.for_each_record);
        assert!(
            serde_json::to_value(&t)
                .expect("json")
                .get("for_each_record")
                .is_none()
        );
        let t: Task = serde_saphyr::from_str("{ id: a, type: x, for_each_record: true, n: 1 }")
            .expect("task");
        assert!(t.for_each_record);
        assert_eq!(t.config.len(), 1);
        assert_eq!(
            serde_json::to_value(&t).expect("json")["for_each_record"],
            true
        );
    }

    /// Serialising omits an empty layout and keeps camelCase `apiVersion`.
    #[test]
    fn serialises_camel_case_and_skips_empty_layout() {
        let json = serde_json::to_value(raw(PIPELINE)).expect("serialise");
        assert_eq!(json["kind"], "Pipeline");
        assert_eq!(json["apiVersion"], "smeltd/v1");
        for key in ["layout", "notes", "params", "tags", "description"] {
            assert!(json.get(key).is_none(), "{key} should be skipped");
        }
    }
    /// Notes read as text plus position on both kinds, and refuse unknown keys.
    #[test]
    fn notes_parse_on_both_kinds() {
        let note = |src: &str| -> Vec<Note> {
            match raw(src) {
                Definition::Pipeline(p) => p.notes,
                Definition::Workflow(w) => w.notes,
            }
        };
        let extra = "notes:\n  - { text: \"why\\nhow\", at: [10, -5.5] }\n";
        let want = vec![Note {
            text: "why\nhow".into(),
            at: [10.0, -5.5],
        }];
        assert_eq!(note(&format!("{PIPELINE}{extra}")), want);
        assert_eq!(note(&format!("{WORKFLOW}{extra}")), want);
        assert!(serde_saphyr::from_str::<Note>("{ text: a, at: [1, 2], color: red }").is_err());
        assert!(serde_saphyr::from_str::<Note>("{ text: a }").is_err());
    }
}
