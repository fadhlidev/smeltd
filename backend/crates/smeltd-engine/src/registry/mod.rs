//! Node and task registry: the single list of step types the engine knows.
//!
//! Each step type declares a typed config ([`NodeSpec`] / [`TaskSpec`]). From
//! that one declaration the registry derives:
//! - config checking with a plain message and a precise key path
//!   ([`Registry::check_node_config`]),
//! - runnable nodes for the executor ([`Registry::build_node`]),
//! - the JSON Schema of the whole file format ([`Registry::json_schema`]), used by
//!   `smeltd schema`, editors, and Studio's config forms.
//!
//! Sub-modules: [`spec`] has the traits, [`schema`] composes the JSON Schema,
//! [`check`] validates a whole definition against the registry.

mod category;
mod check;
mod describe;
mod schema;
mod spec;

use std::collections::BTreeMap;

use schemars::SchemaGenerator;
use serde::de::DeserializeOwned;
use smeltd_core::{Diagnostic, KeyPath};
use smeltd_spec::{shape, suggest};

pub use category::Category;
pub use describe::{StepInfo, StepKind};
pub use spec::{NodeSpec, TaskSpec};

use std::sync::Arc;

use crate::pipeline::Node;
use crate::workflow::Task;

/// Config map of a node or task, as parsed from YAML (every key except `id`/`type`).
pub type ConfigMap = BTreeMap<String, serde_json::Value>;

/// Builds a runnable node from its raw config (see [`NodeSpec::build`]).
type BuildFn = fn(&ConfigMap) -> Result<Box<dyn Node>, Diagnostic>;

/// Builds a runnable task from its raw config (see [`TaskSpec::build`]).
type TaskBuildFn = fn(&ConfigMap) -> Result<Box<dyn Task>, Diagnostic>;

/// Output ports of a node for its raw config, `None` when the config doesn't read.
type OutputsFn = fn(&ConfigMap) -> Option<Vec<String>>;

/// Type-erased handle to one registered step type. Plain `fn` pointers keep it
/// `Copy` and allocation-free; the generic work happens at registration time.
#[derive(Clone, Copy)]
struct Entry {
    /// Reads a config map and reports the first problem. For nodes this is a
    /// full [`NodeSpec::build`], so value checks run while a file is checked.
    check: fn(&ConfigMap) -> Result<(), Diagnostic>,
    /// Builds the runnable node (nodes only).
    build: Option<BuildFn>,
    /// Builds the runnable task (tasks only).
    build_task: Option<TaskBuildFn>,
    /// Adds the config's schema to the generator and returns a reference to it.
    schema: fn(&mut SchemaGenerator) -> schemars::Schema,
    /// Named output ports for a config (nodes only, see [`NodeSpec::outputs`]).
    outputs: OutputsFn,
    /// Named extra inputs (nodes only, see [`NodeSpec::INPUTS`]).
    inputs: &'static [&'static str],
    /// Whether the node refuses `copies` above 1 (see [`NodeSpec::SINGLE_COPY`]).
    single_copy: bool,
    /// Whether each plain link into the node gets its own stream (see [`NodeSpec::SEPARATE_INPUTS`]).
    separate_inputs: bool,
    /// Ports declared up front (see [`NodeSpec::OUTPUTS`]); config-dependent
    /// ports come from `outputs` instead.
    static_outputs: &'static [&'static str],
    /// Palette group (see [`NodeSpec::CATEGORY`]).
    category: Category,
    /// Lucide icon name (see [`NodeSpec::ICON`]).
    icon: &'static str,
    /// One-paragraph summary (see [`NodeSpec::DESCRIPTION`]).
    description: &'static str,
    /// YAML snippet of one step entry (see [`NodeSpec::EXAMPLE`]).
    example: &'static str,
    /// Standalone JSON Schema of the config, `$defs` included.
    config_schema: fn() -> serde_json::Value,
}

impl Entry {
    /// Builds the entry for node type `N`.
    fn node<N: NodeSpec>() -> Self {
        Self {
            check: |config| build_node::<N>(config).map(drop),
            build: Some(build_node::<N>),
            build_task: None,
            schema: |g| g.subschema_for::<N::Config>(),
            outputs: |config| {
                read_config::<N::Config>(config)
                    .ok()
                    .map(|c| N::outputs(&c))
            },
            inputs: N::INPUTS,
            single_copy: N::SINGLE_COPY,
            separate_inputs: N::SEPARATE_INPUTS,
            static_outputs: N::OUTPUTS,
            category: N::CATEGORY,
            icon: N::ICON,
            description: N::DESCRIPTION,
            example: N::EXAMPLE,
            config_schema: describe::config_schema::<N::Config>,
        }
    }

    /// Builds the entry for task type `T`.
    fn task<T: TaskSpec>() -> Self {
        Self {
            check: |config| build_task::<T>(config).map(drop),
            build: None,
            build_task: Some(build_task::<T>),
            schema: |g| g.subschema_for::<T::Config>(),
            outputs: |_| Some(Vec::new()),
            inputs: &[],
            single_copy: false,
            separate_inputs: false,
            static_outputs: &[],
            category: T::CATEGORY,
            icon: T::ICON,
            description: T::DESCRIPTION,
            example: T::EXAMPLE,
            config_schema: describe::config_schema::<T::Config>,
        }
    }
}

/// Lookup table from `type:` id to step implementation, one table each for
/// pipeline nodes and workflow tasks (the two namespaces are independent).
#[derive(Default, Clone)]
pub struct Registry {
    /// Pipeline node types by id.
    nodes: BTreeMap<&'static str, Entry>,
    /// Workflow task types by id.
    tasks: BTreeMap<&'static str, Entry>,
}

impl Registry {
    /// Every step type that ships with smeltd. Nodes register here as they land.
    pub fn builtin() -> Self {
        let mut r = Self::default();
        crate::nodes::register(&mut r);
        crate::tasks::register(&mut r);
        r
    }

    /// Adds node type `N`.
    ///
    /// # Panics
    /// If a node with the same [`NodeSpec::TYPE`] is already registered. That is a
    /// programming error that the registry tests catch, not a runtime condition.
    pub fn register_node<N: NodeSpec>(&mut self) -> &mut Self {
        insert_unique(&mut self.nodes, "node", N::TYPE, Entry::node::<N>());
        self
    }

    /// Adds task type `T`.
    ///
    /// # Panics
    /// If a task with the same [`TaskSpec::TYPE`] is already registered.
    pub fn register_task<T: TaskSpec>(&mut self) -> &mut Self {
        insert_unique(&mut self.tasks, "task", T::TYPE, Entry::task::<T>());
        self
    }

    /// Output ports of a node of `node_type` with this config, as links must
    /// name them. Empty means one unnamed output; `None` when the type is
    /// unknown or the config doesn't read.
    pub fn node_outputs(&self, node_type: &str, config: &ConfigMap) -> Option<Vec<String>> {
        (self.nodes.get(node_type)?.outputs)(config)
    }

    /// True when `node_type` keeps each plain link into it as its own input
    /// stream (see [`NodeSpec::SEPARATE_INPUTS`]).
    pub(crate) fn separate_inputs(&self, node_type: &str) -> bool {
        self.nodes.get(node_type).is_some_and(|e| e.separate_inputs)
    }

    /// Registered node type ids, sorted.
    pub fn node_types(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.nodes.keys().copied()
    }

    /// Registered task type ids, sorted.
    pub fn task_types(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.tasks.keys().copied()
    }

    /// Checks that `node_type` exists and that `config` deserialises into its config type.
    /// The problem's key path is relative to the node (`type`, `times`, `fields[0].name`).
    ///
    /// # Errors
    /// A [`Diagnostic`] for an unregistered type (with a "did you mean" hint) or
    /// the first config key that doesn't fit.
    pub fn check_node_config(
        &self,
        id: &str,
        node_type: &str,
        config: &ConfigMap,
    ) -> Result<(), Diagnostic> {
        check_in(&self.nodes, "Node", id, node_type, config)
    }

    /// Builds the runnable node for `node_type` from its config.
    ///
    /// # Errors
    /// Same as [`Registry::check_node_config`].
    pub fn build_node(
        &self,
        id: &str,
        node_type: &str,
        config: &ConfigMap,
    ) -> Result<Box<dyn Node>, Diagnostic> {
        let entry = lookup(&self.nodes, "Node", id, node_type)?;
        let build = entry.build.expect("node entries always have a build fn");
        build(config).map_err(|d| in_step(d, "Node", id, node_type))
    }

    /// Same as [`Registry::check_node_config`], for workflow tasks.
    ///
    /// # Errors
    /// Same as [`Registry::check_node_config`].
    pub fn check_task_config(
        &self,
        id: &str,
        task_type: &str,
        config: &ConfigMap,
    ) -> Result<(), Diagnostic> {
        check_in(&self.tasks, "Task", id, task_type, config)
    }

    /// Builds the runnable task for `task_type` from its config.
    ///
    /// # Errors
    /// Same as [`Registry::check_task_config`].
    pub fn build_task(
        &self,
        id: &str,
        task_type: &str,
        config: &ConfigMap,
    ) -> Result<Arc<dyn Task>, Diagnostic> {
        let entry = lookup(&self.tasks, "Task", id, task_type)?;
        let build = entry
            .build_task
            .expect("task entries always have a build fn");
        build(config)
            .map(Arc::from)
            .map_err(|d| in_step(d, "Task", id, task_type))
    }

    /// JSON Schema (draft 2020-12) of the whole file format, with every registered
    /// node and task config wired in by `type`.
    pub fn json_schema(&self) -> serde_json::Value {
        schema::compose(&self.nodes, &self.tasks)
    }
}

/// Inserts `entry` under `id`, panicking on duplicates (see `register_*`).
fn insert_unique(
    map: &mut BTreeMap<&'static str, Entry>,
    what: &str,
    id: &'static str,
    entry: Entry,
) {
    let previous = map.insert(id, entry);
    assert!(previous.is_none(), "{what} type `{id}` registered twice");
}

/// Shared body of the two `check_*_config` methods. `what` is `Node` or `Task`.
fn check_in(
    map: &BTreeMap<&'static str, Entry>,
    what: &str,
    id: &str,
    ty: &str,
    config: &ConfigMap,
) -> Result<(), Diagnostic> {
    let entry = lookup(map, what, id, ty)?;
    (entry.check)(config).map_err(|d| in_step(d, what, id, ty))
}

/// Finds `ty` in `map`, or explains that it doesn't exist with a "did you mean" hint.
fn lookup<'m>(
    map: &'m BTreeMap<&'static str, Entry>,
    what: &str,
    id: &str,
    ty: &str,
) -> Result<&'m Entry, Diagnostic> {
    map.get(ty).ok_or_else(|| {
        Diagnostic::error(format!(
            "{what} \"{id}\" has an unknown type \"{ty}\".{}",
            suggest::hint(ty, map.keys().copied())
        ))
        .with_detail(format!("unknown {} type `{ty}`", what.to_lowercase()))
        .at_step(id)
        .at_path(KeyPath::root().key("type"))
    })
}

/// Prefixes a config problem with the step it belongs to, in summary and detail.
fn in_step(d: Diagnostic, what: &str, id: &str, ty: &str) -> Diagnostic {
    let detail = d.detail.clone().unwrap_or_default();
    Diagnostic {
        summary: format!("{what} \"{id}\": {}", d.summary),
        detail: Some(format!("{} `{id}` ({ty}): {detail}", what.to_lowercase())),
        ..d
    }
    .at_step(id)
}

/// Reads `config` as `N::Config` and builds the node from it.
fn build_node<N: NodeSpec>(config: &ConfigMap) -> Result<Box<dyn Node>, Diagnostic> {
    N::build(read_config::<N::Config>(config)?)
}

/// Reads `config` as `T::Config` and builds the task from it.
fn build_task<T: TaskSpec>(config: &ConfigMap) -> Result<Box<dyn Task>, Diagnostic> {
    T::build(read_config::<T::Config>(config)?)
}

/// Deserialises `config` as `C`, describing the first mismatch in plain words
/// with its key path relative to the step (e.g. `fields[0].type`).
fn read_config<C: DeserializeOwned>(config: &ConfigMap) -> Result<C, Diagnostic> {
    // Runs once per node per load, not per record, so the clone is fine.
    let value = serde_json::Value::Object(config.clone().into_iter().collect());
    shape::from_json::<C>(value)
}

#[cfg(test)]
mod bench_coverage;
#[cfg(test)]
pub(crate) mod test_steps;

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::test_steps::{Echo, Repeat, Wait, registry};
    use super::*;

    /// Turns a JSON object literal into a config map.
    fn cfg(v: serde_json::Value) -> ConfigMap {
        serde_json::from_value(v).expect("object")
    }

    /// The built-in registry lists every shipped node and task type.
    #[test]
    fn builtin_lists_types() {
        let r = Registry::builtin();
        assert_eq!(
            r.node_types().collect::<Vec<_>>(),
            [
                "abort_pipeline",
                "add_a_checksum",
                "add_constants",
                "add_sequence",
                "analytic_query",
                "append_streams",
                "blocking",
                "calculator",
                "call_db_procedure",
                "clone_record",
                "combination_lookup_update",
                "concat_fields",
                "csv_file_input",
                "data_grid",
                "data_validator",
                "database_join",
                "database_lookup",
                "delete",
                "detect_empty_stream",
                "dimension_lookup_update",
                "dummy",
                "dynamic_sql_record",
                "excel_input",
                "excel_output",
                "execute_record_sql_script",
                "execute_sql_script",
                "extract_to_records",
                "filter_records",
                "fixed_file_input",
                "formula",
                "from_result",
                "generate_records",
                "get_data_from_xml",
                "get_file_names",
                "get_files_from_result",
                "get_system_info",
                "get_variables",
                "group_by",
                "hierarchical_json_input",
                "hierarchical_json_output",
                "http_client",
                "http_post",
                "identify_last_record_in_a_stream",
                "if_null",
                "javascript",
                "join_records_cartesian_product",
                "json_input",
                "json_output",
                "kafka_consumer",
                "kafka_producer",
                "memory_group_by",
                "merge_join",
                "merge_records_diff",
                "mysql_bulk_loader",
                "null_if",
                "number_range",
                "parquet_input",
                "parquet_output",
                "pipeline_executor",
                "postgresql_bulk_loader",
                "python_executor",
                "record_denormaliser",
                "record_normaliser",
                "regex_evaluation",
                "replace_in_string",
                "rest_client_step",
                "s3_csv_input",
                "s3_file_output",
                "select_values",
                "set_files_in_result",
                "set_variables",
                "sort",
                "sorted_merge",
                "split_field_to_records",
                "split_fields",
                "stream_lookup",
                "string_operations",
                "sub_pipeline",
                "sub_pipeline_input",
                "sub_pipeline_output",
                "sub_pipeline_simple",
                "switch",
                "synchronize_after_merge",
                "table_compare",
                "table_input",
                "table_output",
                "template_injection",
                "text_file_input",
                "text_file_output",
                "to_result",
                "unique_rows_hash",
                "unique_rows_sorted",
                "update",
                "upsert",
                "value_mapper",
                "wait_for_nodes",
                "workflow_executor",
                "write_to_log",
                "xml_output",
                "zip_file",
            ]
        );
        assert_eq!(
            r.task_types().collect::<Vec<_>>(),
            [
                "abort",
                "add_filenames_to_result",
                "bulk_load_into_snowflake",
                "check_connections",
                "check_if_a_folder_is_empty",
                "check_webservice_availability",
                "columns_exist_in_a_table",
                "copy_files",
                "create_a_folder",
                "create_file",
                "decrypt_files_with_pgp",
                "delete_file",
                "delete_files",
                "delete_folders",
                "dummy",
                "encrypt_files_with_pgp",
                "evaluate_files_metrics",
                "evaluate_records_number_in_a_table",
                "file_exists",
                "files_exist",
                "get_a_file_with_ftp",
                "get_a_file_with_sftp",
                "get_mails_pop3_imap",
                "http",
                "javascript",
                "mail",
                "move_files",
                "ping_a_host",
                "process_result_filenames",
                "put_a_file_with_ftp",
                "put_a_file_with_sftp",
                "run_pipeline",
                "run_workflow",
                "set_variables",
                "shell",
                "simple_evaluation",
                "sql",
                "start",
                "success",
                "table_exists",
                "truncate_tables",
                "unzip_file",
                "wait_for",
                "wait_for_file",
                "wait_for_sql",
                "write_to_file",
                "zip_file",
            ]
        );
    }

    /// Build checks run while checking, with the step prefix and relative path.
    #[test]
    fn checks_run_build() {
        let r = registry();
        let d = r
            .check_node_config("r", "repeat", &cfg(json!({ "times": 0 })))
            .expect_err("zero");
        assert_eq!(d.summary, "Node \"r\": \"times\" must be at least 1.");
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("times")
        );
        assert!(r.build_node("e", "echo", &ConfigMap::new()).is_ok());
        assert!(r.build_node("e", "nope", &ConfigMap::new()).is_err());
        assert!(
            r.build_node("r", "repeat", &cfg(json!({ "times": 0 })))
                .is_err()
        );
    }

    /// Registered types are listed sorted, per namespace.
    #[test]
    fn lists_registered_types() {
        let r = registry();
        assert_eq!(
            r.node_types().collect::<Vec<_>>(),
            ["branch", "echo", "repeat"]
        );
        assert_eq!(r.task_types().collect::<Vec<_>>(), ["wait"]);
    }

    /// Valid configs pass, including omitted optional keys.
    #[test]
    fn accepts_valid_configs() {
        let r = registry();
        r.check_node_config("a", "echo", &ConfigMap::new())
            .expect("defaults");
        r.check_node_config("b", "repeat", &cfg(json!({ "times": 3, "label": "x" })))
            .expect("repeat");
        r.check_task_config("w", "wait", &cfg(json!({ "seconds": 1.5 })))
            .expect("wait");
    }

    /// A bad value is reported in plain words, with the step id and the key path.
    #[test]
    fn reports_key_path_on_bad_config() {
        let d = registry()
            .check_node_config("gen", "repeat", &cfg(json!({ "times": "many" })))
            .expect_err("bad");
        assert_eq!(
            d.summary,
            "Node \"gen\": \"times\" must be a whole number of 0 or more, but it is the text \"many\"."
        );
        assert!(
            d.detail
                .as_deref()
                .is_some_and(|s| s.starts_with("node `gen` (repeat): times: ")),
            "{d:?}"
        );
        assert_eq!(d.location.step.as_deref(), Some("gen"));
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("times")
        );
    }

    /// Typos are caught: configs reject unknown keys and suggest the right one.
    #[test]
    fn rejects_unknown_keys() {
        let d = registry()
            .check_node_config("e", "echo", &cfg(json!({ "prefx": "x" })))
            .expect_err("typo");
        assert_eq!(
            d.summary,
            "Node \"e\": Unknown key \"prefx\". Did you mean \"prefix\"?"
        );
        assert!(
            d.detail.as_deref().is_some_and(|s| s.contains("prefx")),
            "{d:?}"
        );
    }

    /// Missing required keys are reported.
    #[test]
    fn rejects_missing_required_keys() {
        let d = registry()
            .check_node_config("r", "repeat", &ConfigMap::new())
            .expect_err("missing");
        assert_eq!(d.summary, "Node \"r\": Missing \"times\".");
    }

    /// Unknown types fail with a hint, and node and task namespaces don't leak into each other.
    #[test]
    fn unknown_types_are_rejected_per_namespace() {
        let r = registry();
        let d = r
            .check_node_config("x", "wait", &ConfigMap::new())
            .expect_err("task type");
        assert_eq!(d.summary, "Node \"x\" has an unknown type \"wait\".");
        assert_eq!(d.detail.as_deref(), Some("unknown node type `wait`"));
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("type")
        );
        let d = r
            .check_task_config("x", "echo", &ConfigMap::new())
            .expect_err("node type");
        assert!(d.summary.starts_with("Task \"x\" has an unknown type"));
        let d = r
            .check_node_config("x", "repaet", &ConfigMap::new())
            .expect_err("typo");
        assert!(d.summary.ends_with("Did you mean \"repeat\"?"), "{d:?}");
    }

    /// Registering the same id twice is a bug and panics loudly.
    #[test]
    #[should_panic(expected = "node type `echo` registered twice")]
    fn duplicate_registration_panics() {
        Registry::default()
            .register_node::<Echo>()
            .register_node::<Echo>();
    }

    /// Node and task ids live in separate namespaces, so sharing one is fine.
    #[test]
    fn same_id_in_both_namespaces_is_allowed() {
        let mut r = Registry::default();
        r.register_node::<Repeat>().register_task::<Wait>();
        assert_eq!(r.node_types().count() + r.task_types().count(), 2);
    }
}
