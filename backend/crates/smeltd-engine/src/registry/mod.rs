//! Node and task registry: the single list of step types the engine knows.
//!
//! Each step type declares a typed config ([`NodeSpec`] / [`TaskSpec`]). From
//! that one declaration the registry derives:
//! - config checking with a plain message and a precise key path
//!   ([`Registry::check_node_config`]),
//! - the JSON Schema of the whole file format ([`Registry::json_schema`]), used by
//!   `smeltd schema`, editors, and Studio's config forms.
//!
//! Sub-modules: [`spec`] has the traits, [`schema`] composes the JSON Schema,
//! [`check`] validates a whole definition against the registry.

mod check;
mod schema;
mod spec;

use std::collections::BTreeMap;

use schemars::{JsonSchema, SchemaGenerator};
use serde::de::DeserializeOwned;
use smeltd_core::{Diagnostic, KeyPath};
use smeltd_spec::{shape, suggest};

pub use spec::{NodeSpec, TaskSpec};

/// Config map of a node or task, as parsed from YAML (every key except `id`/`type`).
pub type ConfigMap = BTreeMap<String, serde_json::Value>;

/// Type-erased handle to one registered step type. Plain `fn` pointers keep it
/// `Copy` and allocation-free; the generic work happens at registration time.
#[derive(Clone, Copy)]
struct Entry {
    /// Deserialises a config map into the step's `Config` type and reports the first problem.
    check: fn(&ConfigMap) -> Result<(), Diagnostic>,
    /// Adds the config's schema to the generator and returns a reference to it.
    schema: fn(&mut SchemaGenerator) -> schemars::Schema,
    /// Named output ports (nodes only, see [`NodeSpec::OUTPUTS`]).
    outputs: &'static [&'static str],
}

impl Entry {
    /// Builds the entry for config type `C` with the given output ports.
    fn of<C: DeserializeOwned + JsonSchema>(outputs: &'static [&'static str]) -> Self {
        Self {
            check: check_config::<C>,
            schema: |g| g.subschema_for::<C>(),
            outputs,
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
        Self::default()
    }

    /// Adds node type `N`.
    ///
    /// # Panics
    /// If a node with the same [`NodeSpec::TYPE`] is already registered. That is a
    /// programming error that the registry tests catch, not a runtime condition.
    pub fn register_node<N: NodeSpec>(&mut self) -> &mut Self {
        insert_unique(
            &mut self.nodes,
            "node",
            N::TYPE,
            Entry::of::<N::Config>(N::OUTPUTS),
        );
        self
    }

    /// Adds task type `T`.
    ///
    /// # Panics
    /// If a task with the same [`TaskSpec::TYPE`] is already registered.
    pub fn register_task<T: TaskSpec>(&mut self) -> &mut Self {
        insert_unique(
            &mut self.tasks,
            "task",
            T::TYPE,
            Entry::of::<T::Config>(&[]),
        );
        self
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
    let Some(entry) = map.get(ty) else {
        return Err(Diagnostic::error(format!(
            "{what} \"{id}\" has an unknown type \"{ty}\".{}",
            suggest::hint(ty, map.keys().copied())
        ))
        .with_detail(format!("unknown {} type `{ty}`", what.to_lowercase()))
        .at_step(id)
        .at_path(KeyPath::root().key("type")));
    };
    (entry.check)(config).map_err(|d| {
        let detail = d.detail.clone().unwrap_or_default();
        Diagnostic {
            summary: format!("{what} \"{id}\": {}", d.summary),
            detail: Some(format!("{} `{id}` ({ty}): {detail}", what.to_lowercase())),
            ..d
        }
        .at_step(id)
    })
}

/// Deserialises `config` as `C`, describing the first mismatch in plain words
/// with its key path relative to the step (e.g. `fields[0].type`).
fn check_config<C: DeserializeOwned>(config: &ConfigMap) -> Result<(), Diagnostic> {
    // Validation runs once per definition load, not per record, so the clone is fine.
    let value = serde_json::Value::Object(config.clone().into_iter().collect());
    shape::from_json::<C>(value).map(drop)
}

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

    /// The built-in registry starts empty until the first nodes land.
    #[test]
    fn builtin_lists_types() {
        let r = Registry::builtin();
        assert_eq!(r.node_types().count(), 0);
        assert_eq!(r.task_types().count(), 0);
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
