//! Human-facing description of registered step types, for `smeltd list`,
//! `smeltd describe` and Studio's palette.
//!
//! Everything here is derived from the [`NodeSpec`](super::NodeSpec) /
//! [`TaskSpec`](super::TaskSpec) declaration, so the docs can't drift from
//! what the engine accepts.

use schemars::JsonSchema;
use schemars::generate::SchemaSettings;
use serde::Serialize;
use utoipa::ToSchema;

use super::{Category, Entry, Registry};

/// Which namespace a step type lives in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum StepKind {
    /// Pipeline node (`nodes:` entry).
    Node,
    /// Workflow task (`tasks:` entry).
    Task,
}

impl StepKind {
    /// Lower-case word for messages (`node` / `task`).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Node => "node",
            Self::Task => "task",
        }
    }
}

/// Everything known about one step type, ready to print or serialise.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct StepInfo {
    /// Node or task.
    pub kind: StepKind,
    /// Registry id, the `type:` value.
    #[serde(rename = "type")]
    pub type_id: &'static str,
    /// Palette group.
    pub category: Category,
    /// Lucide icon name in kebab-case.
    pub icon: &'static str,
    /// One-paragraph summary.
    pub description: &'static str,
    /// Named info inputs (nodes only).
    pub inputs: &'static [&'static str],
    /// Named output ports declared up front. Empty means one unnamed output,
    /// or ports that depend on the config (e.g. switch cases).
    pub outputs: &'static [&'static str],
    /// Whether `copies` above 1 is refused.
    pub single_copy: bool,
    /// YAML snippet of one step entry.
    pub example: &'static str,
    /// JSON Schema (draft 2020-12) of the config keys. Keys that need more
    /// than a text box carry `x-smeltd-widget`: `field` (one incoming field),
    /// `fields` (a list of them), `sql`, `expression` (SQL over the record)
    /// or `connection` (a connection name).
    #[schema(value_type = Object)]
    pub config_schema: serde_json::Value,
}

impl StepInfo {
    /// First sentence of the description, for one-line listings.
    pub fn summary(&self) -> &'static str {
        first_sentence(self.description)
    }
}

impl Registry {
    /// Describes `type_id` in the `kind` namespace, `None` when unknown.
    pub fn describe(&self, kind: StepKind, type_id: &str) -> Option<StepInfo> {
        let (id, entry) = self.table(kind).get_key_value(type_id)?;
        Some(info(kind, id, entry))
    }

    /// Describes every registered type of `kind`, sorted by id.
    pub fn describe_all(&self, kind: StepKind) -> Vec<StepInfo> {
        self.table(kind)
            .iter()
            .map(|(id, entry)| info(kind, id, entry))
            .collect()
    }

    /// The lookup table of `kind`.
    fn table(&self, kind: StepKind) -> &std::collections::BTreeMap<&'static str, Entry> {
        match kind {
            StepKind::Node => &self.nodes,
            StepKind::Task => &self.tasks,
        }
    }
}

/// Builds the [`StepInfo`] of one registered entry.
fn info(kind: StepKind, id: &'static str, entry: &Entry) -> StepInfo {
    StepInfo {
        kind,
        type_id: id,
        category: entry.category,
        icon: entry.icon,
        description: entry.description,
        inputs: entry.inputs,
        outputs: entry.static_outputs,
        single_copy: entry.single_copy,
        example: entry.example,
        config_schema: (entry.config_schema)(),
    }
}

/// Standalone schema of config type `C`, with its own `$defs`.
pub(super) fn config_schema<C: JsonSchema>() -> serde_json::Value {
    SchemaSettings::draft2020_12()
        .into_generator()
        .into_root_schema_for::<C>()
        .to_value()
}

/// Text up to and including the first dot followed by whitespace (or the
/// whole text). Dots inside backtick spans (`a.b`) and of `e.g.` / `i.e.`
/// don't count.
fn first_sentence(text: &str) -> &str {
    let mut in_code = false;
    for (i, c) in text.char_indices() {
        match c {
            '`' => in_code = !in_code,
            '.' if !in_code
                && text[i + 1..].starts_with(char::is_whitespace)
                && !text[..=i].ends_with("e.g.")
                && !text[..=i].ends_with("i.e.") =>
            {
                return &text[..=i];
            }
            _ => {}
        }
    }
    text
}

#[cfg(test)]
mod tests {
    use super::super::ConfigMap;
    use super::super::test_steps::registry;
    use super::*;

    /// Every built-in type documents itself, and its example reads as one
    /// step entry of that type whose config passes the registry check.
    #[test]
    fn builtin_examples_read_and_build() {
        let r = Registry::builtin();
        let mut problems = Vec::new();
        for kind in [StepKind::Node, StepKind::Task] {
            for step in r.describe_all(kind) {
                if let Err(p) = check_example(&r, &step) {
                    problems.push(format!("{} {}: {p}", kind.as_str(), step.type_id));
                }
            }
        }
        assert!(problems.is_empty(), "{}", problems.join("\n"));
    }

    /// Checks one built-in step's docs and example, describing the first problem.
    fn check_example(r: &Registry, step: &StepInfo) -> Result<(), String> {
        if !step.summary().ends_with('.') {
            return Err(format!("summary {:?}", step.summary()));
        }
        let kebab = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-';
        if step.icon.is_empty() || !step.icon.chars().all(kebab) {
            return Err(format!(
                "icon {:?} is not a kebab-case icon name",
                step.icon
            ));
        }
        let options = serde_saphyr::options! { strict_booleans: true };
        let entries: Vec<serde_json::Value> =
            serde_saphyr::from_str_with_options(step.example, options)
                .map_err(|e| format!("not YAML: {e}"))?;
        let [entry] = entries.as_slice() else {
            return Err("example must hold one entry".into());
        };
        let mut config: ConfigMap =
            serde_json::from_value(entry.clone()).map_err(|e| e.to_string())?;
        let id = config.remove("id").ok_or("no id")?;
        let id = id.as_str().ok_or("id is not text")?;
        if config.remove("type") != Some(step.type_id.into()) {
            return Err("wrong type".into());
        }
        let checked = match step.kind {
            StepKind::Node => {
                config.remove("copies");
                r.check_node_config(id, step.type_id, &config)
            }
            StepKind::Task => {
                // The spec's own reading strips (and checks) every task key
                // that isn't config: `for_each_record`, `timeout`, `retry`.
                let task: smeltd_spec::Task =
                    serde_json::from_value(entry.clone()).map_err(|e| e.to_string())?;
                r.check_task_config(id, step.type_id, &task.config)
            }
        };
        checked.map_err(|d| d.summary)
    }

    /// A node type comes back with its ports, inputs and config schema.
    #[test]
    fn describes_a_node() {
        let mut r = registry();
        super::super::test_steps::register_extra(&mut r);
        let lookup = r.describe(StepKind::Node, "lookup").expect("lookup");
        assert_eq!(lookup.kind, StepKind::Node);
        assert_eq!(lookup.inputs, ["lookup"]);
        let branch = r.describe(StepKind::Node, "branch").expect("branch");
        assert_eq!(branch.outputs, ["yes", "no"]);
        let echo = r.describe(StepKind::Node, "echo").expect("echo");
        assert_eq!(
            echo.config_schema["properties"]["prefix"]["description"],
            "Text put before each message."
        );
    }

    /// The `x-smeltd-widget` value at `pointer` in `step`'s config schema
    /// (`$ref`s to `$defs` included, since the pointer names them).
    fn widget(r: &Registry, kind: StepKind, step: &str, pointer: &str) -> serde_json::Value {
        let info = r.describe(kind, step).expect(step);
        info.config_schema
            .pointer(&format!("{pointer}/x-smeltd-widget"))
            .cloned()
            .unwrap_or_default()
    }

    /// Keys Studio shows with a special editor say which one, through
    /// `x-smeltd-widget`; plain keys carry none.
    #[test]
    fn config_keys_carry_widget_hints() {
        let r = Registry::builtin();
        let (n, t) = (StepKind::Node, StepKind::Task);
        assert_eq!(widget(&r, n, "table_input", "/properties/sql"), "sql");
        assert_eq!(
            widget(&r, n, "sort", "/$defs/SortKey/properties/name"),
            "field"
        );
        assert_eq!(
            widget(&r, n, "concat_fields", "/properties/fields"),
            "fields"
        );
        let formula = "/$defs/FormulaField/properties/expression";
        assert_eq!(widget(&r, n, "formula", formula), "expression");
        assert_eq!(
            widget(&r, n, "filter_records", "/$defs/Condition/properties/other"),
            "field"
        );
        assert_eq!(
            widget(&r, n, "table_input", "/$defs/ConnectionRef"),
            "connection"
        );
        assert_eq!(widget(&r, t, "sql", "/properties/sql"), "sql");
        assert_eq!(widget(&r, t, "sql", "/$defs/ConnectionRef"), "connection");
        assert!(widget(&r, n, "sort", "/properties/memory_mb").is_null());
    }

    /// Tasks live in their own namespace.
    #[test]
    fn describes_a_task_and_keeps_namespaces_apart() {
        let r = registry();
        assert!(r.describe(StepKind::Task, "wait").is_some());
        assert!(r.describe(StepKind::Node, "wait").is_none());
        assert!(r.describe(StepKind::Task, "nope").is_none());
    }

    /// `describe_all` covers every type, sorted, matching the id iterators.
    #[test]
    fn describe_all_matches_type_lists() {
        let r = registry();
        let nodes: Vec<_> = r
            .describe_all(StepKind::Node)
            .iter()
            .map(|s| s.type_id)
            .collect();
        assert_eq!(nodes, r.node_types().collect::<Vec<_>>());
        let tasks: Vec<_> = r
            .describe_all(StepKind::Task)
            .iter()
            .map(|s| s.type_id)
            .collect();
        assert_eq!(tasks, r.task_types().collect::<Vec<_>>());
    }

    /// Kinds print and serialise as lower-case words.
    #[test]
    fn kind_words() {
        assert_eq!(StepKind::Node.as_str(), "node");
        assert_eq!(StepKind::Task.as_str(), "task");
        assert_eq!(serde_json::to_value(StepKind::Task).expect("json"), "task");
    }

    /// The summary stops at the first sentence end outside code spans.
    #[test]
    fn first_sentence_cases() {
        assert_eq!(first_sentence("One. Two."), "One.");
        assert_eq!(first_sentence("Reads `a.b c`. Then"), "Reads `a.b c`.");
        assert_eq!(first_sentence("No end"), "No end");
        assert_eq!(first_sentence("Ends here."), "Ends here.");
        assert_eq!(
            first_sentence("Passes on, e.g. to a sink. More"),
            "Passes on, e.g. to a sink."
        );
        assert_eq!(first_sentence("Keys, i.e. ids. More"), "Keys, i.e. ids.");
        assert_eq!(first_sentence("Line one.\nLine two."), "Line one.");
        assert_eq!(first_sentence(""), "");
    }
}
