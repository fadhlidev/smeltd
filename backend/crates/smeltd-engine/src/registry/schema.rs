//! Builds one JSON Schema for the whole file format.
//!
//! The base comes from the serde model (`Definition`). Each registered config is
//! then attached to `Node` / `Task` with an `if type == X then <config>` rule, so
//! editors validate and autocomplete per-type keys while `id`/`type` stay shared.

use std::collections::BTreeMap;

use schemars::generate::SchemaSettings;
use serde_json::{Map, Value, json};
use smeltd_spec::Definition;

use super::Entry;

/// Title written at the schema root.
const TITLE: &str = "Smeltd definition";

/// Generates the composed schema for the given node and task tables.
pub(super) fn compose(
    nodes: &BTreeMap<&'static str, Entry>,
    tasks: &BTreeMap<&'static str, Entry>,
) -> Value {
    let mut generator = SchemaSettings::draft2020_12().into_generator();
    // Configs first: `root_schema_for` copies every definition generated so far.
    let node_refs = refs(nodes, &mut generator);
    let task_refs = refs(tasks, &mut generator);
    let mut root = generator.root_schema_for::<Definition>().to_value();
    root["title"] = json!(TITLE);

    let defs = root
        .get_mut("$defs")
        .and_then(Value::as_object_mut)
        .expect("Definition always has $defs");
    for (step, step_refs) in [("Node", &node_refs), ("Task", &task_refs)] {
        for (_, config_ref) in step_refs {
            open_up(defs, config_ref);
        }
        if let Some(step_schema) = defs.get_mut(step).and_then(Value::as_object_mut) {
            attach(step_schema, step_refs);
        }
    }
    root
}

/// Generates each entry's config schema and returns `(type id, schema)` pairs,
/// where the schema is usually a `$ref` into `$defs`.
fn refs(
    entries: &BTreeMap<&'static str, Entry>,
    generator: &mut schemars::SchemaGenerator,
) -> Vec<(&'static str, Value)> {
    entries
        .iter()
        .map(|(id, entry)| (*id, (entry.schema)(generator).to_value()))
        .collect()
}

/// Drops `additionalProperties: false` from a referenced config definition.
///
/// Configs deny unknown keys at runtime, but in the schema `id` and `type` sit
/// next to the config keys, so the closing is done by `unevaluatedProperties`
/// in [`attach`] instead (it sees `id`/`type` and the `$ref`'d keys together).
fn open_up(defs: &mut Map<String, Value>, config_ref: &Value) {
    let name = config_ref
        .get("$ref")
        .and_then(Value::as_str)
        .and_then(|r| r.strip_prefix("#/$defs/"));
    if let Some(def) = name
        .and_then(|n| defs.get_mut(n))
        .and_then(Value::as_object_mut)
    {
        def.remove("additionalProperties");
    }
}

/// Adds `allOf: [{ if: { type: X }, then: <config> }, ...]` and an `enum` of
/// known types to a `Node`/`Task` schema. With nothing registered, it's a no-op.
fn attach(step_schema: &mut Map<String, Value>, step_refs: &[(&'static str, Value)]) {
    if step_refs.is_empty() {
        return;
    }
    // `unevaluatedProperties` only sees keys named inside the rule, so the
    // step's own keys (`id`, `type`, `copies`, ...) are listed there too.
    let own: Map<String, Value> = step_schema
        .get("properties")
        .and_then(Value::as_object)
        .map(|p| p.keys().map(|k| (k.clone(), Value::Bool(true))).collect())
        .unwrap_or_default();
    let rules: Vec<Value> = step_refs
        .iter()
        .map(|(id, config)| {
            let mut then = json!({
                "properties": own,
                "unevaluatedProperties": false,
            });
            // Merge the config schema (normally just `$ref`) into the `then` object.
            if let (Some(then), Some(config)) = (then.as_object_mut(), config.as_object()) {
                then.extend(config.clone());
            }
            json!({
                "if": { "properties": { "type": { "const": id } }, "required": ["type"] },
                "then": then,
            })
        })
        .collect();
    let ids: Vec<&str> = step_refs.iter().map(|(id, _)| *id).collect();
    if let Some(ty) = step_schema
        .get_mut("properties")
        .and_then(|p| p.get_mut("type"))
        .and_then(Value::as_object_mut)
    {
        ty.insert("enum".into(), json!(ids));
    }
    step_schema.insert("allOf".into(), Value::Array(rules));
}

#[cfg(test)]
mod tests {
    use super::super::Registry;
    use super::super::test_steps::registry;
    use super::*;

    /// Full composed schema for the fake steps. Review the snapshot when it changes:
    /// it is the contract editors and Studio consume.
    #[test]
    fn composed_schema_snapshot() {
        insta::assert_json_snapshot!(registry().json_schema());
    }

    /// Each registered type gets one if/then rule and appears in the `type` enum.
    #[test]
    fn wires_each_type() {
        let s = registry().json_schema();
        let node = &s["$defs"]["Node"];
        assert_eq!(node["allOf"].as_array().map(Vec::len), Some(3));
        assert_eq!(
            node["properties"]["type"]["enum"],
            json!(["branch", "echo", "repeat"])
        );
        assert_eq!(
            s["$defs"]["Task"]["allOf"][0]["if"]["properties"]["type"]["const"],
            "wait"
        );
    }

    /// Config definitions lose `additionalProperties`, closed instead by
    /// `unevaluatedProperties` on the rule.
    #[test]
    fn closes_configs_with_unevaluated_properties() {
        let s = registry().json_schema();
        assert!(
            s["$defs"]["RepeatConfig"]
                .get("additionalProperties")
                .is_none()
        );
        assert_eq!(
            s["$defs"]["Node"]["allOf"][2]["then"]["unevaluatedProperties"],
            false
        );
        assert_eq!(
            s["$defs"]["Node"]["allOf"][2]["then"]["$ref"],
            "#/$defs/RepeatConfig"
        );
    }

    /// With nothing registered, Node/Task stay open (any type, any keys).
    #[test]
    fn empty_registry_leaves_steps_open() {
        let s = Registry::default().json_schema();
        assert_eq!(s["title"], TITLE);
        assert!(s["$defs"]["Node"].get("allOf").is_none());
        assert!(
            s["$defs"]["Node"]["properties"]["type"]
                .get("enum")
                .is_none()
        );
        assert_eq!(s["$schema"], "https://json-schema.org/draft/2020-12/schema");
    }

    /// Validates a YAML document against the composed schema with a real
    /// JSON Schema validator, and returns whether it passed.
    fn schema_accepts(yaml: &str) -> bool {
        let schema = registry().json_schema();
        let validator = jsonschema::validator_for(&schema).expect("schema compiles");
        let doc: Value = serde_saphyr::from_str(yaml).expect("yaml");
        validator.is_valid(&doc)
    }

    /// End to end: a real validator applies the per-type rules the way editors will.
    #[test]
    fn validator_enforces_per_type_config() {
        let doc = |nodes: &str| {
            format!("apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: [{nodes}]\n")
        };
        assert!(schema_accepts(&doc("{ id: a, type: echo, prefix: x }")));
        assert!(schema_accepts(&doc("{ id: a, type: repeat, times: 2 }")));
        assert!(
            !schema_accepts(&doc("{ id: a, type: repeat }")),
            "missing times"
        );
        assert!(
            !schema_accepts(&doc("{ id: a, type: repeat, times: x }")),
            "bad type"
        );
        assert!(
            !schema_accepts(&doc("{ id: a, type: echo, prefx: x }")),
            "typo key"
        );
        assert!(
            !schema_accepts(&doc("{ id: a, type: nope }")),
            "unknown type"
        );
        let wf = "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks: [{ id: t, type: wait, seconds: 1 }]\n";
        assert!(schema_accepts(wf));
        assert!(!schema_accepts(&wf.replace("seconds: 1", "secs: 1")));
    }

    /// A config schema without `$ref` (inlined) is merged directly and nothing breaks.
    #[test]
    fn open_up_ignores_inline_schemas() {
        let mut defs = Map::new();
        open_up(&mut defs, &json!({ "type": "object" }));
        open_up(&mut defs, &json!({ "$ref": "#/$defs/Missing" }));
        assert!(defs.is_empty());
    }
}
