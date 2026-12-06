//! `javascript`: runs ES2023 JavaScript inside a sandboxed QuickJS runtime
//! (no file, network, or OS access) per incoming record or as a source.
//!
//! ```yaml
//! - id: enrich
//!   type: javascript
//!   script: |
//!     function process(rec) {
//!       return { full_name: rec.first + " " + rec.last, score: rec.x * 2 };
//!     }
//!   fields:
//!     - { name: full_name }
//!     - { name: score, type: integer }
//! ```

use smeltd_core::Diagnostic;

use super::script_node::{self, ScriptConfig};
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use crate::script::Language;

/// Node type marker.
pub struct JavaScript;

impl NodeSpec for JavaScript {
    const TYPE: &'static str = "javascript";
    const CATEGORY: Category = Category::Scripting;
    const ICON: &'static str = "file-code";
    type Config = ScriptConfig;
    const DESCRIPTION: &'static str =
        "Runs sandboxed JavaScript (QuickJS) per record or as a record generator.";
    const EXAMPLE: &'static str = r#"- id: enrich
  type: javascript
  script: |
    function process(rec) {
      return { doubled: rec.id * 2 };
    }
  fields:
    - { name: doubled, type: integer }
"#;

    /// Validates the script config and builds a QuickJS runner.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        script_node::build(Language::JavaScript, config)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};
    use crate::pipeline::run_detached_rejecting;

    /// Config validation catches missing/both script & file, empty function, and zero limits.
    #[test]
    fn checks_config() {
        for bad in [
            json!({}),
            json!({ "script": "function process(r){return r;}", "file": "a.js" }),
            json!({ "script": "   " }),
            json!({ "script": "function process(r){return r;}", "function": "" }),
            json!({ "script": "function process(r){return r;}", "memory_mb": 0 }),
            json!({ "script": "function process(r){return r;}", "timeout_ms": 0 }),
            json!({ "script": "function process(r){return r;}", "replace_record": true }),
        ] {
            let cfg: ScriptConfig = config(bad);
            assert!(JavaScript::build(cfg).is_err());
        }
    }

    /// Transforms, filters (`null`), expands (`array`), and rejects runtime throws.
    #[tokio::test]
    async fn transforms_filters_expands_and_rejects() {
        let id: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3, 4]));
        let name: ArrayRef = Arc::new(StringArray::from(vec!["a", "drop", "dup", "boom"]));
        let batch = RecordBatch::try_from_iter([("id", id), ("name", name)]).expect("batch");

        let node = JavaScript::build(config(json!({
            "script": r#"
                function process(r) {
                    if (r.name === "drop") return null;
                    if (r.name === "boom") throw new Error("bad row");
                    if (r.name === "dup") return [{ tag: "x" }, { tag: "y" }];
                    return { tag: r.name.toUpperCase() };
                }
            "#,
            "fields": [{ "name": "tag" }]
        })))
        .expect("build");

        let done = run_detached_rejecting(node, Some(vec![batch]), Vec::new(), &[])
            .await
            .expect("run");
        assert_eq!(done.records_out, 3);
        assert_eq!(done.records_error, 1);
        let tags: Vec<Option<&str>> = done.batches[0]
            .column(2)
            .as_string::<i32>()
            .iter()
            .collect();
        assert_eq!(tags, vec![Some("A"), Some("x"), Some("y")]);
    }

    /// Source mode (no upstream input) generates records from `process()`.
    #[tokio::test]
    async fn runs_as_source() {
        let node = JavaScript::build(config(json!({
            "script": "function process() { return [{ n: 10 }, { n: 20 }]; }",
            "fields": [{ "name": "n", "type": "integer" }]
        })))
        .expect("build");
        let out = collect(node, Vec::new()).await.expect("run");
        assert_eq!(out.len(), 1);
        assert_eq!(
            out[0].column(0).as_primitive::<Int64Type>().values(),
            &[10, 20]
        );
    }
}
