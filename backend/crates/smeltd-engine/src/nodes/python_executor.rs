//! `python_executor`: runs Python 3 code in an isolated child process
//! (`$SMELTD_PYTHON`, else `python3`) speaking JSON lines, per record or as
//! a record generator.
//!
//! ```yaml
//! - id: py_enrich
//!   type: python_executor
//!   script: |
//!     def process(rec):
//!         return {"score": rec["id"] * 10}
//!   fields:
//!     - { name: score, type: integer }
//! ```

use smeltd_core::Diagnostic;

use super::script_node::{self, ScriptConfig};
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use crate::script::Language;

/// Node type marker.
pub struct PythonExecutor;

impl NodeSpec for PythonExecutor {
    const TYPE: &'static str = "python_executor";
    const CATEGORY: Category = Category::Scripting;
    const ICON: &'static str = "terminal";
    type Config = ScriptConfig;
    const DESCRIPTION: &'static str = "Runs Python 3 per incoming record or as a record generator.";
    const EXAMPLE: &'static str = r#"- id: py_enrich
  type: python_executor
  script: |
    def process(rec):
        return {"score": rec["id"] * 10}
  fields:
    - { name: score, type: integer }
"#;

    /// Validates the script config and builds a Python 3 runner.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        script_node::build(Language::Python, config)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};
    use crate::pipeline::run_detached_rejecting;

    /// Transforms, filters (`None`), expands (`list`), and rejects raised exceptions.
    #[tokio::test]
    async fn runs_python_transform_and_source() {
        let id: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let batch = RecordBatch::try_from_iter([("id", id)]).expect("batch");

        let node = PythonExecutor::build(config(json!({
            "script": "def process(r):\n    if r['id'] == 2:\n        return None\n    if r['id'] == 3:\n        raise ValueError('bad')\n    return {'doubled': r['id'] * 2}\n",
            "fields": [{ "name": "doubled", "type": "integer" }]
        })))
        .expect("build");

        let done = run_detached_rejecting(node, Some(vec![batch]), Vec::new(), &[])
            .await
            .expect("run");
        assert_eq!(done.records_out, 1);
        assert_eq!(done.records_error, 1);
        assert_eq!(
            done.batches[0]
                .column(1)
                .as_primitive::<Int64Type>()
                .values(),
            &[2]
        );

        // Source mode from a script file.
        let dir = tempfile::tempdir().expect("tempdir");
        let py = dir.path().join("gen.py");
        std::fs::write(&py, "def process():\n    return [{'v': 7}, {'v': 8}]\n").expect("write");
        let src = PythonExecutor::build(config(json!({
            "file": py.to_string_lossy(),
            "fields": [{ "name": "v", "type": "integer" }]
        })))
        .expect("build src");
        let out = collect(src, Vec::new()).await.expect("run src");
        assert_eq!(
            out[0].column(0).as_primitive::<Int64Type>().values(),
            &[7, 8]
        );
    }
}
