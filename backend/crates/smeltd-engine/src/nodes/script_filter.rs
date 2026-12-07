//! `script_filter`: filters records to `"true"` or `"false"` output ports by
//! evaluating a Rhai boolean expression against each row's column values.
//!
//! ```yaml
//! - id: filter_expr
//!   type: script_filter
//!   expression: "amount > 100 && status == \"active\""
//! ```

use arrow_array::{Array, BooleanArray, Float64Array, Int64Array, UInt32Array};
use arrow_cast::display::array_value_to_string;
use arrow_select::take::take_record_batch;
use rhai::{AST, Dynamic, Engine, Scope};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct ScriptFilter;

/// Config of [`ScriptFilter`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ScriptFilterConfig {
    /// Rhai boolean expression evaluated per record with column names bound in scope.
    pub expression: String,
}

impl NodeSpec for ScriptFilter {
    const TYPE: &'static str = "script_filter";
    const CATEGORY: Category = Category::Flow;
    const ICON: &'static str = "code";
    const OUTPUTS: &'static [&'static str] = &["true", "false"];
    type Config = ScriptFilterConfig;
    const DESCRIPTION: &'static str = "Filters records to `true` and `false` ports by evaluating a Rhai boolean expression over each record's fields.";
    const EXAMPLE: &'static str = r#"- id: filter_expr
  type: script_filter
  expression: "amount > 100 && status == \"active\""
"#;

    /// Compiles the Rhai expression up front to catch syntax errors at validation time.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.expression.trim().is_empty() {
            return Err(Diagnostic::error("`expression` must not be blank.")
                .at_path(KeyPath::root().key("expression")));
        }
        let engine = Engine::new();
        let ast = engine.compile(&config.expression).map_err(|e| {
            Diagnostic::error(format!("Invalid Rhai filter expression: {e}"))
                .at_path(KeyPath::root().key("expression"))
        })?;
        Ok(Box::new(Runner { engine, ast }))
    }
}

/// Converts one Arrow cell to a Rhai [`Dynamic`] value.
fn cell_to_dynamic(col: &dyn Array, row: usize) -> Dynamic {
    if col.is_null(row) {
        return Dynamic::UNIT;
    }
    if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        return Dynamic::from_int(a.value(row));
    }
    if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
        return Dynamic::from_float(a.value(row));
    }
    if let Some(a) = col.as_any().downcast_ref::<BooleanArray>() {
        return Dynamic::from_bool(a.value(row));
    }
    Dynamic::from(array_value_to_string(col, row).unwrap_or_default())
}

/// Runnable `script_filter` node.
struct Runner {
    /// Compiled Rhai engine.
    engine: Engine,
    /// Pre-compiled expression AST.
    ast: AST,
}

impl Node for Runner {
    /// Evaluates `ast` for each row and routes matching rows to `"true"`, others to `"false"`.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let mut true_idx = Vec::new();
                let mut false_idx = Vec::new();

                for row in 0..batch.num_rows() {
                    let mut scope = Scope::new();
                    for (col_i, f) in schema.fields().iter().enumerate() {
                        scope.push_dynamic(
                            f.name(),
                            cell_to_dynamic(batch.column(col_i).as_ref(), row),
                        );
                    }
                    let matched = self
                        .engine
                        .eval_ast_with_scope::<bool>(&mut scope, &self.ast)
                        .map_err(|e| {
                            Diagnostic::error(format!("Filter script runtime error: {e}"))
                        })?;
                    if matched {
                        true_idx.push(row as u32);
                    } else {
                        false_idx.push(row as u32);
                    }
                }

                if !true_idx.is_empty() {
                    let tb =
                        take_record_batch(&batch, &UInt32Array::from(true_idx)).map_err(|e| {
                            Diagnostic::error("Failed slicing true records.")
                                .with_detail(e.to_string())
                        })?;
                    let _ = io.output.send_to("true", tb).await;
                }
                if !false_idx.is_empty() {
                    let fb =
                        take_record_batch(&batch, &UInt32Array::from(false_idx)).map_err(|e| {
                            Diagnostic::error("Failed slicing false records.")
                                .with_detail(e.to_string())
                        })?;
                    let _ = io.output.send_to("false", fb).await;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use serde_json::json;
    use smeltd_spec::Movement;

    use super::*;
    use crate::nodes::testing::config;
    use crate::pipeline::{InfoInputs, Input, NodeIo, Output, Stats};

    #[tokio::test]
    async fn routes_records_to_true_and_false_ports() {
        let stats = Arc::new(Stats::default());
        let (itx, irx) = async_channel::bounded(4);
        let (ttx, trx) = async_channel::bounded(4);
        let (ftx, frx) = async_channel::bounded(4);

        let schema = Arc::new(Schema::new(vec![
            Field::new("amount", DataType::Int64, false),
            Field::new("status", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![150, 50, 200])),
                Arc::new(StringArray::from(vec!["active", "active", "closed"])),
            ],
        )
        .expect("batch");
        itx.try_send(batch).expect("send");
        drop(itx);

        let mut output = Output::new(Movement::Copy, stats.clone());
        output.connect(Some("true"), ttx);
        output.connect(Some("false"), ftx);
        let io = NodeIo {
            step: "sf".into(),
            input: Input::new(Some(irx), stats.clone()),
            streams: Vec::new(),
            info: InfoInputs::new(Vec::new(), stats),
            output,
            result: Arc::default(),
            vars: Arc::default(),
            env: Arc::default(),
        };

        let cfg: ScriptFilterConfig = config(json!({
            "expression": "amount > 100 && status == \"active\""
        }));
        ScriptFilter::build(cfg)
            .expect("build")
            .run(io)
            .await
            .expect("run");

        let t_out = trx.try_recv().expect("true batch");
        let f_out = frx.try_recv().expect("false batch");
        assert_eq!(t_out.num_rows(), 1);
        assert_eq!(f_out.num_rows(), 2);
    }
}
