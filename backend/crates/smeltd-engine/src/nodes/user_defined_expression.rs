//! `user_defined_expression`: evaluates a compiled Rhai expression per record
//! to compute one or more new fields.

use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use rhai::{AST, Dynamic, Engine, Scope};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Target output data type for a computed expression field.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ExpressionOutputType {
    /// UTF-8 string output (default).
    #[default]
    String,
    /// 64-bit signed integer output.
    Integer,
    /// 64-bit floating-point output.
    Number,
    /// Boolean output.
    Boolean,
}

/// One expression definition producing a computed field.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExpressionFieldSpec {
    /// Output field name.
    pub name: String,
    /// Rhai expression referencing input columns by name (e.g. `price * qty`).
    pub expression: String,
    /// Output column data type (default `string`).
    #[serde(default)]
    pub output_type: ExpressionOutputType,
}

/// Node type marker for `user_defined_expression`.
pub struct UserDefinedExpression;

/// Config of [`UserDefinedExpression`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UserDefinedExpressionConfig {
    /// List of expressions to evaluate for every record.
    pub expressions: Vec<ExpressionFieldSpec>,
}

/// Compiled form of one [`ExpressionFieldSpec`].
struct CompiledExpr {
    /// Target output column name.
    name: String,
    /// Output data type.
    output_type: ExpressionOutputType,
    /// Pre-compiled Rhai AST.
    ast: AST,
}

impl NodeSpec for UserDefinedExpression {
    const TYPE: &'static str = "user_defined_expression";
    const CATEGORY: Category = Category::Scripting;
    const ICON: &'static str = "function-square";
    type Config = UserDefinedExpressionConfig;
    const DESCRIPTION: &'static str = "Evaluates compiled Rhai expressions per record to compute new string, integer, numeric, or boolean fields.";
    const EXAMPLE: &'static str = r#"- id: calc_total
  type: user_defined_expression
  expressions:
    - name: total
      expression: "price * qty"
      output_type: number
"#;

    /// Compiles every expression up front so syntax errors fail fast at build time.
    fn build(c: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if c.expressions.is_empty() {
            return Err(Diagnostic::error("`expressions` must not be empty.")
                .at_path(KeyPath::root().key("expressions")));
        }
        let engine = Engine::new();
        let mut compiled = Vec::with_capacity(c.expressions.len());
        for (i, spec) in c.expressions.into_iter().enumerate() {
            if spec.name.trim().is_empty() {
                return Err(Diagnostic::error("Expression `name` must not be blank.")
                    .at_path(KeyPath::root().key("expressions").index(i).key("name")));
            }
            let ast = engine.compile(&spec.expression).map_err(|e| {
                Diagnostic::error(format!("Invalid expression `{}`: {e}", spec.expression)).at_path(
                    KeyPath::root()
                        .key("expressions")
                        .index(i)
                        .key("expression"),
                )
            })?;
            compiled.push(CompiledExpr {
                name: spec.name,
                output_type: spec.output_type,
                ast,
            });
        }
        Ok(Box::new(ExprRunner {
            engine: Arc::new(engine),
            compiled,
        }))
    }
}

/// Runnable form of [`UserDefinedExpression`].
struct ExprRunner {
    /// Shared Rhai engine.
    engine: Arc<Engine>,
    /// Pre-compiled expressions.
    compiled: Vec<CompiledExpr>,
}

/// Converts one Arrow cell at `(col, row)` into a Rhai [`Dynamic`] value.
fn cell_to_dynamic(col: &ArrayRef, row: usize) -> Dynamic {
    if col.is_null(row) {
        return Dynamic::UNIT;
    }
    if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        return Dynamic::from(a.value(row));
    }
    if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
        return Dynamic::from(a.value(row));
    }
    if let Some(a) = col.as_any().downcast_ref::<BooleanArray>() {
        return Dynamic::from(a.value(row));
    }
    Dynamic::from(array_value_to_string(col, row).unwrap_or_default())
}

impl Node for ExprRunner {
    /// Evaluates all compiled expressions per row and appends the computed columns.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let engine = self.engine;
            let compiled = self.compiled;

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                let schema = batch.schema();
                let n = batch.num_rows();
                let mut results: Vec<Vec<Dynamic>> =
                    (0..compiled.len()).map(|_| Vec::with_capacity(n)).collect();

                for row in 0..n {
                    let mut scope = Scope::new();
                    for (c_idx, field) in schema.fields().iter().enumerate() {
                        scope.push_dynamic(field.name(), cell_to_dynamic(batch.column(c_idx), row));
                    }
                    for (e_idx, expr) in compiled.iter().enumerate() {
                        let val = engine
                            .eval_ast_with_scope::<Dynamic>(&mut scope, &expr.ast)
                            .map_err(|e| {
                                Diagnostic::error(format!(
                                    "Expression `{}` evaluation error on row {row}: {e}",
                                    expr.name
                                ))
                            })?;
                        scope.push_dynamic(&expr.name, val.clone());
                        results[e_idx].push(val);
                    }
                }

                let mut out_fields: Vec<Field> =
                    schema.fields().iter().map(|f| f.as_ref().clone()).collect();
                let mut out_cols: Vec<ArrayRef> = batch.columns().to_vec();

                for (expr, vals) in compiled.iter().zip(results) {
                    let (dt, arr): (DataType, ArrayRef) = match expr.output_type {
                        ExpressionOutputType::String => (
                            DataType::Utf8,
                            Arc::new(StringArray::from(
                                vals.into_iter()
                                    .map(|v| (!v.is_unit()).then(|| v.to_string()))
                                    .collect::<Vec<Option<String>>>(),
                            )),
                        ),
                        ExpressionOutputType::Integer => (
                            DataType::Int64,
                            Arc::new(Int64Array::from(
                                vals.into_iter()
                                    .map(|v| {
                                        v.as_int()
                                            .ok()
                                            .or_else(|| v.as_float().ok().map(|f| f as i64))
                                    })
                                    .collect::<Vec<Option<i64>>>(),
                            )),
                        ),
                        ExpressionOutputType::Number => (
                            DataType::Float64,
                            Arc::new(Float64Array::from(
                                vals.into_iter()
                                    .map(|v| {
                                        v.as_float()
                                            .ok()
                                            .or_else(|| v.as_int().ok().map(|i| i as f64))
                                    })
                                    .collect::<Vec<Option<f64>>>(),
                            )),
                        ),
                        ExpressionOutputType::Boolean => (
                            DataType::Boolean,
                            Arc::new(BooleanArray::from(
                                vals.into_iter()
                                    .map(|v| v.as_bool().ok())
                                    .collect::<Vec<Option<bool>>>(),
                            )),
                        ),
                    };
                    out_fields.push(Field::new(&expr.name, dt, true));
                    out_cols.push(arr);
                }

                let out = RecordBatch::try_new(Arc::new(Schema::new(out_fields)), out_cols)
                    .map_err(|e| Diagnostic::error(format!("expression batch build error: {e}")))?;
                if !io.output.send(out).await {
                    return Ok(());
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn evaluates_compiled_rhai_expressions() {
        let price: ArrayRef = Arc::new(Float64Array::from(vec![10.0, 25.5]));
        let qty: ArrayRef = Arc::new(Int64Array::from(vec![2, 4]));
        let batch = RecordBatch::try_from_iter([("price", price), ("qty", qty)]).expect("batch");

        let node = UserDefinedExpression::build(config(json!({
            "expressions": [
                { "name": "total", "expression": "price * qty.to_float()", "output_type": "number" },
                { "name": "big", "expression": "total > 50.0", "output_type": "boolean" }
            ]
        })))
        .expect("build");

        let out = collect(node, vec![batch]).await.expect("run");
        let totals = out[0]
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("f64");
        let flags = out[0]
            .column(3)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("bool");
        assert!((totals.value(0) - 20.0).abs() < 1e-6);
        assert!((totals.value(1) - 102.0).abs() < 1e-6);
        assert!(!flags.value(0));
        assert!(flags.value(1));
    }
}
