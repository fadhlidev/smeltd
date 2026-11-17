//! `set_variables`: sets run variables from the fields of one record.
//!
//! ```yaml
//! - id: remember
//!   type: set_variables
//!   config:
//!     variables:
//!       - { field: max_id, variable: LAST_ID }
//! ```
//!
//! Expects at most one record: more is an error, since which one wins would
//! be arbitrary. Records pass through unchanged. Values are set when the input
//! ends, for the rest of the run: later workflow tasks, and the pipelines
//! they run, read them as `${LAST_ID}` or with `get_variables`. No record
//! sets nothing. Nodes of the same pipeline were prepared before this one ran
//! and keep the values they started with.

#[cfg(test)]
mod tests;

use std::collections::HashSet;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Array, RecordBatch};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::DataType;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use smeltd_core::{Diagnostic, KeyPath};
use smeltd_spec::vars::{BUILTINS, is_identifier};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::NodeSpec;

/// Node type marker.
pub struct SetVariables;

/// Config of [`SetVariables`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SetVariablesConfig {
    /// Variables to set, in order.
    pub variables: Vec<SetVariable>,
}

/// One variable and the field it takes its value from.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SetVariable {
    /// Incoming field holding the value.
    pub field: String,
    /// Variable name, without `${}`, e.g. `LAST_ID`.
    pub variable: String,
}

impl NodeSpec for SetVariables {
    const TYPE: &'static str = "set_variables";
    type Config = SetVariablesConfig;

    /// Checks variable names: plain names, each set once, not reserved.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let root = KeyPath::root().key("variables");
        if config.variables.is_empty() {
            return Err(Diagnostic::error("Add at least one variable.").at_path(root));
        }
        let mut seen = HashSet::new();
        for (i, v) in config.variables.iter().enumerate() {
            let at = root.clone().index(i);
            if v.field.trim().is_empty() {
                return Err(
                    Diagnostic::error("Say which field holds the value.").at_path(at.key("field"))
                );
            }
            check_name(&v.variable).map_err(|d| d.at_path(at.clone().key("variable")))?;
            if !seen.insert(v.variable.as_str()) {
                return Err(Diagnostic::error(format!(
                    "\"{}\" is set twice. Set each variable once.",
                    v.variable
                ))
                .at_path(at.key("variable")));
            }
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Why `name` can't be set, if it can't.
///
/// # Errors
/// Not a plain name, a built-in, or a `SMELTD_*` name.
fn check_name(name: &str) -> Result<(), Diagnostic> {
    if BUILTINS.contains(&name) {
        return Err(Diagnostic::error(format!(
            "\"{name}\" is set by smeltd itself and can't be changed."
        )));
    }
    if !is_identifier(name) {
        return Err(Diagnostic::error(format!(
            "\"{name}\" isn't a variable name. Use letters, digits and _, starting with a letter or _."
        )));
    }
    if name.starts_with(crate::vars::RESERVED_PREFIX) {
        return Err(Diagnostic::error(format!(
            "\"{name}\" starts with {}, which is kept for smeltd's own settings.",
            crate::vars::RESERVED_PREFIX
        )));
    }
    Ok(())
}

/// Runnable [`SetVariables`].
struct Runner {
    /// Checked config.
    config: SetVariablesConfig,
}

impl Node for Runner {
    /// Passes records on, keeps the one record's values, sets them at the end.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut values: Option<Vec<Value>> = None;
            while let Some(batch) = io.input.recv().await {
                if batch.num_rows() == 0 {
                    continue;
                }
                if values.is_some() || batch.num_rows() > 1 {
                    return Err(Diagnostic::error(
                        "set_variables got more than one record. Variables take one value, so \
                         reduce the stream to one record first.",
                    ));
                }
                values = Some(read(&self.config.variables, &batch)?);
                if !io.output.send(batch).await {
                    break;
                }
            }
            match values {
                Some(values) => {
                    for (v, value) in self.config.variables.iter().zip(values) {
                        io.vars.set(&v.variable, value);
                    }
                }
                None => tracing::warn!(step = %io.step, "no record arrived; no variable set"),
            }
            Ok(())
        })
    }
}

/// The value of every configured field in the first row of `batch`.
///
/// # Errors
/// A field that isn't there, at its config path.
fn read(variables: &[SetVariable], batch: &RecordBatch) -> Result<Vec<Value>, Diagnostic> {
    variables
        .iter()
        .enumerate()
        .map(|(i, v)| {
            let column = batch.column_by_name(&v.field).ok_or_else(|| {
                Diagnostic::error(format!("There is no field \"{}\".", v.field))
                    .at_path(KeyPath::root().key("variables").index(i).key("field"))
            })?;
            json_value(column.as_ref())
        })
        .collect()
}

/// The first value of `column` as JSON: numbers and true/false keep their
/// type, everything else is its text as other nodes show it.
///
/// # Errors
/// Arrow failing to show the value (a bug).
fn json_value(column: &dyn Array) -> Result<Value, Diagnostic> {
    if column.is_null(0) {
        return Ok(Value::Null);
    }
    Ok(match column.data_type() {
        DataType::Int64 => column.as_primitive::<Int64Type>().value(0).into(),
        DataType::Float64 => column.as_primitive::<Float64Type>().value(0).into(),
        DataType::Boolean => column.as_boolean().value(0).into(),
        _ => {
            let shown = ArrayFormatter::try_new(column, &FormatOptions::default())
                .map_err(|e| {
                    Diagnostic::error("The value could not be read.").with_detail(e.to_string())
                })?
                .value(0)
                .to_string();
            Value::String(shown)
        }
    })
}
