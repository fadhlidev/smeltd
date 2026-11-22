//! `get_variables`: fields holding the values of run variables.
//!
//! ```yaml
//! - id: vars
//!   type: get_variables
//!   fields:
//!     - { name: region, variable: REGION }
//!     - { name: since, variable: SINCE, type: date, format: { mask: "%d/%m/%Y" } }
//!     - { name: run, variable: run.id }
//! ```
//!
//! A variable is looked up like `${NAME}`: built-ins, values set earlier in
//! the run, parameters, then values given from outside (process variables
//! except `SMELTD_*`). Secrets are never variables. A variable without a
//! value gives null. Values are read once, when the node starts; without
//! incoming links the node sends one record, otherwise it appends the fields
//! to every incoming record.

#[cfg(test)]
mod tests;

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{ArrayRef, StringArray};

use arrow_schema::DataType;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use super::append::NewField;
use super::constant::ConstantField;
use super::stamp::Stamp;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types::{BadValueOr, Converter, Format};
use crate::vars::RunVars;

/// Node type marker.
pub struct GetVariables;

/// Config of [`GetVariables`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GetVariablesConfig {
    /// Fields to add, in order.
    pub fields: Vec<VariableField>,
}

/// One field and the variable it holds.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct VariableField {
    /// Field name.
    pub name: String,
    /// Variable name, without `${}`, e.g. `REGION` or `run.id`.
    pub variable: String,
    /// Field type; the value is converted to it.
    #[serde(rename = "type", default = "string_type")]
    pub ty: ValueType,
    /// How a text value is read, e.g. `mask: "%d/%m/%Y"` for dates.
    #[serde(default)]
    pub format: Format,
}

/// Default field type.
fn string_type() -> ValueType {
    ValueType::String
}

impl NodeSpec for GetVariables {
    const TYPE: &'static str = "get_variables";
    const CATEGORY: Category = Category::Workflow;
    const ICON: &'static str = "variable";
    type Config = GetVariablesConfig;
    const DESCRIPTION: &'static str = "Fields holding the values of run variables.";
    const EXAMPLE: &'static str = r#"- id: vars
  type: get_variables
  fields:
    - { name: region, variable: REGION }
    - { name: since, variable: SINCE, type: date, format: { mask: "%d/%m/%Y" } }
    - { name: run, variable: run.id }
"#;

    /// Checks names and formats; values are read when the node starts.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let root = KeyPath::root().key("fields");
        if config.fields.is_empty() {
            return Err(Diagnostic::error("Add at least one field.").at_path(root));
        }
        let mut seen = HashSet::new();
        for (i, f) in config.fields.iter().enumerate() {
            let at = root.clone().index(i);
            check_field(f, &at, &mut seen)?;
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Checks one field: a unique name, a variable name and a usable format.
/// Also used by the `simple_evaluation` task.
///
/// # Errors
/// The first problem, at its path under `at`.
pub(crate) fn check_field<'a>(
    f: &'a VariableField,
    at: &KeyPath,
    seen: &mut HashSet<&'a str>,
) -> Result<(), Diagnostic> {
    if f.name.trim().is_empty() {
        return Err(Diagnostic::error("A field needs a name.").at_path(at.clone().key("name")));
    }
    if !seen.insert(f.name.as_str()) {
        return Err(Diagnostic::error(format!(
            "\"{}\" is added twice. Each field needs its own name.",
            f.name
        ))
        .at_path(at.clone().key("name")));
    }
    if f.variable.trim().is_empty() {
        return Err(
            Diagnostic::error(format!("Say which variable \"{}\" holds.", f.name))
                .at_path(at.clone().key("variable")),
        );
    }
    if f.format != Format::default() {
        Converter::new(&DataType::Utf8, f.ty, None, &f.format)
            .map_err(|d| d.under(&at.clone().key("format")))?;
    }
    Ok(())
}

/// Runnable [`GetVariables`].
struct Runner {
    /// Checked config.
    config: GetVariablesConfig,
}

/// Reads every variable now, typed, as fields to stamp. Also used by the
/// `simple_evaluation` task, whose list sits under another key: `root` is
/// the key path of the list.
///
/// # Errors
/// A value that doesn't fit its field's type, at the field's `variable`.
pub(crate) fn read(
    fields: &[VariableField],
    vars: &RunVars,
    root: &KeyPath,
) -> Result<Stamp, Diagnostic> {
    let mut stamped = Vec::with_capacity(fields.len());
    for (i, f) in fields.iter().enumerate() {
        let at = root.clone().index(i);
        let mut value = vars.get(&f.variable).unwrap_or_default();
        if let serde_json::Value::String(text) = &value
            && matches!(
                f.ty,
                ValueType::Integer | ValueType::Number | ValueType::Boolean
            )
        {
            // Values given from outside are text; read them like any field.
            value = parse(text, f.ty, &f.format).map_err(|d| {
                d.with_detail(format!("variable `{}`", f.variable))
                    .at_path(at.clone().key("variable"))
            })?;
        }
        let c = ConstantField {
            name: f.name.clone(),
            ty: f.ty,
            value,
            format: f.format.clone(),
        };
        let (field, value) = c.column(1).map_err(|d| {
            d.with_detail(format!("variable `{}`", f.variable))
                .at_path(at.clone().key("variable"))
        })?;
        stamped.push((
            NewField {
                field,
                at: at.key("name"),
            },
            value,
        ));
    }
    Stamp::new(stamped)
}

/// `text` read as a `ty` value (whole number, number or true/false) the way
/// every node reads text, as JSON for [`ConstantField`].
///
/// # Errors
/// Text that isn't a `ty` value.
fn parse(text: &str, ty: ValueType, format: &Format) -> Result<serde_json::Value, Diagnostic> {
    let source: ArrayRef = Arc::new(StringArray::from(vec![text]));
    let converted = Converter::new(&DataType::Utf8, ty, None, format)?
        .convert(&source)
        .map_err(|e| match e {
            BadValueOr::Bad(bad) => bad.to_diagnostic(format.mask.as_deref()),
            BadValueOr::Other(d) => d,
        })?;
    let json = match ty {
        ValueType::Integer => converted.as_primitive::<Int64Type>().value(0).into(),
        ValueType::Boolean => converted.as_boolean().value(0).into(),
        _ => converted.as_primitive::<Float64Type>().value(0).into(),
    };
    Ok(json)
}

impl Node for Runner {
    /// Sends one record as a source, else appends the values to every batch.
    fn run(self: Box<Self>, io: NodeIo) -> NodeFuture {
        let fields = self.config.fields;
        Box::pin(async move {
            read(&fields, &io.vars, &KeyPath::root().key("fields"))?
                .run(io)
                .await
        })
    }
}
