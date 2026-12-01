//! `set_files_in_result`: adds the file named in a field of every record to
//! the result the workflow task hands on, so the next task can use the
//! files (`get_files_from_result`, or a mail task with
//! `attach_previous_files`).
//!
//! ```yaml
//! - id: keep_files
//!   type: set_files_in_result
//!   field: path              # text field holding the file name
//! ```
//!
//! Relative local names are taken from the definition's folder, like a
//! `file` key; remote names (`s3://...`) are kept as written. Records with
//! no name (null or empty) add nothing. Records are passed on unchanged, so
//! the node can sit in the middle of a pipeline. Outside a workflow the
//! files are simply dropped at the end of the run.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use arrow_cast::cast;
use arrow_schema::{DataType, SchemaRef};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use crate::nodes::keys::find;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types::{type_name, value_type};
use crate::vars::RunVars;

/// Node type marker.
pub struct SetFilesInResult;

/// Config of [`SetFilesInResult`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SetFilesInResultConfig {
    /// Text field holding the file name to add.
    pub field: String,
}

impl NodeSpec for SetFilesInResult {
    const TYPE: &'static str = "set_files_in_result";
    const CATEGORY: Category = Category::Workflow;
    const ICON: &'static str = "file-plus";
    type Config = SetFilesInResultConfig;
    const DESCRIPTION: &'static str = "Adds the file named in a field of every record to the result the workflow task hands on, so the next task can use the files. Records pass on unchanged.";
    const EXAMPLE: &'static str = r"- id: keep_files
  type: set_files_in_result
  field: path              # text field holding the file name
";

    /// Checks that `field` names something.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.field.trim().is_empty() {
            return Err(Diagnostic::error("Name the field holding the file names.")
                .at_path(KeyPath::root().key("field")));
        }
        Ok(Box::new(Setter {
            field: config.field,
        }))
    }
}

/// Runnable [`SetFilesInResult`].
struct Setter {
    /// Field holding the file names.
    field: String,
}

impl Setter {
    /// Column of the file names in batches shaped like `schema`.
    ///
    /// # Errors
    /// The field is missing or isn't text (both at `field`).
    fn column(&self, schema: &SchemaRef) -> Result<usize, Diagnostic> {
        let at = KeyPath::root().key("field");
        let c = find(schema, &self.field, at.clone())?;
        let f = schema.field(c);
        if value_type(f) != Some(ValueType::String) {
            let got = value_type(f)
                .map_or_else(|| f.data_type().to_string(), |t| type_name(t).to_owned());
            return Err(Diagnostic::error(format!(
                "Field \"{}\" is {got}; file names must be text.",
                self.field
            ))
            .at_path(at));
        }
        Ok(c)
    }

    /// Adds the file of every record of `b` (column `c`) to the result.
    ///
    /// # Errors
    /// A name that isn't a valid file name (e.g. a bad remote name, or a
    /// relative one when the run has no folder to start from).
    fn add(
        &self,
        io: &NodeIo,
        vars: &RunVars,
        b: &RecordBatch,
        c: usize,
    ) -> Result<(), Diagnostic> {
        let column = b.column(c);
        let text = match column.data_type() {
            DataType::Utf8 => Arc::clone(column),
            _ => cast(column, &DataType::Utf8).map_err(|e| {
                Diagnostic::error(format!("Field \"{}\" could not be read.", self.field))
                    .with_detail(e.to_string())
            })?,
        };
        for name in text.as_string::<i32>().iter().flatten() {
            if name.is_empty() {
                continue;
            }
            let place = vars.place(name, None).map_err(|d| {
                d.with_detail(format!("file name \"{name}\" in field \"{}\"", self.field))
            })?;
            io.result.add_file(place.shown());
        }
        Ok(())
    }
}

impl Node for Setter {
    /// Adds the files of every batch and forwards it. Keeps reading when
    /// nobody listens downstream, since the result still wants every file.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let vars = Arc::clone(&io.vars);
            let mut plan: Option<(SchemaRef, usize)> = None;
            let mut listening = true;
            while let Some(batch) = io.input.recv().await {
                let schema = batch.schema_ref();
                let c = match &plan {
                    Some((s, c)) if Arc::ptr_eq(s, schema) || **s == **schema => *c,
                    _ => plan.insert((Arc::clone(schema), self.column(schema)?)).1,
                };
                self.add(&io, &vars, &batch, c)?;
                if listening {
                    listening = io.output.send(batch).await;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests;
