//! The strict `type` conversion of target fields, applied to each batch of
//! groups as it leaves the grouping.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{Field, Schema, SchemaRef};
use smeltd_core::{Diagnostic, KeyPath};

use super::Target;
use crate::nodes::group_by::Finish;
use crate::types::{self, BadValueOr, Converter};

/// A converter for every target with a `type`, or `None` when no target
/// has one. Converters are prepared from the first batch's column types,
/// which stay the same for every later batch of the grouping.
pub(super) fn finisher(targets: &[Target]) -> Option<Finish> {
    if targets.iter().all(|t| t.ty.is_none()) {
        return None;
    }
    let targets = targets.to_vec();
    let mut plan: Option<Conversions> = None;
    Some(Box::new(move |batch| {
        let plan = match &mut plan {
            Some(p) => p,
            None => plan.insert(Conversions::new(&batch.schema(), &targets)?),
        };
        plan.apply(&batch)
    }))
}

/// Type changes planned for the grouping's output fields.
struct Conversions {
    /// Fields after conversion.
    output: SchemaRef,
    /// Per output column: its converter and target, when its type changes.
    columns: Vec<Option<Conversion>>,
}

/// One target's type change.
struct Conversion {
    /// Prepared converter.
    converter: Converter,
    /// Target name, for messages.
    name: String,
    /// Mask, for messages about bad values.
    mask: Option<String>,
    /// Config path of the target's `type`.
    at: KeyPath,
}

impl Conversions {
    /// Plans the conversions of `targets` over the fields of `input`.
    ///
    /// # Errors
    /// A target's values can't be turned into its type, or its format is
    /// invalid.
    fn new(input: &Schema, targets: &[Target]) -> Result<Self, Diagnostic> {
        let mut fields: Vec<Field> = input.fields().iter().map(|f| f.as_ref().clone()).collect();
        let mut columns: Vec<Option<Conversion>> = fields.iter().map(|_| None).collect();
        let root = KeyPath::root().key("targets");
        for (i, t) in targets.iter().enumerate() {
            let Some(ty) = t.ty else { continue };
            let Ok(index) = input.index_of(&t.name) else {
                continue;
            };
            let at = root.clone().index(i);
            let incoming = &fields[index];
            let target = types::field(&t.name, ty, t.scale);
            if types::value_type(incoming) == Some(ty)
                && incoming.data_type() == target.data_type()
                && t.format == types::Format::default()
            {
                continue;
            }
            let converter = Converter::new(incoming.data_type(), ty, t.scale, &t.format)
                .map_err(|d| d.with_detail(format!("field `{}`", t.name)).under(&at))?;
            fields[index] = target;
            columns[index] = Some(Conversion {
                converter,
                name: t.name.clone(),
                mask: t.format.mask.clone(),
                at: at.key("type"),
            });
        }
        Ok(Self {
            output: Arc::new(Schema::new(fields)),
            columns,
        })
    }

    /// Converts the typed targets of `batch`.
    ///
    /// # Errors
    /// A value doesn't fit its target's type; the message names the target
    /// and the value.
    fn apply(&self, batch: &RecordBatch) -> Result<RecordBatch, Diagnostic> {
        let arrays = batch
            .columns()
            .iter()
            .zip(&self.columns)
            .map(|(array, conv)| match conv {
                None => Ok(array.clone()),
                Some(c) => c.convert(array),
            })
            .collect::<Result<Vec<ArrayRef>, Diagnostic>>()?;
        RecordBatch::try_new(self.output.clone(), arrays)
            .map_err(|e| Diagnostic::error(format!("The converted records don't fit: {e}.")))
    }
}

impl Conversion {
    /// Converts one column, failing on the first value that doesn't fit.
    fn convert(&self, array: &ArrayRef) -> Result<ArrayRef, Diagnostic> {
        self.converter.convert(array).map_err(|e| {
            let d = match e {
                BadValueOr::Bad(b) => b.to_diagnostic(self.mask.as_deref()),
                BadValueOr::Other(d) => d,
            };
            Diagnostic::error(format!("Target \"{}\": {}", self.name, d.summary))
                .with_detail(d.detail.unwrap_or_default())
                .at_path(self.at.clone())
        })
    }
}
