//! The split of `record_normaliser` worked out for one set of incoming
//! fields: where each source sits, the type of each target, and the output
//! layout.

use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, UInt32Array, new_null_array};
use arrow_cast::cast;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::interleave::interleave;
use arrow_select::take::take;
use smeltd_core::{Diagnostic, KeyPath};

use super::NormaliserConfig;
use super::widen::widen;
use crate::nodes::keys::find;

/// One group bound to the incoming fields.
struct GroupPlan {
    /// Written to the type field.
    value: String,
    /// Per target (output order): the source column filling it, or `None`
    /// when the group leaves the target null.
    sources: Vec<Option<usize>>,
}

/// The split planned against one set of incoming fields.
pub(super) struct Plan {
    /// Incoming columns kept as they are, in incoming order.
    carried: Vec<usize>,
    /// Groups in config order.
    groups: Vec<GroupPlan>,
    /// True: groups whose sources are all null make no record.
    skip_empty: bool,
    /// Output fields: carried, type field, targets.
    schema: SchemaRef,
    /// `(group, row)` of each outgoing record, reused across batches.
    picks: Vec<(usize, usize)>,
}

/// A target and the sources filling it, while planning.
struct Target {
    /// Output field name.
    name: String,
    /// Type every source widens to so far.
    ty: DataType,
    /// Metadata of the first source (e.g. the `json` tag).
    metadata: std::collections::HashMap<String, String>,
}

impl Plan {
    /// Binds `c` to the incoming fields `input`.
    ///
    /// # Errors
    /// A missing source; sources of one target whose types can't share a
    /// field without losing values; the type field or a target named like a
    /// field that is carried over.
    pub(super) fn new(c: &NormaliserConfig, input: &SchemaRef) -> Result<Self, Diagnostic> {
        let root = KeyPath::root();
        let mut used = vec![false; input.fields().len()];
        let mut targets: Vec<Target> = Vec::new();
        let mut groups = Vec::with_capacity(c.groups.len());
        let mut target_paths: Vec<KeyPath> = Vec::new();
        for (i, g) in c.groups.iter().enumerate() {
            let mut bound = Vec::with_capacity(g.fields.len());
            for (j, p) in g.fields.iter().enumerate() {
                let at = root.clone().key("groups").index(i).key("fields").index(j);
                let index = find(input, &p.source, at.clone().key("source"))?;
                used[index] = true;
                let field = input.field(index);
                match targets.iter().position(|t| t.name == p.target) {
                    Some(t) => {
                        let target = &mut targets[t];
                        target.ty = joined(target, field).ok_or_else(|| {
                            Diagnostic::error(format!(
                                "\"{}\" can't go to \"{}\": its type doesn't fit the other fields going there without losing values.",
                                p.source, p.target
                            ))
                            .with_detail(format!(
                                "{} can't be joined with {}",
                                field.data_type(),
                                target.ty
                            ))
                            .at_path(at.clone().key("source"))
                        })?;
                        if target.metadata.is_empty() {
                            target.metadata.clone_from(field.metadata());
                        }
                        bound.push((t, index));
                    }
                    None => {
                        targets.push(Target {
                            name: p.target.clone(),
                            ty: field.data_type().clone(),
                            metadata: field.metadata().clone(),
                        });
                        target_paths.push(at.key("target"));
                        bound.push((targets.len() - 1, index));
                    }
                }
            }
            groups.push(bound);
        }
        let carried: Vec<usize> = (0..used.len()).filter(|i| !used[*i]).collect();
        let clash = |name: &str| carried.iter().any(|i| input.field(*i).name() == name);
        if clash(&c.type_field) {
            return Err(taken(&c.type_field).at_path(root.key("type_field")));
        }
        for (t, at) in targets.iter().zip(&target_paths) {
            if clash(&t.name) {
                return Err(taken(&t.name).at_path(at.clone()));
            }
        }
        let mut fields: Vec<Field> = carried.iter().map(|i| input.field(*i).clone()).collect();
        fields.push(Field::new(&c.type_field, DataType::Utf8, false));
        fields.extend(
            targets
                .iter()
                .map(|t| Field::new(&t.name, t.ty.clone(), true).with_metadata(t.metadata.clone())),
        );
        let groups = c
            .groups
            .iter()
            .zip(groups)
            .map(|(g, bound)| {
                let mut sources = vec![None; targets.len()];
                for (t, index) in bound {
                    sources[t] = Some(index);
                }
                GroupPlan {
                    value: g.value.clone(),
                    sources,
                }
            })
            .collect();
        Ok(Self {
            carried,
            groups,
            skip_empty: c.skip_empty,
            schema: Arc::new(Schema::new(fields)),
            picks: Vec::new(),
        })
    }

    /// One record per group and record of `batch`: record 0 of each group in
    /// group order, then record 1, and so on, leaving out empty groups when
    /// `skip_empty` is set.
    ///
    /// # Errors
    /// Arrow refusing a widening or the output columns; not expected once
    /// the plan is built.
    pub(super) fn apply(&mut self, batch: &RecordBatch) -> Result<RecordBatch, Diagnostic> {
        let rows = batch.num_rows();
        self.picks.clear();
        self.picks.reserve(rows * self.groups.len());
        for row in 0..rows {
            for (g, group) in self.groups.iter().enumerate() {
                if self.skip_empty
                    && group
                        .sources
                        .iter()
                        .flatten()
                        .all(|s| batch.column(*s).is_null(row))
                {
                    continue;
                }
                self.picks.push((g, row));
            }
        }
        let n = self.picks.len();
        let row_index = UInt32Array::from_iter_values(self.picks.iter().map(|(_, r)| {
            // A batch holds at most a few thousand records, well within u32.
            u32::try_from(*r).unwrap_or(u32::MAX)
        }));
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.schema.fields().len());
        for i in &self.carried {
            columns.push(take(batch.column(*i), &row_index, None).map_err(failed)?);
        }
        let bytes: usize = self
            .picks
            .iter()
            .map(|(g, _)| self.groups[*g].value.len())
            .sum();
        let mut names = StringBuilder::with_capacity(n, bytes);
        for (g, _) in &self.picks {
            names.append_value(&self.groups[*g].value);
        }
        columns.push(Arc::new(names.finish()));
        let first = self.carried.len() + 1;
        for (t, field) in self.schema.fields()[first..].iter().enumerate() {
            let parts = self
                .groups
                .iter()
                .map(|g| match g.sources[t] {
                    Some(s) => {
                        let column = batch.column(s);
                        if column.data_type() == field.data_type() {
                            Ok(column.clone())
                        } else {
                            cast(column, field.data_type()).map_err(failed)
                        }
                    }
                    None => Ok(new_null_array(field.data_type(), rows)),
                })
                .collect::<Result<Vec<ArrayRef>, Diagnostic>>()?;
            let refs: Vec<&dyn Array> = parts.iter().map(AsRef::as_ref).collect();
            columns.push(interleave(&refs, &self.picks).map_err(failed)?);
        }
        RecordBatch::try_new_with_options(
            self.schema.clone(),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(n)),
        )
        .map_err(failed)
    }
}

/// Type of `target` once `field` joins it: the lossless widening, and only
/// when both carry the same smeltd type tag (text and `json` don't mix).
fn joined(target: &Target, field: &Field) -> Option<DataType> {
    if field.data_type() != &DataType::Null
        && target.ty != DataType::Null
        && field.metadata() != &target.metadata
    {
        return None;
    }
    widen(&target.ty, field.data_type())
}

/// A new field named like a field that is carried over.
fn taken(name: &str) -> Diagnostic {
    Diagnostic::error(format!(
        "The records already have a field \"{name}\" that is kept. Pick another name."
    ))
}

/// Arrow errors: not expected once the plan is built.
fn failed(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("The records could not be split into groups.").with_detail(e.to_string())
}
