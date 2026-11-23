//! Field lists of the writing nodes: which incoming field goes to which
//! column, and their checks.

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::plan::Pick;

/// One field written to one column.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FieldColumn {
    /// Incoming field.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub name: String,
    /// Column it goes to; the field's name when left out.
    #[serde(default)]
    pub column: Option<String>,
}

impl FieldColumn {
    /// The column the field goes to.
    pub(crate) fn column(&self) -> &str {
        self.column.as_deref().unwrap_or(&self.name)
    }

    /// The list `fields` (at config key `key`) as plan picks; `keys` are
    /// marked as such.
    pub(crate) fn picks(fields: &[Self], key: &str, keys: bool) -> Vec<Pick> {
        fields
            .iter()
            .enumerate()
            .map(|(i, f)| Pick {
                field: f.name.clone(),
                column: f.column().to_owned(),
                at: Some(KeyPath::root().key(key).index(i)),
                key: keys,
            })
            .collect()
    }
}

/// Checks a field list at config key `key`: not empty, every name and
/// column set, no column written twice, here or in `taken` (columns other
/// lists already write).
///
/// # Errors
/// The first problem, pointed at it.
pub(crate) fn check_fields(
    fields: &[FieldColumn],
    key: &str,
    taken: &[FieldColumn],
) -> Result<(), Diagnostic> {
    let at = |i: usize, k: &str| KeyPath::root().key(key).index(i).key(k);
    if fields.is_empty() {
        return Err(Diagnostic::error(format!(
            "\"{key}\" lists no field. Leave it out to write every field."
        ))
        .at_path(KeyPath::root().key(key)));
    }
    for (i, f) in fields.iter().enumerate() {
        if f.name.trim().is_empty() {
            return Err(Diagnostic::error("The field name can't be empty.").at_path(at(i, "name")));
        }
        if f.column().trim().is_empty() {
            return Err(
                Diagnostic::error("The column name can't be empty.").at_path(at(i, "column"))
            );
        }
        if fields[..i]
            .iter()
            .chain(taken)
            .any(|g| g.column() == f.column())
        {
            return Err(
                Diagnostic::error(format!("Column \"{}\" is written twice.", f.column()))
                    .at_path(at(i, "column")),
            );
        }
    }
    Ok(())
}
