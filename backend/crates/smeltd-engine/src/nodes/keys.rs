//! Key fields of a record encoded as comparable bytes, shared by the nodes
//! that compare or hash records on a few fields (unique rows, grouping,
//! joins, lookups).
//!
//! Arrow's row format turns the key fields of every record into one byte
//! string: two records have equal keys exactly when their bytes are equal
//! (nulls equal nulls), and the bytes sort like the values. Comparing or
//! hashing a key is then a slice compare or hash, whatever the field types.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_row::{RowConverter, Rows, SortField};
use arrow_schema::{DataType, Schema, SchemaRef, SortOptions};
use smeltd_core::{Diagnostic, KeyPath};
use smeltd_spec::suggest;

/// Encodes the key fields of each batch, reusing its buffers.
pub(crate) struct KeyRows {
    /// Key field names, or `None` for every incoming field.
    names: Option<Vec<String>>,
    /// Config path of the key list, for missing fields.
    at: KeyPath,
    /// Incoming fields of the last layout, and the key column indices.
    layout: Option<(SchemaRef, Vec<usize>)>,
    /// Encoder for the current key types, with its buffer.
    codec: Option<(Vec<DataType>, RowConverter, Rows)>,
    /// Key columns of the batch being encoded (reused).
    columns: Vec<ArrayRef>,
    /// Order the bytes sort in (ascending, nulls first by default).
    order: SortOptions,
}

impl KeyRows {
    /// Keys made of `names` (written at config path `at`), or of every
    /// incoming field when `names` is `None`.
    pub fn new(names: Option<Vec<String>>, at: KeyPath) -> Self {
        Self {
            names,
            at,
            layout: None,
            codec: None,
            columns: Vec::new(),
            order: SortOptions::default(),
        }
    }

    /// The same keys, encoded so their bytes sort in `order`.
    pub fn ordered(mut self, order: SortOptions) -> Self {
        self.order = order;
        self
    }

    /// Encodes the keys of every record of `batch`. The flag is true when
    /// the key types changed since the last batch (or this is the first):
    /// keys encoded before are then not comparable with these and must be
    /// forgotten.
    ///
    /// # Errors
    /// A key names no incoming field (at its config path), or Arrow can't
    /// encode a key type.
    pub fn encode(&mut self, batch: &RecordBatch) -> Result<(&Rows, bool), Diagnostic> {
        self.indices(batch.schema_ref())?;
        let indices = &self.layout.as_ref().expect("set by indices").1;
        self.columns.clear();
        self.columns
            .extend(indices.iter().map(|&i| batch.column(i).clone()));
        let fits = self.codec.as_ref().is_some_and(|(types, _, _)| {
            types.len() == self.columns.len()
                && types
                    .iter()
                    .zip(&self.columns)
                    .all(|(t, c)| t == c.data_type())
        });
        if !fits {
            let types: Vec<DataType> = self.columns.iter().map(|c| c.data_type().clone()).collect();
            let fields = types
                .iter()
                .map(|t| SortField::new_with_options(t.clone(), self.order))
                .collect();
            let converter = RowConverter::new(fields).map_err(|e| unusable(&e))?;
            let rows = converter.empty_rows(batch.num_rows(), 0);
            self.codec = Some((types, converter, rows));
        }
        let (_, converter, rows) = self.codec.as_mut().expect("set just above");
        rows.clear();
        converter
            .append(rows, &self.columns)
            .map_err(|e| unusable(&e))?;
        Ok((rows, !fits))
    }

    /// Works out the key column indices for `schema` into `layout`, once
    /// per set of fields.
    fn indices(&mut self, schema: &SchemaRef) -> Result<(), Diagnostic> {
        let fits = self
            .layout
            .as_ref()
            .is_some_and(|(s, _)| Arc::ptr_eq(s, schema) || **s == **schema);
        if !fits {
            let indices = match &self.names {
                None => (0..schema.fields().len()).collect(),
                Some(names) => names
                    .iter()
                    .enumerate()
                    .map(|(i, n)| find(schema, n, self.at.clone().index(i)))
                    .collect::<Result<_, _>>()?,
            };
            self.layout = Some((schema.clone(), indices));
        }
        Ok(())
    }
}

/// Index of field `name` in `schema`, or an error at `at` suggesting a
/// close name.
pub(crate) fn find(schema: &Schema, name: &str, at: KeyPath) -> Result<usize, Diagnostic> {
    schema.index_of(name).map_err(|_| {
        let names = schema.fields().iter().map(|f| f.name().as_str());
        Diagnostic::error(format!(
            "The records have no field \"{name}\".{}",
            suggest::hint(name, names)
        ))
        .at_path(at)
    })
}

/// Checks a configured key list: at least one field, each named once.
///
/// # Errors
/// An empty list (at `at`) or a name listed twice (at its entry).
pub(crate) fn check_names(names: &[String], at: &KeyPath) -> Result<(), Diagnostic> {
    if names.is_empty() {
        return Err(Diagnostic::error("Name at least one field.").at_path(at.clone()));
    }
    for (i, n) in names.iter().enumerate() {
        if names[..i].contains(n) {
            return Err(Diagnostic::error(format!(
                "The field \"{n}\" is listed twice. Name each field once."
            ))
            .at_path(at.clone().index(i)));
        }
    }
    Ok(())
}

/// A key type Arrow's row format can't encode (none of the flat types).
fn unusable(e: &arrow_schema::ArrowError) -> Diagnostic {
    Diagnostic::error("The key fields can't be compared.").with_detail(e.to_string())
}

#[cfg(test)]
mod tests {
    use arrow_array::{Int64Array, StringArray};

    use super::*;

    /// Batch with an integer `n` and a text `s`.
    fn batch(n: &[Option<i64>], s: &[&str]) -> RecordBatch {
        let n: ArrayRef = Arc::new(Int64Array::from(n.to_vec()));
        let s: ArrayRef = Arc::new(StringArray::from(s.to_vec()));
        RecordBatch::try_from_iter([("n", n), ("s", s)]).expect("batch")
    }

    /// Records with equal key fields encode to equal bytes; other fields
    /// don't matter, and nulls equal nulls.
    #[test]
    fn equal_keys_equal_bytes() {
        let mut k = KeyRows::new(Some(vec!["n".into()]), KeyPath::root());
        let b = batch(
            &[Some(1), Some(1), Some(2), None, None],
            &["a", "b", "a", "x", "y"],
        );
        let (rows, fresh) = k.encode(&b).expect("encodes");
        assert!(fresh);
        assert_eq!(rows.row(0), rows.row(1));
        assert_ne!(rows.row(1), rows.row(2));
        assert_eq!(rows.row(3), rows.row(4));
        assert_ne!(rows.row(2), rows.row(3));
    }

    /// Without names every field is a key; the buffer is reused and the
    /// codec kept while the types stay the same.
    #[test]
    fn all_fields_and_reuse() {
        let mut k = KeyRows::new(None, KeyPath::root());
        let (rows, _) = k
            .encode(&batch(&[Some(1), Some(1)], &["a", "b"]))
            .expect("ok");
        assert_ne!(rows.row(0), rows.row(1));
        let (rows, fresh) = k.encode(&batch(&[Some(5)], &["a"])).expect("ok");
        assert!(!fresh);
        assert_eq!(rows.num_rows(), 1);
    }

    /// Ordered keys sort their bytes like the values, nulls where asked.
    #[test]
    fn ordered_bytes() {
        let order = SortOptions::new(false, false);
        let mut k = KeyRows::new(Some(vec!["n".into()]), KeyPath::root()).ordered(order);
        let (rows, _) = k
            .encode(&batch(&[Some(1), Some(2), None], &["a", "b", "c"]))
            .expect("ok");
        assert!(rows.row(0) < rows.row(1));
        assert!(rows.row(1) < rows.row(2), "nulls last");
    }

    /// A key that changes type gets a fresh codec and says so.
    #[test]
    fn new_types_new_codec() {
        let mut k = KeyRows::new(Some(vec!["n".into()]), KeyPath::root());
        k.encode(&batch(&[Some(1)], &["a"])).expect("ok");
        let s: ArrayRef = Arc::new(StringArray::from(vec!["1"]));
        let other = RecordBatch::try_from_iter([("n", s)]).expect("batch");
        let (_, fresh) = k.encode(&other).expect("ok");
        assert!(fresh);
    }

    /// A missing key field fails at its config path with a suggestion.
    #[test]
    fn missing_field() {
        let mut k = KeyRows::new(
            Some(vec!["s".into(), "nn".into()]),
            KeyPath::root().key("fields"),
        );
        let d = k.encode(&batch(&[Some(1)], &["a"])).expect_err("fails");
        assert!(d.summary.contains("\"nn\""), "{}", d.summary);
        assert!(d.summary.contains("Did you mean \"n\""), "{}", d.summary);
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("fields[1]")
        );
    }

    /// Key lists must be non-empty and name each field once.
    #[test]
    fn checks_names() {
        let at = KeyPath::root().key("fields");
        assert!(check_names(&["a".into(), "b".into()], &at).is_ok());
        let d = check_names(&[], &at).expect_err("empty");
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("fields")
        );
        let d = check_names(&["a".into(), "a".into()], &at).expect_err("twice");
        assert!(d.summary.contains("twice"));
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("fields[1]")
        );
    }
}
