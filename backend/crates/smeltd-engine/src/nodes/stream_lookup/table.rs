//! The lookup table of `stream_lookup`: every lookup record's key in a hash
//! table pointing at its values, and the enriching of the main records.

use std::hash::BuildHasher;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, UInt32Array, new_null_array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use arrow_select::take::take;
use hashbrown::{DefaultHashBuilder, HashTable};
use smeltd_core::{Diagnostic, KeyPath};

use super::StreamLookupConfig;
use crate::nodes::database_lookup::Missing;
use crate::nodes::keys::{KeyRows, find};
use crate::pipeline::{Input, NodeIo, Rejection};

/// Error code of a record no lookup record matches.
const NOT_FOUND: &str = "not_found";

/// Lookup records by key, and how to enrich the main records with them.
pub(super) struct Table {
    /// Encodes the keys of the main records.
    keys: KeyRows,
    /// Key types of the lookup side, `None` with no lookup records.
    key_types: Option<Vec<DataType>>,
    /// Main key field names, for type errors.
    key_names: Vec<String>,
    /// Key bytes of every lookup record kept, back to back.
    arena: Vec<u8>,
    /// Kept keys as `(start, end, row)`: `arena` range and row of `values`.
    table: HashTable<(usize, usize, u32)>,
    /// Hashes key bytes.
    hasher: DefaultHashBuilder,
    /// Added fields of every lookup record, renamed, in arrival order;
    /// `None` with no lookup records.
    values: Option<RecordBatch>,
    /// Names of the added fields.
    added: Vec<String>,
    /// What happens to an unmatched record.
    missing: Missing,
    /// Output fields for the last main fields seen.
    out: Option<(SchemaRef, SchemaRef)>,
    /// Main rows sent (reused).
    rows: Vec<u32>,
    /// Lookup row of each sent row, `None` when unmatched (reused).
    picks: Vec<Option<u32>>,
    /// Unmatched records to reject (reused).
    lost: Vec<Rejection>,
}

impl Table {
    /// Reads the whole `lookup` stream into a table per `config`.
    ///
    /// # Errors
    /// A key or value names no lookup field, the lookup records change
    /// fields midway, or Arrow can't encode a key type.
    pub async fn load(config: &StreamLookupConfig, mut lookup: Input) -> Result<Self, Diagnostic> {
        let names: Vec<String> = config.keys.iter().map(|k| k.name.clone()).collect();
        let lookup_names: Vec<String> = config
            .keys
            .iter()
            .map(|k| k.lookup.clone().unwrap_or_else(|| k.name.clone()))
            .collect();
        let added = config
            .values
            .iter()
            .map(|v| v.name.clone().unwrap_or_else(|| v.field.clone()))
            .collect();
        let mut table = Self {
            keys: KeyRows::new(Some(names.clone()), KeyPath::root().key("keys")),
            key_types: None,
            key_names: names,
            arena: Vec::new(),
            table: HashTable::new(),
            hasher: DefaultHashBuilder::default(),
            values: None,
            added,
            missing: config.missing,
            out: None,
            rows: Vec::new(),
            picks: Vec::new(),
            lost: Vec::new(),
        };
        let mut loader = Loader::new(config, lookup_names);
        let mut parts = Vec::new();
        while let Some(b) = lookup.recv().await {
            parts.push(loader.add(&mut table, &b)?);
        }
        if let Some(first) = parts.first() {
            let values = concat_batches(&first.schema(), &parts).map_err(|e| {
                Diagnostic::error("The lookup records could not be gathered.")
                    .with_detail(e.to_string())
            })?;
            table.values = Some(values);
            table.key_types = loader.types;
        }
        Ok(table)
    }

    /// Sends `batch` on with the looked-up values added, as `missing` says.
    /// Returns `false` once nothing downstream listens.
    ///
    /// # Errors
    /// A key names no field, key types differ from the lookup side, an
    /// added field clashes, or a rejection without an error link.
    pub async fn enrich(
        &mut self,
        io: &mut NodeIo,
        batch: &RecordBatch,
    ) -> Result<bool, Diagnostic> {
        let out = self.out_schema(batch.schema_ref())?;
        self.matches(batch)?;
        io.output.reject(batch, &self.lost).await?;
        if self.rows.is_empty() {
            return Ok(true);
        }
        let mut columns: Vec<ArrayRef> = if self.rows.len() == batch.num_rows() {
            batch.columns().to_vec()
        } else {
            let rows = UInt32Array::from(self.rows.clone());
            pick(batch.columns(), &rows)?
        };
        match &self.values {
            Some(values) => {
                let picks = UInt32Array::from(self.picks.clone());
                columns.extend(pick(values.columns(), &picks)?);
            }
            None => columns.extend(
                self.added
                    .iter()
                    .map(|_| new_null_array(&DataType::Null, self.rows.len())),
            ),
        }
        let out = RecordBatch::try_new(out, columns).map_err(|e| {
            Diagnostic::error("The looked-up records could not be built.")
                .with_detail(e.to_string())
        })?;
        Ok(io.output.send(out).await)
    }

    /// Fills `rows`, `picks` and `lost` for `batch`.
    fn matches(&mut self, batch: &RecordBatch) -> Result<(), Diagnostic> {
        let (keys, fresh) = self.keys.encode(batch)?;
        if fresh {
            check_types(
                batch.schema_ref(),
                &self.key_names,
                self.key_types.as_deref(),
            )?;
        }
        let nulls = null_keys(batch, &self.key_names);
        self.rows.clear();
        self.picks.clear();
        self.lost.clear();
        for i in 0..keys.num_rows() {
            let found = if nulls.as_ref().is_some_and(|n| n[i]) {
                None
            } else {
                let key = keys.row(i).data();
                let arena = &self.arena;
                self.table
                    .find(self.hasher.hash_one(key), |&(s, e, _)| &arena[s..e] == key)
                    .map(|&(_, _, row)| row)
            };
            let row = u32::try_from(i).expect("batch rows fit u32");
            match (found, self.missing) {
                (Some(_), _) | (None, Missing::Keep) => {
                    self.rows.push(row);
                    self.picks.push(found);
                }
                (None, Missing::Drop) => {}
                (None, Missing::Reject) => self.lost.push(Rejection::new(
                    i,
                    NOT_FOUND,
                    "No lookup record matches the key.",
                )),
            }
        }
        Ok(())
    }

    /// Output fields for main fields `schema`: those, then the added ones
    /// (nullable). Worked out once per set of fields.
    fn out_schema(&mut self, schema: &SchemaRef) -> Result<SchemaRef, Diagnostic> {
        if let Some((s, out)) = &self.out
            && (Arc::ptr_eq(s, schema) || **s == **schema)
        {
            return Ok(out.clone());
        }
        let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        for (i, name) in self.added.iter().enumerate() {
            if schema.field_with_name(name).is_ok() {
                return Err(Diagnostic::error(format!(
                    "The records already have a field \"{name}\". Give the added field another name."
                ))
                .at_path(KeyPath::root().key("values").index(i)));
            }
            let ty = self
                .values
                .as_ref()
                .map_or(DataType::Null, |v| v.schema().field(i).data_type().clone());
            fields.push(Field::new(name, ty, true));
        }
        let out = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
        self.out = Some((schema.clone(), out.clone()));
        Ok(out)
    }
}

/// Reads lookup batches into a [`Table`].
struct Loader {
    /// Encodes the lookup keys.
    keys: KeyRows,
    /// Lookup key field names.
    names: Vec<String>,
    /// Lookup value field names.
    fields: Vec<String>,
    /// Fields of the first lookup batch.
    schema: Option<SchemaRef>,
    /// Key types of the lookup side.
    types: Option<Vec<DataType>>,
    /// Lookup records kept so far (rows of the gathered values).
    rows: u32,
}

impl Loader {
    /// Loader keyed on lookup fields `names`.
    fn new(config: &StreamLookupConfig, names: Vec<String>) -> Self {
        Self {
            keys: KeyRows::new(Some(names.clone()), KeyPath::root().key("keys")),
            names,
            fields: config.values.iter().map(|v| v.field.clone()).collect(),
            schema: None,
            types: None,
            rows: 0,
        }
    }

    /// Adds the keys of `b` to `table`; returns its value fields renamed.
    fn add(&mut self, table: &mut Table, b: &RecordBatch) -> Result<RecordBatch, Diagnostic> {
        let schema = b.schema();
        match &self.schema {
            None => {
                self.types = Some(key_types(&schema, &self.names)?);
                self.schema = Some(schema.clone());
            }
            // Nullability may differ batch to batch; names and types may not.
            Some(s) if !same_fields(s, &schema) => {
                return Err(Diagnostic::error(
                    "The lookup records changed their fields midway; send them all with the same fields.",
                ));
            }
            Some(_) => {}
        }
        let nulls = null_keys(b, &self.names);
        let (keys, _) = self.keys.encode(b)?;
        for i in 0..keys.num_rows() {
            if nulls.as_ref().is_some_and(|n| n[i]) {
                continue;
            }
            let key = keys.row(i).data();
            let hash = table.hasher.hash_one(key);
            let arena = &table.arena;
            let row = self.rows + u32::try_from(i).expect("batch rows fit u32");
            if table
                .table
                .find(hash, |&(s, e, _)| &arena[s..e] == key)
                .is_none()
            {
                let start = table.arena.len();
                table.arena.extend_from_slice(key);
                let (arena, hasher) = (&table.arena, &table.hasher);
                table
                    .table
                    .insert_unique(hash, (start, arena.len(), row), |&(s, e, _)| {
                        hasher.hash_one(&arena[s..e])
                    });
            }
        }
        self.rows += u32::try_from(b.num_rows()).expect("batch rows fit u32");
        let mut fields = Vec::with_capacity(self.fields.len());
        let mut columns = Vec::with_capacity(self.fields.len());
        for (i, (f, name)) in self.fields.iter().zip(&table.added).enumerate() {
            let at = KeyPath::root().key("values").index(i).key("field");
            let c = find(&schema, f, at)?;
            fields.push(Field::new(name, schema.field(c).data_type().clone(), true));
            columns.push(b.column(c).clone());
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(|e| {
            Diagnostic::error("The lookup values could not be read.").with_detail(e.to_string())
        })
    }
}

/// True when `a` and `b` have the same field names and types, in order.
fn same_fields(a: &Schema, b: &Schema) -> bool {
    a.fields().len() == b.fields().len()
        && a.fields()
            .iter()
            .zip(b.fields())
            .all(|(x, y)| x.name() == y.name() && x.data_type() == y.data_type())
}

/// Types of key fields `names` in `schema`.
fn key_types(schema: &Schema, names: &[String]) -> Result<Vec<DataType>, Diagnostic> {
    names
        .iter()
        .enumerate()
        .map(|(i, n)| {
            let at = KeyPath::root().key("keys").index(i).key("lookup");
            find(schema, n, at).map(|c| schema.field(c).data_type().clone())
        })
        .collect()
}

/// Fails when the main key types differ from the lookup ones (`None`: no
/// lookup records, anything goes).
fn check_types(
    schema: &Schema,
    names: &[String],
    lookup: Option<&[DataType]>,
) -> Result<(), Diagnostic> {
    let Some(lookup) = lookup else {
        return Ok(());
    };
    for (i, (n, lt)) in names.iter().zip(lookup).enumerate() {
        let at = KeyPath::root().key("keys").index(i);
        let t = schema.field(find(schema, n, at.clone())?).data_type();
        if t != lt {
            return Err(Diagnostic::error(format!(
                "The key \"{n}\" is {t} but its lookup field is {lt}. Convert one first."
            ))
            .at_path(at));
        }
    }
    Ok(())
}

/// Per row, whether any key field `names` of `b` is null; `None` when no
/// key field holds a null (or names a missing field, reported elsewhere).
fn null_keys(b: &RecordBatch, names: &[String]) -> Option<Vec<bool>> {
    let cols: Vec<&ArrayRef> = names
        .iter()
        .filter_map(|n| b.schema().index_of(n).ok().map(|i| b.column(i)))
        .filter(|c| c.null_count() > 0)
        .collect();
    if cols.is_empty() {
        return None;
    }
    Some(
        (0..b.num_rows())
            .map(|i| cols.iter().any(|c| c.is_null(i)))
            .collect(),
    )
}

/// `columns` at `rows` (null rows give null values).
fn pick(columns: &[ArrayRef], rows: &UInt32Array) -> Result<Vec<ArrayRef>, Diagnostic> {
    columns
        .iter()
        .map(|c| take(c, rows, None))
        .collect::<Result<_, _>>()
        .map_err(|e| {
            Diagnostic::error("The looked-up values could not be picked.")
                .with_detail(e.to_string())
        })
}
