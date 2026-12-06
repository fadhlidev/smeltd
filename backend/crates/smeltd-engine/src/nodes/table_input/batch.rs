//! Batches of query results from any driver: each column has a smeltd
//! type, and drivers hand in values as [`Cell`]s, which go straight into
//! the Arrow builders with no copy in between.

use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float64Builder, Int64Builder,
    StringBuilder, TimestampMicrosecondBuilder,
};
use arrow_array::types::{Decimal128Type, DecimalType as _};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{Schema, SchemaRef};
use chrono::{Datelike as _, NaiveDate};
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use crate::nodes::file_read::arrow_problem;
use crate::pipeline::{BATCH_ROWS, NodeIo};

/// Where the batches of a query result go: on to the next node, or kept
/// by a node that reads a result for itself.
pub(crate) trait Sink {
    /// Takes `batch`. False once nothing listens any more, so the reader
    /// can stop.
    fn take(&mut self, batch: RecordBatch) -> impl Future<Output = bool> + Send;
}

impl Sink for NodeIo {
    /// Sends `batch` on to the next nodes.
    fn take(&mut self, batch: RecordBatch) -> impl Future<Output = bool> + Send {
        self.output.send(batch)
    }
}

impl Sink for Vec<RecordBatch> {
    /// Keeps `batch`; always listens.
    fn take(&mut self, batch: RecordBatch) -> impl Future<Output = bool> + Send {
        self.push(batch);
        std::future::ready(true)
    }
}
use crate::types::{self, DECIMAL_PRECISION, DEFAULT_SCALE};

/// One value as a driver read it, in the form its Arrow array stores.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Cell<'a> {
    /// SQL null.
    Null,
    /// An integer.
    Int(i64),
    /// A floating point number.
    Float(f64),
    /// A boolean.
    Bool(bool),
    /// Text, also for JSON.
    Text(&'a str),
    /// A big_number, scaled to [`DEFAULT_SCALE`] digits after the point.
    Decimal(i128),
    /// Days since 1970-01-01.
    Date(i32),
    /// Microseconds since 1970-01-01 00:00 UTC.
    Timestamp(i64),
    /// Bytes.
    Bytes(&'a [u8]),
}

/// The Arrow builder of one column.
enum Col {
    /// Integers.
    Int(Int64Builder),
    /// Floating point numbers.
    Float(Float64Builder),
    /// Booleans.
    Bool(BooleanBuilder),
    /// Text and JSON.
    Text(StringBuilder),
    /// Exact decimals at [`DEFAULT_SCALE`].
    Decimal(Decimal128Builder),
    /// Dates.
    Date(Date32Builder),
    /// Timestamps in microseconds, UTC.
    Timestamp(TimestampMicrosecondBuilder),
    /// Bytes.
    Bytes(BinaryBuilder),
}

impl Col {
    /// An empty builder for values of `ty`, sized for a full batch.
    fn new(ty: ValueType) -> Self {
        let n = BATCH_ROWS;
        match ty {
            ValueType::Integer => Self::Int(Int64Builder::with_capacity(n)),
            ValueType::Number => Self::Float(Float64Builder::with_capacity(n)),
            ValueType::Boolean => Self::Bool(BooleanBuilder::with_capacity(n)),
            ValueType::String | ValueType::Json => {
                Self::Text(StringBuilder::with_capacity(n, n * 16))
            }
            ValueType::BigNumber => Self::Decimal(
                Decimal128Builder::with_capacity(n)
                    .with_data_type(types::data_type(ty, Some(DEFAULT_SCALE))),
            ),
            ValueType::Date => Self::Date(Date32Builder::with_capacity(n)),
            ValueType::Timestamp => Self::Timestamp(
                TimestampMicrosecondBuilder::with_capacity(n).with_timezone(types::TIMESTAMP_TZ),
            ),
            ValueType::Binary => Self::Bytes(BinaryBuilder::with_capacity(n, n * 16)),
        }
    }

    /// Appends `cell`.
    ///
    /// # Errors
    /// The cell is of another kind than the column: a driver bug, reported
    /// rather than stored wrong.
    fn push(&mut self, cell: Cell<'_>) -> Result<(), String> {
        match (self, cell) {
            (Self::Int(b), Cell::Null) => b.append_null(),
            (Self::Float(b), Cell::Null) => b.append_null(),
            (Self::Bool(b), Cell::Null) => b.append_null(),
            (Self::Text(b), Cell::Null) => b.append_null(),
            (Self::Decimal(b), Cell::Null) => b.append_null(),
            (Self::Date(b), Cell::Null) => b.append_null(),
            (Self::Timestamp(b), Cell::Null) => b.append_null(),
            (Self::Bytes(b), Cell::Null) => b.append_null(),
            (Self::Int(b), Cell::Int(v)) => b.append_value(v),
            (Self::Float(b), Cell::Float(v)) => b.append_value(v),
            (Self::Bool(b), Cell::Bool(v)) => b.append_value(v),
            (Self::Text(b), Cell::Text(v)) => b.append_value(v),
            (Self::Decimal(b), Cell::Decimal(v)) => b.append_value(v),
            (Self::Date(b), Cell::Date(v)) => b.append_value(v),
            (Self::Timestamp(b), Cell::Timestamp(v)) => b.append_value(v),
            (Self::Bytes(b), Cell::Bytes(v)) => b.append_value(v),
            (_, c) => return Err(format!("the driver gave {c:?} for this column")),
        }
        Ok(())
    }

    /// The array of the values so far, leaving the builder empty.
    fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Int(b) => Arc::new(b.finish()),
            Self::Float(b) => Arc::new(b.finish()),
            Self::Bool(b) => Arc::new(b.finish()),
            Self::Text(b) => Arc::new(b.finish()),
            Self::Decimal(b) => Arc::new(b.finish()),
            Self::Date(b) => Arc::new(b.finish()),
            Self::Timestamp(b) => Arc::new(b.finish()),
            Self::Bytes(b) => Arc::new(b.finish()),
        }
    }
}

/// The columns of a result and the records read into the batch being
/// built.
pub(crate) struct Batch {
    /// Column names, for messages.
    names: Vec<String>,
    /// One builder per column.
    cols: Vec<Col>,
    /// Schema of every batch.
    schema: SchemaRef,
    /// Records in the batch being built.
    rows: usize,
}

impl Batch {
    /// A batch for columns named and typed by `columns`.
    ///
    /// # Errors
    /// Two columns with one name, pointed at `at`.
    pub(crate) fn new(columns: Vec<(String, ValueType)>, at: &KeyPath) -> Result<Self, Diagnostic> {
        for (i, (name, _)) in columns.iter().enumerate() {
            if columns[..i].iter().any(|(n, _)| n == name) {
                return Err(Diagnostic::error(format!(
                    "Two columns are named \"{name}\". Give one of them another name with \"AS\"."
                ))
                .at_path(at.clone()));
            }
        }
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|(n, t)| types::field(n, *t, Some(DEFAULT_SCALE)))
                .collect::<Vec<_>>(),
        ));
        let cols = columns.iter().map(|(_, t)| Col::new(*t)).collect();
        let names = columns.into_iter().map(|(n, _)| n).collect();
        Ok(Self {
            names,
            cols,
            schema,
            rows: 0,
        })
    }

    /// Records in the batch being built.
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.rows
    }

    /// Schema of every batch.
    pub(crate) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Appends `cell` to column `i` of record number `n` (from 1, for
    /// messages). Call [`Batch::end_row`] once every column has a value.
    ///
    /// # Errors
    /// The cell doesn't fit the column; see [`Batch::bad`].
    pub(crate) fn push(&mut self, i: usize, n: u64, cell: Cell<'_>) -> Result<(), Diagnostic> {
        self.cols[i].push(cell).map_err(|e| self.bad(i, n, e))
    }

    /// Appends one all-null row (used by outer joins when a query returns no rows).
    pub(crate) fn push_nulls(&mut self) {
        for col in &mut self.cols {
            let _ = col.push(Cell::Null);
        }
        self.rows += 1;
    }

    /// Counts the record whose values were just pushed.
    pub(crate) fn end_row(&mut self) {
        self.rows += 1;
    }

    /// The problem for column `i` of record `n` with the driver's `detail`.
    pub(crate) fn bad(&self, i: usize, n: u64, detail: impl Into<String>) -> Diagnostic {
        Diagnostic::error(format!(
            "Column \"{}\" of record {n} could not be read.",
            self.names[i]
        ))
        .with_detail(detail)
    }

    /// The batch of the records since the last one; builders start over.
    ///
    /// # Errors
    /// Only on a bug: columns are built to match the schema.
    pub(crate) fn finish(&mut self) -> Result<RecordBatch, Diagnostic> {
        let arrays: Vec<ArrayRef> = self.cols.iter_mut().map(Col::finish).collect();
        self.rows = 0;
        RecordBatch::try_new(self.schema.clone(), arrays).map_err(arrow_problem)
    }

    /// Sends the batch on once it is full. False once nothing downstream
    /// listens, so the reader can stop.
    ///
    /// # Errors
    /// See [`Batch::finish`].
    pub(super) async fn send_full(&mut self, io: &mut impl Sink) -> Result<bool, Diagnostic> {
        if self.rows < BATCH_ROWS {
            return Ok(true);
        }
        Ok(io.take(self.finish()?).await)
    }

    /// Sends the records left over at the end of the result, if any.
    ///
    /// # Errors
    /// See [`Batch::finish`].
    pub(super) async fn send_rest(&mut self, io: &mut impl Sink) -> Result<(), Diagnostic> {
        if self.rows > 0 {
            io.take(self.finish()?).await;
        }
        Ok(())
    }
}

/// Days since 1970-01-01 of `d`, as Arrow stores dates.
pub(super) fn days(d: NaiveDate) -> i32 {
    /// Days from 0001-01-01 to 1970-01-01.
    const EPOCH_DAYS_FROM_CE: i32 = 719_163;
    d.num_days_from_ce() - EPOCH_DAYS_FROM_CE
}

/// The big_number of the decimal `value × 10^-scale`, at [`DEFAULT_SCALE`].
///
/// # Errors
/// More digits after the point than [`DEFAULT_SCALE`] (the value would be
/// rounded) or more than [`DECIMAL_PRECISION`] digits in all.
pub(super) fn rescale(value: i128, scale: u8) -> Result<i128, String> {
    let target = DEFAULT_SCALE.unsigned_abs();
    let scaled = if scale <= target {
        10_i128
            .checked_pow(u32::from(target - scale))
            .and_then(|f| value.checked_mul(f))
    } else {
        let f = 10_i128.pow(u32::from(scale - target));
        if value % f != 0 {
            return Err(format!(
                "the value has more than {DEFAULT_SCALE} digits after the point; round it in the query"
            ));
        }
        Some(value / f)
    };
    scaled
        .filter(|v| Decimal128Type::is_valid_decimal_precision(*v, DECIMAL_PRECISION))
        .ok_or_else(|| format!("the value has more than {DECIMAL_PRECISION} digits"))
}

/// The problem for a column whose database type has no smeltd type.
pub(crate) fn unreadable(name: &str, type_name: &str, at: &KeyPath) -> Diagnostic {
    Diagnostic::error(format!(
        "Column \"{name}\" has the type {}, which can't be read. Cast it in the query to a type that can.",
        type_name.to_lowercase()
    ))
    .at_path(at.clone())
}

#[cfg(test)]
mod tests {
    use arrow_array::Array as _;
    use arrow_array::cast::AsArray as _;
    use arrow_array::types::{Decimal128Type, Int64Type};

    use super::*;

    /// Every cell kind lands in its column; nulls stay null.
    #[test]
    fn builds_every_type() {
        use ValueType as T;
        let cols = [
            T::Integer,
            T::Number,
            T::Boolean,
            T::String,
            T::BigNumber,
            T::Date,
            T::Timestamp,
            T::Binary,
            T::Json,
        ];
        let mut b = Batch::new(
            cols.iter().map(|t| (format!("{t:?}"), *t)).collect(),
            &KeyPath::root(),
        )
        .expect("batch");
        let cells = [
            Cell::Int(7),
            Cell::Float(1.5),
            Cell::Bool(true),
            Cell::Text("x"),
            Cell::Decimal(125),
            Cell::Date(3),
            Cell::Timestamp(9),
            Cell::Bytes(&[1]),
            Cell::Text("{}"),
        ];
        for (i, c) in cells.into_iter().enumerate() {
            b.push(i, 1, c).expect("fits");
        }
        b.end_row();
        for i in 0..cols.len() {
            b.push(i, 2, Cell::Null).expect("null");
        }
        b.end_row();
        assert_eq!(b.len(), 2);
        let out = b.finish().expect("batch");
        assert_eq!(b.len(), 0);
        assert_eq!(out.num_rows(), 2);
        assert_eq!(out.column(0).as_primitive::<Int64Type>().value(0), 7);
        assert_eq!(out.column(4).as_primitive::<Decimal128Type>().value(0), 125);
        assert_eq!(out.column(3).as_string::<i32>().value(0), "x");
        assert!(out.columns().iter().all(|c| c.is_null(1)));
        assert_eq!(
            out.schema()
                .field(8)
                .metadata()
                .get(types::TYPE_KEY)
                .map(String::as_str),
            Some("json")
        );
    }

    /// A cell of the wrong kind names the column and record.
    #[test]
    fn refuses_wrong_cells() {
        let mut b =
            Batch::new(vec![("a".into(), ValueType::Integer)], &KeyPath::root()).expect("batch");
        let d = b.push(0, 4, Cell::Text("x")).expect_err("wrong kind");
        assert_eq!(d.summary, "Column \"a\" of record 4 could not be read.");
        assert!(d.detail.expect("detail").contains("Text"));
    }

    /// Decimals of any scale come to scale 10 exactly, or fail.
    #[test]
    fn rescales_decimals() {
        assert_eq!(rescale(125, 1), Ok(125 * 10_i128.pow(9)));
        assert_eq!(rescale(-7, 10), Ok(-7));
        assert_eq!(rescale(1_000, 12), Ok(10));
        assert!(
            rescale(1_001, 12)
                .expect_err("fine")
                .contains("after the point")
        );
        assert!(
            rescale(10_i128.pow(30), 0)
                .expect_err("big")
                .contains("38 digits")
        );
        assert!(
            rescale(i128::MAX, 0)
                .expect_err("overflow")
                .contains("38 digits")
        );
        let d = NaiveDate::from_ymd_opt(1970, 1, 2).expect("date");
        assert_eq!(days(d), 1);
    }

    /// Full batches go downstream; the rest goes at the end.
    #[tokio::test]
    async fn sends_full_batches_and_the_rest() {
        let mut b =
            Batch::new(vec![("a".into(), ValueType::Integer)], &KeyPath::root()).expect("batch");
        let (mut io, out) = crate::nodes::testing::io(None);
        for n in 0..BATCH_ROWS + 1 {
            b.push(0, 1, Cell::Int(n as i64)).expect("push");
            b.end_row();
            assert!(b.send_full(&mut io).await.expect("send"));
        }
        b.send_rest(&mut io).await.expect("rest");
        b.send_rest(&mut io).await.expect("nothing left");
        drop(io);
        let mut got = Vec::new();
        while let Ok(batch) = out.recv().await {
            got.push(batch.num_rows());
        }
        assert_eq!(got, [BATCH_ROWS, 1]);
    }

    /// Two columns with one name are refused at the key.
    #[test]
    fn refuses_duplicate_names() {
        let at = KeyPath::root().key("sql");
        let cols = vec![
            ("a".into(), ValueType::Integer),
            ("a".into(), ValueType::String),
        ];
        let d = Batch::new(cols, &at).err().expect("duplicate");
        assert!(d.summary.contains("Two columns are named \"a\""));
        assert_eq!(d.location.path, Some(at.clone()));
        let d = unreadable("g", "GEOMETRY", &at);
        assert!(d.summary.contains("the type geometry"), "{}", d.summary);
    }
}
