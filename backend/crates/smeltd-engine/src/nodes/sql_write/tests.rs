//! Tests of the statement text and value binding helpers.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array,
    RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema};

use super::bind::{Col, Cols, insert_sql, max_params, normal, rows_per_statement};
use super::*;

/// Insert statements number their parameters the dialect's way.
#[test]
fn insert_statements() {
    let cols = ["a".to_owned(), "b".to_owned()];
    assert_eq!(
        insert_sql(Dialect::Sqlserver, "[t]", &cols, 2),
        "INSERT INTO [t] ([a], [b]) VALUES (@P1, @P2), (@P3, @P4)"
    );
    assert_eq!(
        insert_sql(Dialect::Mysql, "`t`", &cols, 1),
        "INSERT INTO `t` (`a`, `b`) VALUES (?, ?)"
    );
    assert_eq!(
        insert_sql(Dialect::Postgres, "\"t\"", &cols[..1], 2),
        "INSERT INTO \"t\" (\"a\") VALUES ($1), ($2)"
    );
    assert_eq!(
        insert_sql(Dialect::Clickhouse, "`t`", &cols, 1),
        "INSERT INTO `t` (`a`, `b`) VALUES ({p1:String}, {p2:String})"
    );
}

/// Rows per statement stay under the parameter limit and the row limit.
#[test]
fn rows_per_statement_limits() {
    assert_eq!(rows_per_statement(Dialect::Sqlserver, 10), 209);
    assert_eq!(rows_per_statement(Dialect::Mysql, 2), 1000);
    assert_eq!(rows_per_statement(Dialect::Sqlite, 0), 1000);
    assert_eq!(rows_per_statement(Dialect::Sqlserver, 5000), 1);
    assert!(max_params(Dialect::Sqlite) < max_params(Dialect::Mysql));
    assert_eq!(max_params(Dialect::Clickhouse), 65_535);
    assert_eq!(max_params(Dialect::Bigquery), 10_000);
    assert_eq!(rows_per_statement(Dialect::Bigquery, 20), 200);
    assert_eq!(rows_per_statement(Dialect::Bigquery, 1), 200);
    assert_eq!(rows_per_statement(Dialect::Bigquery, 100), 100);
}

/// Negative scales fold into the value; overflow gives `None`.
#[test]
fn decimal_scales() {
    assert_eq!(normal(12, 2), Some((12, 2)));
    assert_eq!(normal(12, -2), Some((1200, 0)));
    assert_eq!(normal(i128::MAX, -1), None);
    let a = Decimal128Array::from(vec![Some(-1250), None])
        .with_precision_and_scale(38, 2)
        .expect("decimal");
    assert_eq!(Col::decimal_text(&a, 2, 0).as_deref(), Some("-12.50"));
    assert_eq!(Col::decimal_text(&a, 2, 1), None);
}

/// Every smeltd Arrow type is typed; others are refused.
#[test]
fn types_columns() {
    let dec = Decimal128Array::from(vec![Some(1)])
        .with_precision_and_scale(38, 10)
        .expect("decimal");
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![1])),
        Arc::new(Float64Array::from(vec![1.0])),
        Arc::new(dec),
        Arc::new(BooleanArray::from(vec![true])),
        Arc::new(StringArray::from(vec!["a"])),
        Arc::new(Date32Array::from(vec![0])),
        Arc::new(TimestampMicrosecondArray::from(vec![0]).with_timezone("+00:00")),
        Arc::new(BinaryArray::from(vec![&b"a"[..]])),
    ];
    let fields: Vec<Field> = arrays
        .iter()
        .enumerate()
        .map(|(i, a)| Field::new(format!("c{i}"), a.data_type().clone(), true))
        .collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("batch");
    let cols = Cols::new(&batch).expect("typed");
    assert_eq!(cols.0.len(), 8);
    let Col::Date(d) = &cols.0[5] else {
        panic!("date")
    };
    assert_eq!(
        Col::date(d, 0).map(|d| d.to_string()).as_deref(),
        Some("1970-01-01")
    );
    let Col::Timestamp(t) = &cols.0[6] else {
        panic!("timestamp")
    };
    assert!(Col::timestamp(t, 0).is_some());
    let odd = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, true)])),
        vec![Arc::new(arrow_array::Int32Array::from(vec![1]))],
    )
    .expect("batch");
    assert!(Cols::new(&odd).is_err());
}

/// Values as ClickHouse parameter text: null as `None`, bytes only as
/// UTF-8 text, dates and timestamps as the server reads them.
#[test]
fn values_as_text() {
    let dec = Decimal128Array::from(vec![Some(-1250), None])
        .with_precision_and_scale(38, 2)
        .expect("decimal");
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![Some(-7), None])),
        Arc::new(Float64Array::from(vec![Some(1.5), None])),
        Arc::new(dec),
        Arc::new(BooleanArray::from(vec![Some(true), None])),
        Arc::new(StringArray::from(vec![Some("it's"), None])),
        Arc::new(Date32Array::from(vec![Some(19_000), None])),
        Arc::new(
            TimestampMicrosecondArray::from(vec![Some(1_700_000_000_123_456), None])
                .with_timezone("+00:00"),
        ),
        Arc::new(BinaryArray::from(vec![
            Some(&b"ab"[..]),
            Some(&[0xff_u8][..]),
        ])),
    ];
    let fields: Vec<Field> = arrays
        .iter()
        .enumerate()
        .map(|(i, a)| Field::new(format!("c{i}"), a.data_type().clone(), true))
        .collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("batch");
    let cols = Cols::new(&batch).expect("typed");
    let first: Vec<Option<String>> = cols.0.iter().map(|c| c.text(0).expect("text")).collect();
    assert_eq!(
        first,
        [
            "-7",
            "1.5",
            "-12.50",
            "true",
            "it's",
            "2022-01-08",
            "2023-11-14 22:13:20.123456",
            "ab"
        ]
        .map(|v| Some(v.to_owned()))
    );
    for c in &cols.0[..7] {
        assert_eq!(c.text(1), Ok(None));
    }
    assert!(cols.0[7].text(1).is_err());
}

/// Column types come from the dialect; unnamed SQLite types take the
/// field's.
#[test]
fn column_types() {
    let col = |t: &str| TableColumn {
        name: "c".into(),
        type_name: t.into(),
    };
    let int = Field::new("f", DataType::Int64, true);
    assert_eq!(
        column_type(Dialect::Mysql, &col("decimal"), &int).map(|t| t.0),
        Some(ValueType::BigNumber)
    );
    assert_eq!(column_type(Dialect::Mysql, &col("geometry"), &int), None);
    assert_eq!(
        column_type(Dialect::Sqlite, &col(""), &int).map(|t| t.0),
        Some(ValueType::Integer)
    );
    assert_eq!(empty_sql(Dialect::Mysql, "t"), "DELETE FROM t");
    assert_eq!(empty_sql(Dialect::Sqlserver, "t"), "TRUNCATE TABLE t");
    assert_eq!(empty_sql(Dialect::Clickhouse, "t"), "TRUNCATE TABLE t");
    assert_eq!(empty_sql(Dialect::Bigquery, "t"), "TRUNCATE TABLE t");
}
