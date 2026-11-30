//! Writing converted batches to ClickHouse: each batch goes as one Arrow
//! stream into `INSERT ... SELECT ... FROM input(...)`, where the server
//! casts every value to its column's type and fails the statement on a
//! value the type can't hold exactly, instead of storing it changed.
//!
//! ClickHouse has no transactions: each statement is kept as it runs.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::cast;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use clickhouse_ext_arrow::ArrowClientExt as _;
use smeltd_core::Diagnostic;

use super::keyed::literal;
use crate::dialect::Dialect;
use crate::dialect::types::clickhouse_base;
use crate::nodes::file_read::arrow_problem;

/// The type an incoming Arrow column is read as by `input(...)`, or
/// `None` for one smeltd never sends.
fn input_type(ty: &DataType) -> Option<String> {
    Some(match ty {
        DataType::Int64 => "Int64".to_owned(),
        DataType::Float64 => "Float64".to_owned(),
        DataType::Decimal128(_, s) => format!("Decimal(38, {})", (*s).max(0)),
        DataType::Boolean => "Bool".to_owned(),
        DataType::Utf8 | DataType::Binary => "String".to_owned(),
        DataType::Date32 => "Date32".to_owned(),
        DataType::Timestamp(TimeUnit::Microsecond, _) => "DateTime64(6, 'UTC')".to_owned(),
        _ => return None,
    })
}

/// The expression casting input column `c` (of input type `from`) to
/// column `name` of ClickHouse type `to`, and the checks (each true on a
/// value that doesn't fit) its value `a` must pass.
fn cast_to(c: &str, from: &str, a: &str, name: &str, to: &str) -> (String, Vec<String>) {
    let base = clickhouse_base(to);
    let head = base.split('(').next().unwrap_or_default().trim();
    let target = literal(&format!("Nullable({base})"));
    let back = || format!("ifNull(CAST({a} AS Nullable({from})) != {c}, 0)");
    match head {
        "Int8" | "Int16" | "Int32" | "Int64" | "UInt8" | "UInt16" | "UInt32" | "UInt64"
        | "Int128" | "UInt128" | "Int256" | "UInt256" => {
            let checks = if from == "Int64" {
                vec![]
            } else {
                vec![back()]
            };
            (format!("accurateCast({c}, {target})"), checks)
        }
        "Float32" => (
            format!("CAST({c} AS Nullable(Float32))"),
            vec![format!(
                "ifNull(isInfinite({a}) AND NOT isInfinite({c}), 0)"
            )],
        ),
        "Decimal" | "Decimal32" | "Decimal64" | "Decimal128" | "Decimal256" | "Date" | "Date32"
        | "DateTime" | "DateTime64" => (format!("CAST({c} AS Nullable({base}))"), vec![back()]),
        "String" => (c.to_owned(), vec![]),
        "JSON" | "Object" => (
            format!("if(isNull({c}), NULL, CAST(ifNull({c}, '{{}}') AS {base}))"),
            vec![],
        ),
        "Array" | "Map" | "Tuple" | "Nested" | "Variant" | "Dynamic" => {
            let ty = literal(base);
            let null = format!("isNull({c})");
            let changed = format!(
                "ifNull(toJSONString(JSONExtract(toJSONString({a}), 'Dynamic')) \
                 != toJSONString(JSONExtract({c}, 'Dynamic')), 1)"
            );
            let _ = name;
            (
                format!("JSONExtract(ifNull({c}, ''), {ty})"),
                vec![null, changed],
            )
        }
        _ => (format!("CAST({c} AS Nullable({base}))"), vec![]),
    }
}

/// The statement inserting an Arrow stream with columns typed `inputs`
/// into `columns` (names and ClickHouse types) of `target` (quoted).
///
/// # Errors
/// An incoming column of a type smeltd never sends (a bug).
pub(crate) fn insert_sql(
    target: &str,
    columns: &[(String, String)],
    inputs: &[&DataType],
) -> Result<String, Diagnostic> {
    let mut names = Vec::with_capacity(columns.len());
    let mut values = Vec::with_capacity(columns.len());
    let mut casts = Vec::with_capacity(columns.len());
    let mut structure = Vec::with_capacity(columns.len());
    let mut checks = Vec::new();
    for (i, ((name, to), input)) in columns.iter().zip(inputs).enumerate() {
        let from = input_type(input).ok_or_else(|| {
            Diagnostic::error(format!("Field \"{name}\" can't be written to ClickHouse."))
                .with_detail(format!("unexpected type {input}"))
        })?;
        let (c, a) = (format!("c{i}"), format!("a{i}"));
        let (expr, tests) = cast_to(&c, &from, &a, name, to);
        let message = literal(&format!(
            "A value of field \"{name}\" doesn't fit column type {}.",
            clickhouse_base(to)
        ));
        for t in tests {
            checks.push(format!("throwIf({t}, {message}) = 0"));
        }
        names.push(Dialect::Clickhouse.quote(name));
        values.push(a.clone());
        casts.push(format!("{expr} AS {a}"));
        structure.push(format!("{c} Nullable({from})"));
    }
    let originals: Vec<String> = (0..columns.len()).map(|i| format!("c{i}")).collect();
    let filter = if checks.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", checks.join(" AND "))
    };
    Ok(format!(
        "INSERT INTO {target} ({}) SELECT {} FROM (SELECT {}, {} FROM input({})){filter} \
         FORMAT ArrowStream",
        names.join(", "),
        values.join(", "),
        casts.join(", "),
        originals.join(", "),
        literal(&structure.join(", ")),
    ))
}

/// Whether writing to columns of these ClickHouse types needs `Time`
/// types turned on.
pub(crate) fn needs_time(columns: &[(String, String)]) -> bool {
    columns.iter().any(|(_, t)| {
        let head = clickhouse_base(t).split('(').next().unwrap_or_default();
        matches!(head.trim(), "Time" | "Time64")
    })
}

/// `batch` with its columns named `c0`, `c1`... as the input structure
/// names them, all nullable, timestamps without a zone name and decimals
/// with a negative scale folded to scale 0, as `input(...)` reads them.
///
/// # Errors
/// A decimal that overflows once its scale is folded.
pub(crate) fn for_input(batch: &RecordBatch) -> Result<RecordBatch, Diagnostic> {
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for (i, col) in batch.columns().iter().enumerate() {
        let to = match col.data_type() {
            DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
                Some(DataType::Timestamp(TimeUnit::Microsecond, None))
            }
            DataType::Decimal128(_, s) if *s < 0 => Some(DataType::Decimal128(38, 0)),
            _ => None,
        };
        let col = match to {
            Some(t) => cast(col, &t).map_err(arrow_problem)?,
            None => Arc::clone(col),
        };
        fields.push(Field::new(format!("c{i}"), col.data_type().clone(), true));
        cols.push(col);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(arrow_problem)
}

/// Writes `batch` (see [`for_input`]) with statement `sql`; `time` turns on
/// the `Time` types. Every null stays null: a column that can't hold one
/// fails the statement.
///
/// # Errors
/// The server can't be reached or refuses the statement.
pub(crate) async fn write(
    client: &clickhouse::Client,
    sql: &str,
    time: bool,
    batch: &RecordBatch,
) -> Result<(), clickhouse::error::Error> {
    let mut client = client.clone().with_setting("insert_null_as_default", "0");
    if time {
        client = client.with_setting("enable_time_time64_type", "1");
    }
    let mut insert = client.insert_arrow_with(sql);
    insert.write(batch).await?;
    insert.end().await
}

#[cfg(test)]
mod tests {
    use arrow_array::{Decimal128Array, Int64Array, TimestampMicrosecondArray};

    use super::*;

    /// Each smeltd Arrow type has its input type; others have none.
    #[test]
    fn names_input_types() {
        assert_eq!(input_type(&DataType::Int64).as_deref(), Some("Int64"));
        assert_eq!(
            input_type(&DataType::Decimal128(38, 4)).as_deref(),
            Some("Decimal(38, 4)")
        );
        assert_eq!(
            input_type(&DataType::Decimal128(38, -2)).as_deref(),
            Some("Decimal(38, 0)")
        );
        assert_eq!(input_type(&DataType::Binary).as_deref(), Some("String"));
        assert_eq!(
            input_type(&DataType::Timestamp(
                TimeUnit::Microsecond,
                Some("+00:00".into())
            ))
            .as_deref(),
            Some("DateTime64(6, 'UTC')")
        );
        assert_eq!(input_type(&DataType::Float64).as_deref(), Some("Float64"));
        assert_eq!(input_type(&DataType::Boolean).as_deref(), Some("Bool"));
        assert_eq!(input_type(&DataType::Date32).as_deref(), Some("Date32"));
        assert_eq!(input_type(&DataType::Int8), None);
    }

    /// Casts by column type, with the checks that keep values exact.
    #[test]
    fn casts_by_type() {
        let cast = |from: &str, to: &str| cast_to("c0", from, "a0", "x", to);
        assert_eq!(
            cast("Int64", "Nullable(Int8)"),
            ("accurateCast(c0, 'Nullable(Int8)')".into(), vec![])
        );
        let (e, checks) = cast("Decimal(38, 10)", "Int128");
        assert_eq!(e, "accurateCast(c0, 'Nullable(Int128)')");
        assert_eq!(
            checks,
            ["ifNull(CAST(a0 AS Nullable(Decimal(38, 10))) != c0, 0)"]
        );
        let (e, checks) = cast("Float64", "Float32");
        assert_eq!(e, "CAST(c0 AS Nullable(Float32))");
        assert_eq!(checks.len(), 1);
        assert!(checks[0].contains("isInfinite"));
        assert_eq!(
            cast("Decimal(38, 10)", "Decimal(10, 2)").0,
            "CAST(c0 AS Nullable(Decimal(10, 2)))"
        );
        assert_eq!(cast("DateTime64(6, 'UTC')", "DateTime('UTC')").1.len(), 1);
        assert_eq!(
            cast("String", "LowCardinality(String)"),
            ("c0".into(), vec![])
        );
        assert_eq!(
            cast("String", "JSON").0,
            "if(isNull(c0), NULL, CAST(ifNull(c0, '{}') AS JSON))"
        );
        let (e, checks) = cast("String", "Array(Enum8('a' = 1))");
        assert_eq!(e, r"JSONExtract(ifNull(c0, ''), 'Array(Enum8(\'a\' = 1))')");
        assert_eq!(checks[0], "isNull(c0)");
        assert!(checks[1].contains("JSONExtract(c0, 'Dynamic')"));
        assert_eq!(
            cast("String", "FixedString(4)").0,
            "CAST(c0 AS Nullable(FixedString(4)))"
        );
        assert_eq!(cast("Float64", "Float64").1, Vec::<String>::new());
    }

    /// The statement names, casts and checks every column.
    #[test]
    fn builds_insert() {
        let cols = vec![
            ("id".to_owned(), "Int64".to_owned()),
            ("n".to_owned(), "Nullable(Int8)".to_owned()),
            ("d".to_owned(), "Date".to_owned()),
        ];
        let sql = insert_sql(
            "`t`",
            &cols,
            &[&DataType::Int64, &DataType::Int64, &DataType::Date32],
        )
        .expect("test value");
        assert_eq!(
            sql,
            "INSERT INTO `t` (`id`, `n`, `d`) SELECT a0, a1, a2 FROM (SELECT \
             accurateCast(c0, 'Nullable(Int64)') AS a0, accurateCast(c1, 'Nullable(Int8)') AS a1, \
             CAST(c2 AS Nullable(Date)) AS a2, c0, c1, c2 FROM input('c0 Nullable(Int64), \
             c1 Nullable(Int64), c2 Nullable(Date32)')) WHERE throwIf(ifNull(CAST(a2 AS \
             Nullable(Date32)) != c2, 0), 'A value of field \"d\" doesn\\'t fit column type \
             Date.') = 0 FORMAT ArrowStream"
        );
        let plain = insert_sql("`t`", &cols[..1], &[&DataType::Int64]).expect("test value");
        assert!(!plain.contains("WHERE"));
        let e = insert_sql("`t`", &cols[..1], &[&DataType::Int8]).expect_err("test value");
        assert_eq!(e.summary, "Field \"id\" can't be written to ClickHouse.");
    }

    /// Only `Time` columns need the setting.
    #[test]
    fn tells_time() {
        let col = |t: &str| vec![("x".to_owned(), t.to_owned())];
        assert!(needs_time(&col("Nullable(Time64(3))")));
        assert!(needs_time(&col("Time")));
        assert!(!needs_time(&col("DateTime")));
    }

    /// Input batches are renamed, nullable, zone-free and non-negative in
    /// scale.
    #[test]
    fn prepares_input() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "t",
                DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
                true,
            ),
            Field::new("d", DataType::Decimal128(38, -2), true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(TimestampMicrosecondArray::from(vec![5]).with_timezone("+00:00")),
                Arc::new(
                    Decimal128Array::from(vec![3])
                        .with_precision_and_scale(38, -2)
                        .expect("test value"),
                ),
            ],
        )
        .expect("test value");
        let out = for_input(&batch).expect("test value");
        let s = out.schema();
        assert_eq!(s.field(0).name(), "c0");
        assert!(s.field(0).is_nullable());
        assert_eq!(
            s.field(1).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        assert_eq!(s.field(2).data_type(), &DataType::Decimal128(38, 0));
        let d = out
            .column(2)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("test value");
        assert_eq!(d.value(0), 300);
    }
}
