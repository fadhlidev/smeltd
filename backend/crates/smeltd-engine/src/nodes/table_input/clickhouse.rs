//! Reading a query result from ClickHouse as Arrow.
//!
//! The server describes the query first (`DESCRIBE TABLE (...)`); each
//! column is then cast on the server to the form its smeltd type reads
//! from, and the result comes back as an Arrow stream. Casts that would
//! lose something fail on the server instead: integers beyond 64 bits
//! signed, decimals or times finer than smeltd keeps.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{Schema, SchemaRef};
use clickhouse_ext_arrow::ArrowQueryExt as _;
use smeltd_core::{Diagnostic, ValueType};

use super::batch::{Sink, unreadable};
use super::read::{query_failed, sql_key};
use crate::connections::clickhouse::{text_rows, unreachable};
use crate::dialect::types::{clickhouse_base, clickhouse_value_type};
use crate::nodes::sql_write::literal;
use crate::pipeline::BATCH_ROWS;
use crate::types::{self, DEFAULT_SCALE};

/// One column of a result: its name, its smeltd type and the server-side
/// expression reading it from `x` (written `{}`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Column {
    /// Name, as the query gives it.
    pub name: String,
    /// The smeltd type it is read as.
    pub ty: ValueType,
    /// The expression casting the value, `{}` standing for it.
    pub cast: String,
}

/// The column named `name` of ClickHouse type `type_name`, or `None` when
/// the type has no smeltd type.
pub(crate) fn column(name: &str, type_name: &str) -> Option<Column> {
    let ty = clickhouse_value_type(type_name)?;
    let base = clickhouse_base(type_name);
    let head = base.split('(').next().unwrap_or_default().trim();
    let too_fine = |what: &str| {
        literal(&format!(
            "A value of column \"{name}\" has more {what} than can be read; cast it in the query."
        ))
    };
    let cast = match head {
        "UInt64" => "accurateCast({}, 'Nullable(Int64)')".to_owned(),
        "Int8" | "Int16" | "Int32" | "Int64" | "UInt8" | "UInt16" | "UInt32" => {
            "CAST({} AS Nullable(Int64))".to_owned()
        }
        "Float32" | "Float64" | "BFloat16" => "toFloat64({})".to_owned(),
        "Int128" | "UInt128" | "Int256" | "UInt256" => {
            format!("toDecimal128({{}}, {DEFAULT_SCALE})")
        }
        "Decimal" | "Decimal32" | "Decimal64" | "Decimal128" | "Decimal256" => format!(
            "if(throwIf(ifNull(toDecimal128({{}}, {DEFAULT_SCALE}) != {{}}, 0), {}), NULL, \
             toDecimal128({{}}, {DEFAULT_SCALE}))",
            too_fine("digits after the point")
        ),
        "Bool" => "CAST({} AS Nullable(Bool))".to_owned(),
        "Date" | "Date32" => "toDate32({})".to_owned(),
        "DateTime64" => format!(
            "if(throwIf(ifNull(toDateTime64({{}}, 6, 'UTC') != {{}}, 0), {}), NULL, \
             toDateTime64({{}}, 6, 'UTC'))",
            too_fine("digits of a second")
        ),
        "DateTime" => "toDateTime64({}, 6, 'UTC')".to_owned(),
        "String" => "{}".to_owned(),
        _ if ty == ValueType::Json => "toJSONString({})".to_owned(),
        _ => "CAST({} AS Nullable(String))".to_owned(),
    };
    Some(Column {
        name: name.to_owned(),
        ty,
        cast,
    })
}

/// The query reading `sql` with every column cast as `columns` say,
/// named `c0`, `c1`... by place, so that names the query repeats or
/// leaves odd still read.
pub(crate) fn cast_sql(sql: &str, columns: &[Column]) -> String {
    let mut select = Vec::with_capacity(columns.len());
    let mut names = Vec::with_capacity(columns.len());
    for (i, c) in columns.iter().enumerate() {
        let x = format!("c{i}");
        select.push(format!("{} AS r{i}", c.cast.replace("{}", &x)));
        names.push(x);
    }
    format!(
        "SELECT {} FROM ({}) AS smeltd_q({})",
        select.join(", "),
        trimmed(sql),
        names.join(", ")
    )
}

/// `sql` without the `;` and blanks at its end, which ClickHouse refuses
/// inside another query.
fn trimmed(sql: &str) -> &str {
    sql.trim_end().trim_end_matches(';').trim_end()
}

/// The columns of the result of `sql`, as the server describes them.
///
/// # Errors
/// The server refuses the query, or a column has a type that can't be
/// read.
pub(crate) async fn describe(
    client: &clickhouse::Client,
    sql: &str,
) -> Result<Vec<Column>, Diagnostic> {
    let rows = text_rows(
        client,
        &format!("DESCRIBE TABLE ({})", trimmed(sql)),
        &[],
        2,
    )
    .await
    .map_err(|e| failed(&e))?;
    let mut columns: Vec<Column> = Vec::with_capacity(rows.len());
    for row in &rows {
        let [name, type_name] = row.as_slice() else {
            continue;
        };
        if columns.iter().any(|c| &c.name == name) {
            return Err(Diagnostic::error(format!(
                "Two columns are named \"{name}\". Give one of them another name with \"AS\"."
            ))
            .at_path(sql_key()));
        }
        columns
            .push(column(name, type_name).ok_or_else(|| unreadable(name, type_name, &sql_key()))?);
    }
    Ok(columns)
}

/// The problem for a query that failed: unreachable server or refusal.
fn failed(e: &clickhouse::error::Error) -> Diagnostic {
    if unreachable(e) {
        Diagnostic::error("The database could not be reached.")
            .with_detail(e.to_string())
            .at_path(sql_key())
    } else {
        query_failed(e)
    }
}

/// Runs `sql` and hands its rows to `sink` in batches of at most
/// [`BATCH_ROWS`], typed as smeltd types them. Stops early, without an
/// error, once the sink no longer listens.
///
/// # Errors
/// The server refuses the query, a column can't be read, or a value
/// doesn't fit its smeltd type.
pub(crate) async fn read(
    client: &clickhouse::Client,
    sql: &str,
    sink: &mut impl Sink,
) -> Result<(), Diagnostic> {
    let columns = describe(client, sql).await?;
    let schema: SchemaRef = Arc::new(Schema::new(
        columns
            .iter()
            .map(|c| types::field(&c.name, c.ty, Some(DEFAULT_SCALE)))
            .collect::<Vec<_>>(),
    ));
    let mut cursor = client
        .query_raw(&cast_sql(sql, &columns))
        .fetch_arrow()
        .map_err(|e| failed(&e))?;
    while let Some(batch) = cursor.next().await.map_err(|e| failed(&e))? {
        let typed = typed(&schema, &batch)?;
        let mut start = 0;
        while start < typed.num_rows() {
            let len = BATCH_ROWS.min(typed.num_rows() - start);
            if !sink.take(typed.slice(start, len)).await {
                return Ok(());
            }
            start += len;
        }
    }
    Ok(())
}

/// `batch` as the server sent it, its columns cast to `schema`.
///
/// # Errors
/// A value that doesn't fit its column's type.
fn typed(schema: &SchemaRef, batch: &RecordBatch) -> Result<RecordBatch, Diagnostic> {
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    let columns: Vec<ArrayRef> = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(a, f)| {
            cast_with_options(a, f.data_type(), &options).map_err(|e| {
                Diagnostic::error(format!("Column \"{}\" could not be read.", f.name()))
                    .with_detail(e.to_string())
                    .at_path(sql_key())
            })
        })
        .collect::<Result<_, _>>()?;
    RecordBatch::try_new(schema.clone(), columns).map_err(crate::nodes::file_read::arrow_problem)
}

#[cfg(test)]
mod tests {
    use arrow_array::{Int64Array, StringArray, UInt8Array};
    use arrow_schema::{DataType, Field};

    use super::*;

    /// Each type reads through its own cast; unknown types don't read.
    #[test]
    fn casts_by_type() {
        let cast = |t: &str| column("v", t).map(|c| (c.ty, c.cast));
        assert_eq!(
            cast("Nullable(UInt64)"),
            Some((
                ValueType::Integer,
                "accurateCast({}, 'Nullable(Int64)')".into()
            ))
        );
        assert_eq!(
            cast("LowCardinality(Nullable(Int8))").map(|c| c.1),
            Some("CAST({} AS Nullable(Int64))".into())
        );
        assert_eq!(cast("BFloat16").map(|c| c.1), Some("toFloat64({})".into()));
        assert_eq!(
            cast("Int256").map(|c| c.1),
            Some("toDecimal128({}, 10)".into())
        );
        let dec = cast("Decimal(20, 12)").expect("test value");
        assert_eq!(dec.0, ValueType::BigNumber);
        assert!(
            dec.1
                .starts_with("if(throwIf(ifNull(toDecimal128({}, 10) != {}, 0), 'A value")
        );
        assert!(dec.1.contains("digits after the point"));
        assert_eq!(
            cast("Bool").map(|c| c.1),
            Some("CAST({} AS Nullable(Bool))".into())
        );
        assert_eq!(cast("Date").map(|c| c.1), Some("toDate32({})".into()));
        assert_eq!(
            cast("DateTime('Asia/Jakarta')").map(|c| c.1),
            Some("toDateTime64({}, 6, 'UTC')".into())
        );
        assert!(
            cast("DateTime64(9)")
                .expect("test value")
                .1
                .contains("digits of a second")
        );
        assert_eq!(cast("String").map(|c| c.1), Some("{}".into()));
        assert_eq!(
            cast("Array(Int32)"),
            Some((ValueType::Json, "toJSONString({})".into()))
        );
        assert_eq!(cast("JSON").map(|c| c.1), Some("toJSONString({})".into()));
        assert_eq!(
            cast("Enum8('a' = 1)"),
            Some((ValueType::String, "CAST({} AS Nullable(String))".into()))
        );
        assert_eq!(cast("UUID").map(|c| c.0), Some(ValueType::String));
        assert_eq!(cast("Nothing"), None);
    }

    /// A column name with a quote stays a valid literal in the message.
    #[test]
    fn quotes_names_in_messages() {
        let c = column("it's", "Decimal(20, 12)").expect("test value");
        assert!(c.cast.contains(r#"column "it\'s""#), "{}", c.cast);
    }

    /// The query wraps the original, its `;` dropped, naming by place.
    #[test]
    fn wraps_query() {
        let cols = vec![
            column("a", "Int8").expect("test value"),
            column("a", "String").expect("test value"),
        ];
        assert_eq!(
            cast_sql("SELECT 1, 'x' ;\n", &cols),
            "SELECT CAST(c0 AS Nullable(Int64)) AS r0, c1 AS r1 FROM (SELECT 1, 'x') \
             AS smeltd_q(c0, c1)"
        );
        assert_eq!(trimmed("SELECT 1;; "), "SELECT 1");
    }

    /// Server columns are cast to the smeltd fields; a value that doesn't
    /// fit fails.
    #[test]
    fn types_batches() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            types::field("n", ValueType::Integer, None),
            types::field("b", ValueType::Boolean, None),
        ]));
        let sent = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("r0", DataType::Int64, false),
                Field::new("r1", DataType::UInt8, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(UInt8Array::from(vec![Some(1), None])),
            ],
        )
        .expect("test value");
        let got = typed(&schema, &sent).expect("test value");
        assert_eq!(got.schema(), schema);
        assert_eq!(got.num_rows(), 2);
        let bad = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("r0", DataType::Utf8, false),
                Field::new("r1", DataType::UInt8, true),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["x"])),
                Arc::new(UInt8Array::from(vec![Some(1)])),
            ],
        )
        .expect("test value");
        let e = typed(&schema, &bad).expect_err("test value");
        assert_eq!(e.summary, "Column \"n\" could not be read.");
    }
}
