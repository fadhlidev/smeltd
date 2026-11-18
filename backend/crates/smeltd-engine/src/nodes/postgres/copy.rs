//! Binary bulk copy shared by the writing nodes: what a table's columns
//! are, the encoder for a plan's batches, and the fixed copy framing.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::Schema;
use bytes::BytesMut;
use pgpq::ArrowToPostgresBinaryEncoder;
use pgpq::encoders::{EncoderBuilder, StringEncoderBuilder};
use pgpq::pg_schema::PostgresType;
use smeltd_core::{Diagnostic, KeyPath};
use sqlx::postgres::PgConnection;
use sqlx::{AssertSqlSafe, Column as _, Executor as _, SqlSafeStr as _};
use sqlx::{Statement as _, TypeInfo as _};

use super::TableRef;
use super::plan::TableColumn;

/// Failure of a statement on `table`, pointed at the `table` key.
pub(crate) fn failed(table: &TableRef, what: &str, e: &sqlx::Error) -> Diagnostic {
    Diagnostic::error(format!("{what} \"{}\" failed.", table.name))
        .with_detail(e.to_string())
        .at_path(KeyPath::root().key("table"))
}

/// The columns of `table`, read without reading any row.
///
/// # Errors
/// The table doesn't exist or can't be read.
pub(crate) async fn table_columns(
    conn: &mut PgConnection,
    table: &TableRef,
) -> Result<Vec<TableColumn>, Diagnostic> {
    let sql = AssertSqlSafe(format!("SELECT * FROM {}", table.sql)).into_sql_str();
    let statement = conn
        .prepare(sql)
        .await
        .map_err(|e| failed(table, "Reading the columns of table", &e))?;
    Ok(statement
        .columns()
        .iter()
        .map(|c| TableColumn {
            name: c.name().to_owned(),
            type_name: c.type_info().name().to_owned(),
        })
        .collect())
}

/// The encoder of `schema` batches into copy rows; `jsonb[i]` marks the
/// fields bound for `jsonb` columns (they need a version byte). The copy
/// has one header, written by [`header`], so the encoder is moved past its
/// own into a throwaway buffer.
///
/// # Errors
/// A field the encoder can't write.
pub(crate) fn encoder(
    schema: &Schema,
    jsonb: &[bool],
) -> Result<ArrowToPostgresBinaryEncoder, Diagnostic> {
    let mut encoders = HashMap::with_capacity(schema.fields().len());
    for (i, field) in schema.fields().iter().enumerate() {
        let builder = if jsonb.get(i).copied().unwrap_or(false) {
            EncoderBuilder::String(
                StringEncoderBuilder::new_with_output(Arc::clone(field), PostgresType::Jsonb)
                    .map_err(encode_problem)?,
            )
        } else {
            EncoderBuilder::try_new(Arc::clone(field)).map_err(encode_problem)?
        };
        encoders.insert(field.name().clone(), builder);
    }
    let mut encoder = ArrowToPostgresBinaryEncoder::try_new_with_encoders(schema, &encoders)
        .map_err(encode_problem)?;
    encoder
        .write_header(&mut BytesMut::new())
        .map_err(encode_problem)?;
    Ok(encoder)
}

/// A record batch the encoder can't write.
pub(crate) fn encode_problem(e: pgpq::error::ErrorKind) -> Diagnostic {
    Diagnostic::error("The records could not be prepared for the database.")
        .with_detail(e.to_string())
}

/// The fixed header of a binary copy: signature, flags, no extension.
pub(crate) fn header(buf: &mut BytesMut) {
    buf.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
    buf.extend_from_slice(&[0; 8]);
}

/// The trailer of a binary copy: a row with -1 fields.
pub(crate) const TRAILER: [u8; 2] = [0xff, 0xff];

/// `COPY` of `columns` into `table_sql` from binary input.
pub(crate) fn copy_sql<'a>(table_sql: &str, columns: impl Iterator<Item = &'a str>) -> String {
    let list: Vec<String> = columns.map(super::quote).collect();
    format!(
        "COPY {table_sql} ({}) FROM STDIN WITH (FORMAT binary)",
        list.join(", ")
    )
}

/// Fails when a later batch writes other columns than the first one did
/// (incoming fields changed while every field is written).
///
/// # Errors
/// The two column lists, when they differ.
pub(crate) fn same_columns<'a>(
    started: &[String],
    now: impl Iterator<Item = &'a str> + Clone,
) -> Result<(), Diagnostic> {
    if now.clone().eq(started.iter().map(String::as_str)) {
        return Ok(());
    }
    Err(Diagnostic::error(
        "The incoming fields changed while writing. List the fields to write under \"fields\".",
    )
    .with_detail(format!(
        "first: {}; now: {}",
        started.join(", "),
        now.collect::<Vec<_>>().join(", ")
    )))
}

#[cfg(test)]
mod tests {
    use arrow_schema::{DataType, Field};

    use super::*;

    /// The copy statement quotes every column.
    #[test]
    fn copy_statement() {
        assert_eq!(
            copy_sql("\"t\"", ["a", "B c"].into_iter()),
            "COPY \"t\" (\"a\", \"B c\") FROM STDIN WITH (FORMAT binary)"
        );
    }

    /// The header is the 19-byte binary copy signature.
    #[test]
    fn header_bytes() {
        let mut buf = BytesMut::new();
        header(&mut buf);
        assert_eq!(buf.len(), 19);
        assert!(buf.starts_with(b"PGCOPY\n"));
    }

    /// Equal column lists pass; changed ones name both.
    #[test]
    fn same_columns_check() {
        let started = vec!["a".to_owned(), "b".to_owned()];
        assert!(same_columns(&started, ["a", "b"].into_iter()).is_ok());
        let d = same_columns(&started, ["a"].into_iter()).expect_err("changed");
        assert_eq!(d.detail.as_deref(), Some("first: a, b; now: a"));
    }

    /// A field type the encoder can't write is an error, not a panic.
    #[test]
    fn unwritable_field() {
        let schema = Schema::new(vec![Field::new(
            "x",
            DataType::Union(
                arrow_schema::UnionFields::empty(),
                arrow_schema::UnionMode::Dense,
            ),
            true,
        )]);
        let Err(d) = encoder(&schema, &[false]) else {
            panic!("unwritable field accepted");
        };
        assert_eq!(
            d.summary,
            "The records could not be prepared for the database."
        );
    }
}
