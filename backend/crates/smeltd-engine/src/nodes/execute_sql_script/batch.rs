//! Binding the records of a whole batch as one array per parameter, for
//! the function [`super::wrap`] makes.

use arrow_array::cast::AsArray as _;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type,
    TimestampMicrosecondType,
};
use arrow_array::{Array as _, ArrayRef};
use smeltd_core::Diagnostic;
use sqlx::postgres::PgBindIterExt as _;
use sqlx::types::Uuid;

use super::params::{PgQuery, unbindable};
use crate::nodes::postgres::Kind;

/// `q` with all values of `a` bound as the next parameter: an array of
/// [`super::wrap::carrier`] type for `kind`, nulls kept. `a` has the type
/// the plan gives that kind. JSON and numeric values travel as their
/// text.
///
/// # Errors
/// A uuid field of the wrong width (only on a bug: the plan checked it).
pub(super) fn bind_all<'q>(
    q: PgQuery<'q>,
    kind: Kind,
    a: &'q ArrayRef,
) -> Result<PgQuery<'q>, Diagnostic> {
    let rows = 0..a.len();
    let some = move |i: usize| a.is_valid(i);
    /// Binds the values `$value` gives for each row `i` (`None` for null).
    macro_rules! each {
        ($value:expr) => {
            q.bind(rows.map(move |i| some(i).then(|| $value(i))).bind_iter())
        };
    }
    Ok(match kind {
        Kind::Int2 => each!(|i| a.as_primitive::<Int16Type>().value(i)),
        Kind::Int4 => each!(|i| a.as_primitive::<Int32Type>().value(i)),
        Kind::Int8 => each!(|i| a.as_primitive::<Int64Type>().value(i)),
        Kind::Float4 => each!(|i| a.as_primitive::<Float32Type>().value(i)),
        Kind::Float8 => each!(|i| a.as_primitive::<Float64Type>().value(i)),
        Kind::Bool => each!(|i| a.as_boolean().value(i)),
        Kind::Text | Kind::Json => each!(|i| a.as_string::<i32>().value(i)),
        Kind::Bytes => each!(|i| a.as_binary::<i32>().value(i)),
        Kind::Numeric => each!(|i| a.as_primitive::<Decimal128Type>().value_as_string(i)),
        Kind::Date => q.bind(
            rows.map(move |i| {
                a.as_primitive::<Date32Type>()
                    .value_as_date(i)
                    .filter(|_| some(i))
            })
            .bind_iter(),
        ),
        Kind::Timestamp => q.bind(
            rows.map(move |i| stamp(a, i).filter(|_| some(i)))
                .bind_iter(),
        ),
        Kind::TimestampTz => q.bind(
            rows.map(move |i| stamp(a, i).filter(|_| some(i)).map(|t| t.and_utc()))
                .bind_iter(),
        ),
        Kind::Uuid => {
            let ids = rows
                .map(|i| {
                    some(i)
                        .then(|| Uuid::from_slice(a.as_fixed_size_binary().value(i)))
                        .transpose()
                })
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| unbindable(&e))?;
            q.bind(ids)
        }
    })
}

/// Row `i` of the timestamp column `a` as a date and time.
fn stamp(a: &ArrayRef, i: usize) -> Option<chrono::NaiveDateTime> {
    a.as_primitive::<TimestampMicrosecondType>()
        .value_as_datetime(i)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{FixedSizeBinaryArray, StringArray};
    use sqlx::Postgres;

    use super::*;

    /// Binds all of `a` as `kind` into an empty query (no server needed).
    fn bound(kind: Kind, a: &ArrayRef) -> Result<(), Diagnostic> {
        bind_all(sqlx::query::<Postgres>("SELECT $1"), kind, a).map(drop)
    }

    /// Uuid fields of the wrong width can't be bound, and say so; right
    /// ones and nulls can.
    #[test]
    fn checks_uuids() {
        let bad: ArrayRef = Arc::new(
            FixedSizeBinaryArray::try_from_iter([b"abc".as_slice()].into_iter()).expect("array"),
        );
        let e = bound(Kind::Uuid, &bad).expect_err("3 bytes");
        assert_eq!(e.summary, "A value could not be bound to the SQL.");
        let good: ArrayRef = Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                [Some([7u8; 16]), None].into_iter(),
                16,
            )
            .expect("array"),
        );
        bound(Kind::Uuid, &good).expect("uuid");
    }

    /// Text binds whole, nulls and empty arrays included.
    #[test]
    fn binds_text() {
        let a: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None]));
        bound(Kind::Text, &a).expect("text");
        let empty: ArrayRef = Arc::new(StringArray::from(Vec::<Option<&str>>::new()));
        bound(Kind::Json, &empty).expect("empty");
    }
}
