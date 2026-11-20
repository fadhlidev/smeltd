//! Binding record values to the `$n` parameters of a prepared statement.

use std::str::FromStr as _;

use arrow_array::cast::AsArray as _;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type,
    TimestampMicrosecondType,
};
use arrow_array::{Array as _, ArrayRef};
use smeltd_core::{Diagnostic, KeyPath};
use sqlx::postgres::{PgArguments, PgStatement};
use sqlx::query::Query;
use sqlx::types::{BigDecimal, Json, JsonRawValue, Uuid};
use sqlx::{Postgres, Statement as _, TypeInfo as _};

use super::Param;
use crate::nodes::postgres::Kind;
use crate::nodes::postgres::plan::{Pick, TableColumn, kind_of};

/// A query being bound.
pub(super) type PgQuery<'q> = Query<'q, Postgres, PgArguments>;

/// The parameters of a statement.
pub(super) struct Params {
    /// As plan columns (`$1`, `$2`, ...).
    pub table: Vec<TableColumn>,
    /// Their kinds.
    pub kinds: Vec<Kind>,
    /// The fields bound to them.
    pub picks: Vec<Pick>,
}

/// The parameters of `statement` as plan columns (`$1`, `$2`, ...) with
/// their kinds, and the `params` as picks bound to them.
///
/// # Errors
/// A parameter count other than the length of `params` (at `params`), or
/// a parameter of a type that can't be bound (at `sql`).
pub(super) fn columns(statement: &PgStatement, params: &[Param]) -> Result<Params, Diagnostic> {
    let types = match statement.parameters() {
        Some(sqlx::Either::Left(types)) => types,
        _ => &[],
    };
    if types.len() != params.len() {
        return Err(Diagnostic::error(format!(
            "The SQL has {} parameter(s) but \"params\" lists {} field(s).",
            types.len(),
            params.len()
        ))
        .at_path(KeyPath::root().key("params")));
    }
    let mut table = Vec::with_capacity(types.len());
    let mut kinds = Vec::with_capacity(types.len());
    let mut picks = Vec::with_capacity(types.len());
    for (i, (ty, p)) in types.iter().zip(params).enumerate() {
        let name = format!("${}", i + 1);
        let (kind, _) = kind_of(ty.name()).ok_or_else(|| {
            Diagnostic::error(format!(
                "Parameter {name} has the type {}, which can't be bound.",
                ty.name().to_lowercase()
            ))
            .with_detail(format!("Cast it in the SQL, e.g. {name}::text."))
            .at_path(KeyPath::root().key("sql"))
        })?;
        table.push(TableColumn {
            name: name.clone(),
            type_name: ty.name().to_owned(),
        });
        kinds.push(kind);
        picks.push(Pick {
            field: p.name.clone(),
            column: name,
            at: Some(KeyPath::root().key("params").index(i)),
            key: false,
        });
    }
    Ok(Params {
        table,
        kinds,
        picks,
    })
}

/// `q` with the value of row `i` of `a` bound as the next parameter, of
/// kind `kind`. `a` has the type the plan gives that kind.
///
/// # Errors
/// A json value that isn't JSON or a numeric that doesn't parse (only on
/// a bug: the plan checked both).
pub(super) fn bind<'q>(
    q: PgQuery<'q>,
    kind: Kind,
    a: &'q ArrayRef,
    i: usize,
) -> Result<PgQuery<'q>, Diagnostic> {
    let some = a.is_valid(i);
    Ok(match kind {
        Kind::Int2 => q.bind(some.then(|| a.as_primitive::<Int16Type>().value(i))),
        Kind::Int4 => q.bind(some.then(|| a.as_primitive::<Int32Type>().value(i))),
        Kind::Int8 => q.bind(some.then(|| a.as_primitive::<Int64Type>().value(i))),
        Kind::Float4 => q.bind(some.then(|| a.as_primitive::<Float32Type>().value(i))),
        Kind::Float8 => q.bind(some.then(|| a.as_primitive::<Float64Type>().value(i))),
        Kind::Bool => q.bind(some.then(|| a.as_boolean().value(i))),
        Kind::Text => q.bind(some.then(|| a.as_string::<i32>().value(i))),
        Kind::Uuid => q.bind(
            some.then(|| Uuid::from_slice(a.as_fixed_size_binary().value(i)))
                .transpose()
                .map_err(|e| unbindable(&e))?,
        ),
        Kind::Json => q.bind(
            some.then(|| serde_json::from_str::<&JsonRawValue>(a.as_string::<i32>().value(i)))
                .transpose()
                .map_err(|e| unbindable(&e))?
                .map(Json),
        ),
        Kind::Numeric => q.bind(
            some.then(|| {
                BigDecimal::from_str(&a.as_primitive::<Decimal128Type>().value_as_string(i))
            })
            .transpose()
            .map_err(|e| unbindable(&e))?,
        ),
        Kind::Date => q.bind(
            a.as_primitive::<Date32Type>()
                .value_as_date(i)
                .filter(|_| some),
        ),
        Kind::Timestamp => q.bind(
            a.as_primitive::<TimestampMicrosecondType>()
                .value_as_datetime(i)
                .filter(|_| some),
        ),
        Kind::TimestampTz => q.bind(
            a.as_primitive::<TimestampMicrosecondType>()
                .value_as_datetime(i)
                .filter(|_| some)
                .map(|t| t.and_utc()),
        ),
        Kind::Bytes => q.bind(some.then(|| a.as_binary::<i32>().value(i))),
    })
}

/// Failure to bind a value the plan let through.
pub(super) fn unbindable(e: &dyn std::fmt::Display) -> Diagnostic {
    Diagnostic::error("A value could not be bound to the SQL.").with_detail(e.to_string())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::types::Decimal128Type;
    use arrow_array::{FixedSizeBinaryArray, PrimitiveArray, StringArray};

    use super::*;

    /// Binds row `i` of `a` as `kind` into an empty query (no server needed).
    fn bound(kind: Kind, a: &ArrayRef, i: usize) -> Result<(), Diagnostic> {
        bind(sqlx::query::<Postgres>("SELECT $1"), kind, a, i).map(drop)
    }

    /// A uuid field of the wrong width can't be bound, and says so.
    #[test]
    fn rejects_bad_uuids() {
        let a: ArrayRef = Arc::new(
            FixedSizeBinaryArray::try_from_iter([b"abc".as_slice()].into_iter()).expect("array"),
        );
        let e = bound(Kind::Uuid, &a, 0).expect_err("3 bytes");
        assert_eq!(e.summary, "A value could not be bound to the SQL.");
        assert!(e.detail.is_some_and(|d| !d.is_empty()));
    }

    /// Text that isn't JSON can't be bound as json; null and real JSON can.
    #[test]
    fn rejects_bad_json() {
        let a: ArrayRef = Arc::new(StringArray::from(vec![Some("{oops"), None, Some("[1]")]));
        let e = bound(Kind::Json, &a, 0).expect_err("not json");
        assert_eq!(e.summary, "A value could not be bound to the SQL.");
        bound(Kind::Json, &a, 1).expect("null");
        bound(Kind::Json, &a, 2).expect("json");
    }

    /// Valid uuids and decimals bind, nulls included.
    #[test]
    fn binds_uuids_and_numerics() {
        let id: ArrayRef = Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                [Some([7u8; 16]), None].into_iter(),
                16,
            )
            .expect("array"),
        );
        bound(Kind::Uuid, &id, 0).expect("uuid");
        bound(Kind::Uuid, &id, 1).expect("null");
        let n: ArrayRef = Arc::new(
            PrimitiveArray::<Decimal128Type>::from(vec![Some(12_345), None])
                .with_precision_and_scale(10, 2)
                .expect("decimal"),
        );
        bound(Kind::Numeric, &n, 0).expect("numeric");
        bound(Kind::Numeric, &n, 1).expect("null");
    }
}
