//! Stages 2 and 3: a [`Rule`] bound to the incoming fields ([`Matcher`]) and
//! evaluated per batch with Arrow kernels.

use std::sync::Arc;

use arrow_arith::boolean::{and_kleene, is_not_null, is_null, not, or_kleene};
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, Scalar, StringArray};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{ArrowError, DataType, SchemaRef};
use arrow_select::filter::prep_null_mask_filter;
use regex::Regex;
use smeltd_core::{Diagnostic, KeyPath, ValueType};
use smeltd_spec::suggest;

use super::Rule;
use super::rule::{Cmp, Leaf, Operand, Test, TextOp};
use crate::types::{self, BadValueOr, Converter, Format};

/// A rule bound to one set of incoming fields: names resolved to columns and
/// values turned into typed scalars, ready to run on every batch.
#[derive(Debug)]
pub struct Matcher {
    /// Fields the rule was bound to.
    schema: SchemaRef,
    /// Bound tree.
    root: Bound,
}

/// Bound form of [`Rule`].
#[derive(Debug)]
enum Bound {
    /// All hold.
    All(Vec<Bound>),
    /// Any holds.
    Any(Vec<Bound>),
    /// Inverse.
    Not(Box<Bound>),
    /// Column is null.
    Null(usize),
    /// Column is not null.
    NotNull(usize),
    /// Column compared with a scalar of its own type.
    Value(Cmp, usize, Scalar<ArrayRef>),
    /// Column compared with another column of the same type.
    Field(Cmp, usize, usize),
    /// Column equal to any of the scalars.
    In(usize, Vec<Scalar<ArrayRef>>),
    /// Text column against a text scalar of the column's string type.
    Text(TextOp, usize, Scalar<ArrayRef>),
    /// Text column matched against a regex.
    Matches(usize, Regex),
}

impl Rule {
    /// Binds the rule to `schema`. Paths in errors are relative to the
    /// condition, like those of [`super::Condition::compile`].
    ///
    /// # Errors
    /// A field that doesn't exist, a value that doesn't fit its field's type,
    /// a text test on a non-text field, or two compared fields of different types.
    pub fn bind(&self, schema: &SchemaRef) -> Result<Matcher, Diagnostic> {
        Ok(Matcher {
            schema: schema.clone(),
            root: bind(self, schema)?,
        })
    }
}

impl Matcher {
    /// True when the matcher was bound to these fields, so it can be reused.
    /// Checks the pointer first: batches of one upstream node share a schema.
    pub fn fits(&self, schema: &SchemaRef) -> bool {
        Arc::ptr_eq(&self.schema, schema) || self.schema == *schema
    }

    /// Rows of `batch` where the rule is true. Unknown (a comparison with an
    /// empty value) counts as not true, so the result has no nulls.
    ///
    /// # Errors
    /// When the batch has other fields than the bound ones (see
    /// [`Matcher::fits`]), or an Arrow kernel fails.
    pub fn mask(&self, batch: &RecordBatch) -> Result<BooleanArray, Diagnostic> {
        if !self.fits(batch.schema_ref()) {
            return Err(Diagnostic::error("The condition could not be checked.")
                .with_detail("the records have other fields than the condition was prepared for"));
        }
        let mask = eval(&self.root, batch).map_err(|e| {
            Diagnostic::error("The condition could not be checked.").with_detail(e.to_string())
        })?;
        Ok(if mask.null_count() > 0 {
            prep_null_mask_filter(&mask)
        } else {
            mask
        })
    }
}

/// Binds one rule.
fn bind(rule: &Rule, schema: &SchemaRef) -> Result<Bound, Diagnostic> {
    let many = |rules: &[Rule]| -> Result<Vec<Bound>, Diagnostic> {
        rules.iter().map(|r| bind(r, schema)).collect()
    };
    Ok(match rule {
        Rule::All(rules) => Bound::All(many(rules)?),
        Rule::Any(rules) => Bound::Any(many(rules)?),
        Rule::Not(rule) => Bound::Not(Box::new(bind(rule, schema)?)),
        Rule::Leaf(leaf) => leaf_bound(leaf, schema)?,
    })
}

/// Binds one leaf.
fn leaf_bound(leaf: &Leaf, schema: &SchemaRef) -> Result<Bound, Diagnostic> {
    let col = column(schema, &leaf.field, &leaf.at.clone().key("field"))?;
    let dt = schema.field(col).data_type();
    let at_value = leaf.at.clone().key("value");
    Ok(match &leaf.test {
        Test::Null => Bound::Null(col),
        Test::NotNull => Bound::NotNull(col),
        Test::Compare(cmp, Operand::Value(v, format)) => {
            let values = typed(
                schema,
                col,
                std::slice::from_ref(v),
                format,
                &at_value,
                false,
            )?;
            Bound::Value(*cmp, col, Scalar::new(values))
        }
        Test::Compare(cmp, Operand::Field(other)) => {
            let at_other = leaf.at.clone().key("other");
            let col2 = column(schema, other, &at_other)?;
            let dt2 = schema.field(col2).data_type();
            if dt != dt2 {
                return Err(Diagnostic::error(format!(
                    "\"{}\" and \"{other}\" hold different types, so they can't be compared.",
                    leaf.field
                ))
                .with_detail(format!("{dt} vs {dt2}"))
                .at_path(at_other));
            }
            Bound::Field(*cmp, col, col2)
        }
        Test::In(values, format) => {
            let typed = typed(schema, col, values, format, &at_value, true)?;
            Bound::In(
                col,
                (0..typed.len())
                    .map(|i| Scalar::new(typed.slice(i, 1)))
                    .collect(),
            )
        }
        Test::Text(op, text) => {
            text_column(schema, col, leaf)?;
            let scalar: ArrayRef = Arc::new(StringArray::from(vec![text.as_str()]));
            Bound::Text(*op, col, Scalar::new(cast_to(&scalar, dt)?))
        }
        Test::Matches(re) => {
            text_column(schema, col, leaf)?;
            Bound::Matches(col, re.clone())
        }
    })
}

/// Index of field `name`, or an error with a "did you mean" hint at `at`.
fn column(schema: &SchemaRef, name: &str, at: &KeyPath) -> Result<usize, Diagnostic> {
    schema.index_of(name).map_err(|_| {
        let names = schema.fields().iter().map(|f| f.name().as_str());
        Diagnostic::error(format!(
            "The records have no field \"{name}\".{}",
            suggest::hint(name, names.clone())
        ))
        .with_detail(format!("fields: {}", names.collect::<Vec<_>>().join(", ")))
        .at_path(at.clone())
    })
}

/// `texts` read as the type of column `col`, in that column's Arrow type.
/// `listed` makes error paths point at `value[i]` instead of `value`.
fn typed(
    schema: &SchemaRef,
    col: usize,
    texts: &[String],
    format: &Format,
    at: &KeyPath,
    listed: bool,
) -> Result<ArrayRef, Diagnostic> {
    let field = schema.field(col);
    let dt = field.data_type();
    let Some(ty) = types::value_type(field) else {
        return Err(Diagnostic::error(format!(
            "Field \"{}\" holds values that can't be compared.",
            field.name()
        ))
        .with_detail(format!("type {dt}"))
        .at_path(at.clone()));
    };
    let scale = match dt {
        DataType::Decimal32(_, s)
        | DataType::Decimal64(_, s)
        | DataType::Decimal128(_, s)
        | DataType::Decimal256(_, s) => Some(*s),
        _ => None,
    };
    // JSON fields compare as the text they hold.
    let ty = if ty == ValueType::Json {
        ValueType::String
    } else {
        ty
    };
    let converter = Converter::new(&DataType::Utf8, ty, scale, format).map_err(|d| d.under(at))?;
    let source: ArrayRef = Arc::new(StringArray::from_iter_values(texts));
    let converted = converter.convert(&source).map_err(|e| match e {
        BadValueOr::Bad(bad) => {
            let at = if listed {
                at.clone().index(bad.row)
            } else {
                at.clone()
            };
            let d = bad.to_diagnostic(format.mask.as_deref());
            Diagnostic {
                detail: Some(format!(
                    "field `{}` is {}",
                    field.name(),
                    types::type_name(ty)
                )),
                ..d
            }
            .at_path(at)
        }
        BadValueOr::Other(d) => d.under(at),
    })?;
    cast_to(&converted, dt).map_err(|d| d.at_path(at.clone()))
}

/// `array` in Arrow type `dt` (e.g. Int64 into an Int32 column), failing
/// instead of turning values that don't fit into null.
fn cast_to(array: &ArrayRef, dt: &DataType) -> Result<ArrayRef, Diagnostic> {
    if array.data_type() == dt {
        return Ok(array.clone());
    }
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    cast_with_options(array, dt, &options).map_err(|e| {
        Diagnostic::error("The value doesn't fit the field's type.").with_detail(e.to_string())
    })
}

/// Fails unless column `col` holds text.
fn text_column(schema: &SchemaRef, col: usize, leaf: &Leaf) -> Result<(), Diagnostic> {
    let field = schema.field(col);
    if matches!(
        field.data_type(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) {
        return Ok(());
    }
    let ty = types::value_type(field).map_or("these values", types::describe);
    Err(Diagnostic::error(format!(
        "Field \"{}\" holds {ty}, but this test works on text.",
        field.name()
    ))
    .with_detail("convert the field to string first")
    .at_path(leaf.at.clone().key("op")))
}

/// Evaluates a bound rule on `batch` (Kleene logic: null means unknown).
fn eval(b: &Bound, batch: &RecordBatch) -> Result<BooleanArray, ArrowError> {
    use arrow_ord::cmp;
    let c = |i: usize| batch.column(i);
    match b {
        Bound::All(parts) => fold(parts, batch, and_kleene),
        Bound::Any(parts) => fold(parts, batch, or_kleene),
        Bound::Not(inner) => not(&eval(inner, batch)?),
        Bound::Null(i) => is_null(c(*i)),
        Bound::NotNull(i) => is_not_null(c(*i)),
        Bound::Value(op, i, s) => compare(*op, c(*i), s),
        Bound::Field(op, i, j) => compare(*op, c(*i), c(*j)),
        Bound::In(i, values) => {
            let mut out = cmp::eq(c(*i), &values[0])?;
            for v in &values[1..] {
                out = or_kleene(&out, &cmp::eq(c(*i), v)?)?;
            }
            Ok(out)
        }
        Bound::Text(op, i, s) => match op {
            TextOp::Contains => arrow_string::like::contains(c(*i), s),
            TextOp::StartsWith => arrow_string::like::starts_with(c(*i), s),
            TextOp::EndsWith => arrow_string::like::ends_with(c(*i), s),
        },
        Bound::Matches(i, re) => Ok(regex_mask(c(*i), re)),
    }
}

/// Combines the masks of `parts` with `op`. Groups are never empty.
fn fold(
    parts: &[Bound],
    batch: &RecordBatch,
    op: fn(&BooleanArray, &BooleanArray) -> Result<BooleanArray, ArrowError>,
) -> Result<BooleanArray, ArrowError> {
    let mut out = eval(&parts[0], batch)?;
    for p in &parts[1..] {
        out = op(&out, &eval(p, batch)?)?;
    }
    Ok(out)
}

/// Runs comparison `op` on two Arrow values (columns or scalars).
fn compare(
    op: Cmp,
    l: &dyn arrow_array::Datum,
    r: &dyn arrow_array::Datum,
) -> Result<BooleanArray, ArrowError> {
    use arrow_ord::cmp;
    match op {
        Cmp::Eq => cmp::eq(l, r),
        Cmp::Ne => cmp::neq(l, r),
        Cmp::Lt => cmp::lt(l, r),
        Cmp::Le => cmp::lt_eq(l, r),
        Cmp::Gt => cmp::gt(l, r),
        Cmp::Ge => cmp::gt_eq(l, r),
    }
}

/// Rows of a text column matching `re`; null stays null. The column type was
/// checked while binding.
fn regex_mask(col: &ArrayRef, re: &Regex) -> BooleanArray {
    match col.data_type() {
        DataType::LargeUtf8 => BooleanArray::from_unary(col.as_string::<i64>(), |s| re.is_match(s)),
        DataType::Utf8View => BooleanArray::from_unary(col.as_string_view(), |s| re.is_match(s)),
        _ => BooleanArray::from_unary(col.as_string::<i32>(), |s| re.is_match(s)),
    }
}
