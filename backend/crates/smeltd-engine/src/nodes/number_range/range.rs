//! One range of `number_range`: its config, the build-time checks and the
//! condition it turns into for a given field type.

use std::cmp::Ordering;
use std::str::FromStr;

use arrow_schema::DataType;
use bigdecimal::num_bigint::BigInt;
use bigdecimal::{BigDecimal, RoundingMode, ToPrimitive};
use datafusion::arrow::datatypes::i256;
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{Expr, lit};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Number;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

/// One `lower <= x < upper` range and its label.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Range {
    /// Lowest value in the range (included). Left out: no lower limit.
    #[serde(default)]
    pub lower: Option<Number>,
    /// First value above the range (not included). Left out: no upper limit.
    #[serde(default)]
    pub upper: Option<Number>,
    /// Label written for values in this range.
    pub value: String,
}

/// Exact value of a YAML number. YAML floats come in as `f64`; their
/// shortest text (`0.1`) is taken as meant, not the binary value behind it.
fn exact(n: &Number) -> BigDecimal {
    // serde_json's text of a number always parses as a decimal.
    BigDecimal::from_str(&n.to_string()).expect("a JSON number is a decimal")
}

/// Checks each range has `lower < upper` and that no two overlap.
///
/// # Errors
/// An empty list, an empty or reversed range, or an overlap, pointing at the
/// later of the two clashing ranges.
pub(super) fn check(ranges: &[Range], at: &KeyPath) -> Result<(), Diagnostic> {
    if ranges.is_empty() {
        return Err(Diagnostic::error("Add at least one range to \"ranges\".").at_path(at.clone()));
    }
    let mut spans = Vec::with_capacity(ranges.len());
    for (i, r) in ranges.iter().enumerate() {
        let lower = r.lower.as_ref().map(exact);
        let upper = r.upper.as_ref().map(exact);
        if let (Some(l), Some(u)) = (&lower, &upper)
            && l >= u
        {
            return Err(Diagnostic::error(format!(
                "Range \"{}\" holds no value: \"lower\" must be below \"upper\".",
                r.value
            ))
            .with_detail(format!("lower is {l}, upper is {u}"))
            .at_path(at.clone().index(i).key("upper")));
        }
        spans.push((i, lower, upper));
    }
    // An open lower end sorts first.
    spans.sort_by(|a, b| match (&a.1, &b.1) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (Some(x), Some(y)) => x.cmp(y),
    });
    for pair in spans.windows(2) {
        let (prev, next) = (&pair[0], &pair[1]);
        let clear = match (&prev.2, &next.1) {
            (Some(end), Some(start)) => start >= end,
            _ => false,
        };
        if !clear {
            let (first, second) = if prev.0 < next.0 {
                (prev, next)
            } else {
                (next, prev)
            };
            return Err(Diagnostic::error(format!(
                "Range \"{}\" overlaps range \"{}\"; a value can only be in one range.",
                ranges[second.0].value, ranges[first.0].value
            ))
            .with_detail(format!("ranges {} and {} overlap", first.0, second.0))
            .at_path(at.clone().index(second.0)));
        }
    }
    Ok(())
}

/// Which side of a bound a value must fall on.
#[derive(Clone, Copy)]
enum Side {
    /// `x >= bound`.
    AtLeast,
    /// `x < bound`.
    Below,
}

impl Range {
    /// `lower <= x AND x < upper` for a field of type `ty` / `data_type`;
    /// `true` when both ends are open.
    ///
    /// `x` is the field; for floats NaN must already be sent elsewhere.
    pub(super) fn condition(&self, x: &Expr, ty: ValueType, data_type: &DataType) -> Expr {
        let ends = [
            self.lower.as_ref().map(|b| (b, Side::AtLeast)),
            self.upper.as_ref().map(|b| (b, Side::Below)),
        ];
        ends.into_iter()
            .flatten()
            .map(|(b, side)| compare(x, b, side, ty, data_type))
            .reduce(Expr::and)
            .unwrap_or_else(|| lit(true))
    }
}

/// `x >= bound` or `x < bound`, with the bound as a literal of the field's
/// own type, so nothing is cast per row.
fn compare(x: &Expr, bound: &Number, side: Side, ty: ValueType, data_type: &DataType) -> Expr {
    let literal = match ty {
        ValueType::Number => {
            let f = bound.as_f64().unwrap_or(f64::NAN);
            // Arrow orders -0.0 below 0.0; comparing against -0.0 puts both
            // zeros on the same side, as for numbers.
            Ok(ScalarValue::Float64(Some(if f == 0.0 { -0.0 } else { f })))
        }
        ValueType::BigNumber => {
            let (precision, scale) = decimal_shape(data_type);
            let digits = ceil_digits(bound, i64::from(scale));
            let max = BigInt::from(10).pow(u32::from(precision)) - 1;
            decimal(digits, &max, data_type, precision, scale)
        }
        _ => {
            let digits = ceil_digits(bound, 0);
            let (min, max) = int_limits(data_type);
            if digits > BigInt::from(max) {
                Err(true)
            } else if digits < BigInt::from(min) {
                Err(false)
            } else {
                Ok(ScalarValue::try_from_string(digits.to_string(), data_type)
                    .expect("an in-range integer casts to its type"))
            }
        }
    };
    match (literal, side) {
        (Ok(v), Side::AtLeast) => x.clone().gt_eq(lit(v)),
        (Ok(v), Side::Below) => x.clone().lt(lit(v)),
        // The bound is past every value of the type: `Err(true)` means above.
        (Err(above), Side::AtLeast) => lit(!above),
        (Err(above), Side::Below) => lit(above),
    }
}

/// The smallest value of scale `scale` that is `>= bound`, as unscaled
/// digits. Every value of the field is a multiple of `10^-scale`, so
/// `x >= bound` iff `x >= that`, and likewise for `<`.
fn ceil_digits(bound: &Number, scale: i64) -> BigInt {
    exact(bound)
        .with_scale_round(scale, RoundingMode::Ceiling)
        .into_bigint_and_exponent()
        .0
}

/// Decimal literal for unscaled `digits`, or `Err(above)` when the bound is
/// past every value the precision can hold.
fn decimal(
    digits: BigInt,
    max: &BigInt,
    data_type: &DataType,
    precision: u8,
    scale: i8,
) -> Result<ScalarValue, bool> {
    if &digits > max {
        return Err(true);
    }
    if digits < -max.clone() {
        return Err(false);
    }
    let small = digits.to_i128();
    Ok(match data_type {
        DataType::Decimal32(..) => {
            ScalarValue::Decimal32(small.and_then(|v| v.try_into().ok()), precision, scale)
        }
        DataType::Decimal64(..) => {
            ScalarValue::Decimal64(small.and_then(|v| v.try_into().ok()), precision, scale)
        }
        DataType::Decimal128(..) => ScalarValue::Decimal128(small, precision, scale),
        _ => ScalarValue::Decimal256(i256::from_string(&digits.to_string()), precision, scale),
    })
}

/// Precision and scale of a decimal type.
fn decimal_shape(data_type: &DataType) -> (u8, i8) {
    match data_type {
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => (*p, *s),
        _ => unreachable!("big_number fields are decimals"),
    }
}

/// Smallest and largest value of an integer type.
fn int_limits(data_type: &DataType) -> (i128, i128) {
    match data_type {
        DataType::Int8 => (i8::MIN.into(), i8::MAX.into()),
        DataType::Int16 => (i16::MIN.into(), i16::MAX.into()),
        DataType::Int32 => (i32::MIN.into(), i32::MAX.into()),
        DataType::UInt8 => (0, u8::MAX.into()),
        DataType::UInt16 => (0, u16::MAX.into()),
        DataType::UInt32 => (0, u32::MAX.into()),
        DataType::UInt64 => (0, u64::MAX.into()),
        _ => (i64::MIN.into(), i64::MAX.into()),
    }
}
