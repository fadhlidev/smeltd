//! Arrow kernels behind the `calculator` ops: casts, checked arithmetic,
//! zero checks, text joining, `abs` and `round`.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal128Type, Float64Type, Int64Type};
use arrow_array::{
    ArrayRef, BooleanArray, Datum, Decimal128Array, Float64Array, Int64Array, Scalar,
};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{ArrowError, DataType};

use super::op::Op;

/// Casts that fail on overflow instead of writing null.
pub(super) fn strict() -> CastOptions<'static> {
    CastOptions {
        safe: false,
        ..CastOptions::default()
    }
}

/// `array` cast to `to`, untouched when it already is.
pub(super) fn to(array: &ArrayRef, to: &DataType) -> Result<ArrayRef, ArrowError> {
    if array.data_type() == to {
        Ok(array.clone())
    } else {
        cast_with_options(array, to, &strict())
    }
}

/// `x` as a kernel argument: a scalar repeats its one value.
pub(super) fn datum(x: &ArrayRef, scalar: bool) -> Box<dyn Datum> {
    if scalar {
        Box::new(Scalar::new(x.clone()))
    } else {
        Box::new(x.clone())
    }
}

/// Dates and timestamps as whole days since 1970-01-01.
pub(super) fn days(x: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    to(&to(x, &DataType::Date32)?, &DataType::Int64)
}

/// Arithmetic kernel of `op`; either side may be a scalar. Integer ops fail
/// on overflow rather than wrap.
pub(super) fn kernel(op: Op, a: &dyn Datum, b: &dyn Datum) -> Result<ArrayRef, ArrowError> {
    use arrow_arith::numeric as n;
    match op {
        Op::Add => n::add(a, b),
        Op::Sub => n::sub(a, b),
        Op::Mul => n::mul(a, b),
        Op::Div => n::div(a, b),
        Op::Rem => n::rem(a, b),
        _ => unreachable!("only arithmetic ops reach the kernel"),
    }
}

/// Per-row "is 0" of a numeric column (null stays null).
pub(super) fn is_zero(c: &ArrayRef) -> Result<BooleanArray, ArrowError> {
    let zero: ArrayRef = match c.data_type() {
        DataType::Int64 => Arc::new(Int64Array::from(vec![0])),
        DataType::Float64 => Arc::new(Float64Array::from(vec![0.0])),
        DataType::Decimal128(p, s) => {
            Arc::new(Decimal128Array::from(vec![0]).with_precision_and_scale(*p, *s)?)
        }
        other => {
            return Err(ArrowError::InvalidArgumentError(format!(
                "no zero for {other}"
            )));
        }
    };
    arrow_ord::cmp::eq(c, &Scalar::new(zero))
}

/// `a` then `b` as text; a scalar `b` is repeated to `rows`.
pub(super) fn concat(
    a: &ArrayRef,
    b: &ArrayRef,
    scalar: bool,
    rows: usize,
) -> Result<ArrayRef, ArrowError> {
    let b = if scalar {
        let s = b.as_string::<i32>();
        Arc::new(arrow_array::StringArray::new_repeated(s.value(0), rows)) as ArrayRef
    } else {
        b.clone()
    };
    arrow_string::concat_elements::concat_elements_dyn(a, &b)
}

/// `|a|`, failing on the one integer without a positive twin.
pub(super) fn abs(a: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    use arrow_arith::arity::{try_unary, unary};
    let overflow = || ArrowError::ComputeError("Overflow happened on: abs".into());
    Ok(match a.data_type() {
        DataType::Int64 => Arc::new(try_unary::<_, _, Int64Type>(
            a.as_primitive::<Int64Type>(),
            |v| v.checked_abs().ok_or_else(overflow),
        )?),
        DataType::Float64 => Arc::new(unary::<_, _, Float64Type>(
            a.as_primitive::<Float64Type>(),
            f64::abs,
        )),
        DataType::Decimal128(p, s) => Arc::new(
            try_unary::<_, _, Decimal128Type>(a.as_primitive::<Decimal128Type>(), |v| {
                v.checked_abs().ok_or_else(overflow)
            })?
            .with_precision_and_scale(*p, *s)?,
        ),
        _ => a.clone(),
    })
}

/// `a` rounded half away from zero to `digits` after the point. Whole numbers
/// are already round; exact decimals are cast down, which rounds that way.
pub(super) fn round(a: &ArrayRef, digits: i8, out: &DataType) -> Result<ArrayRef, ArrowError> {
    match a.data_type() {
        DataType::Float64 => {
            let f = 10f64.powi(i32::from(digits));
            Ok(Arc::new(arrow_arith::arity::unary::<_, _, Float64Type>(
                a.as_primitive::<Float64Type>(),
                |v| (v * f).round() / f,
            )))
        }
        DataType::Decimal128(..) => to(a, out),
        _ => Ok(a.clone()),
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Date32Array, StringArray};

    use super::*;

    /// `abs` and `round` per type, including the integer without a twin.
    #[test]
    fn abs_and_round() {
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![-3, 4]));
        let r = abs(&ints).expect("abs");
        assert_eq!(r.as_primitive::<Int64Type>().values(), &[3, 4]);
        let min: ArrayRef = Arc::new(Int64Array::from(vec![i64::MIN]));
        assert!(abs(&min).is_err());
        let floats: ArrayRef = Arc::new(Float64Array::from(vec![-1.5, 2.25]));
        let r = abs(&floats).expect("abs");
        assert_eq!(r.as_primitive::<Float64Type>().values(), &[1.5, 2.25]);
        let r = round(&floats, 1, &DataType::Float64).expect("round");
        assert_eq!(r.as_primitive::<Float64Type>().values(), &[-1.5, 2.3]);
        let dec: ArrayRef = Arc::new(
            Decimal128Array::from(vec![-125, 135])
                .with_precision_and_scale(38, 2)
                .expect("decimal"),
        );
        let r = abs(&dec).expect("abs");
        assert_eq!(r.as_primitive::<Decimal128Type>().values(), &[125, 135]);
        let r = round(&dec, 1, &DataType::Decimal128(38, 1)).expect("round");
        assert_eq!(r.as_primitive::<Decimal128Type>().values(), &[-13, 14]);
        assert!(Arc::ptr_eq(
            &round(&ints, 2, &DataType::Int64).expect("round"),
            &ints
        ));
        let text: ArrayRef = Arc::new(StringArray::from(vec!["x"]));
        assert!(Arc::ptr_eq(&abs(&text).expect("untouched"), &text));
    }

    /// Zero checks only exist for the worked-on numeric types.
    #[test]
    fn zero_needs_numbers() {
        let d: ArrayRef = Arc::new(Date32Array::from(vec![0]));
        assert!(is_zero(&d).is_err());
    }
}
