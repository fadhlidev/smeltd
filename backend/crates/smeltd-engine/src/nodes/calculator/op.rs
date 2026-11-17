//! Operations of `calculator`: what each needs, the type it returns, and the
//! Arrow kernels that run it. Types are settled once per set of incoming
//! fields ([`bind`]); running ([`Bound::eval`]) only casts and calls kernels.

use arrow_arith::temporal::{DatePart, date_part};
use arrow_array::{Array, ArrayRef, BooleanArray};
use arrow_schema::{ArrowError, DataType};
use arrow_select::filter::prep_null_mask_filter;
use arrow_select::nullif::nullif;
use schemars::JsonSchema;
use serde::Deserialize;

use super::kernels::{abs, concat, datum, days, is_zero, kernel, round, to};
use crate::types::{self, DECIMAL_PRECISION};

/// What a calculated field does with `a` (and `b` or `value`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Op {
    /// `a + b`.
    Add,
    /// `a - b`.
    Sub,
    /// `a * b`.
    Mul,
    /// `a / b`. Two whole numbers give a number with decimals, never a
    /// truncated whole number.
    Div,
    /// Remainder of `a / b`, with the sign of `a`.
    Rem,
    /// `-a`.
    Neg,
    /// `a` without its sign.
    Abs,
    /// `a` rounded half away from zero to `digits` after the point.
    Round,
    /// Date `a` moved by `b` days.
    AddDays,
    /// Days from date `a` to date `b` (negative when `b` is earlier).
    DaysBetween,
    /// Year of date `a`.
    Year,
    /// Month (1-12) of date `a`.
    Month,
    /// Day of month (1-31) of date `a`.
    Day,
    /// `a` followed by `b`, both as text. Empty if either is empty.
    Concat,
    /// `a` unchanged.
    Copy,
}

impl Op {
    /// True when the op takes a second operand (`b` or `value`).
    pub fn binary(self) -> bool {
        matches!(
            self,
            Op::Add
                | Op::Sub
                | Op::Mul
                | Op::Div
                | Op::Rem
                | Op::AddDays
                | Op::DaysBetween
                | Op::Concat
        )
    }

    /// True when a 0 second operand makes the result undefined.
    pub(super) fn divides(self) -> bool {
        matches!(self, Op::Div | Op::Rem)
    }
}

/// How a numeric column takes part in arithmetic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Num {
    /// Any integer width, worked on as 64-bit.
    Int,
    /// Any float width, worked on as 64-bit.
    Float,
    /// Exact decimal with this scale, worked on as 128-bit.
    Dec(i8),
}

impl Num {
    /// Kind of `dt`, if it is numeric and supported.
    fn of(dt: &DataType) -> Option<Self> {
        use DataType::*;
        match dt {
            Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64 => Some(Num::Int),
            Float16 | Float32 | Float64 => Some(Num::Float),
            Decimal32(_, s) | Decimal64(_, s) | Decimal128(_, s) => Some(Num::Dec(*s)),
            _ => None,
        }
    }

    /// Arrow type values of this kind are cast to.
    fn data_type(self) -> DataType {
        match self {
            Num::Int => DataType::Int64,
            Num::Float => DataType::Float64,
            Num::Dec(s) => DataType::Decimal128(DECIMAL_PRECISION, s),
        }
    }
}

/// True for date and timestamp columns.
fn is_time(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(..)
    )
}

/// Why an operand doesn't suit an op: which operand (`0` = a, `1` = b) and
/// what it should have been.
#[derive(Debug, PartialEq, Eq)]
pub struct Mismatch {
    /// Operand index: 0 for `a`, 1 for `b`.
    pub operand: usize,
    /// What was needed, in plain words.
    pub wanted: &'static str,
}

/// An op with its operand casts and result type settled.
#[derive(Debug)]
pub struct Bound {
    /// The op.
    op: Op,
    /// Cast for `a` before the kernel, if its type differs.
    ta: DataType,
    /// Cast for `b`, for binary ops.
    tb: Option<DataType>,
    /// Digits for `round`.
    digits: i8,
    /// Result type.
    out: DataType,
}

/// Settles casts and the result type of `op` on operands of types `a` and
/// `b` (`b` only for binary ops).
///
/// # Errors
/// The operand that doesn't suit the op.
pub fn bind(op: Op, a: &DataType, b: Option<&DataType>, digits: i8) -> Result<Bound, Mismatch> {
    let need = |operand, ok: bool, wanted| {
        if ok {
            Ok(())
        } else {
            Err(Mismatch { operand, wanted })
        }
    };
    let num = |operand, dt: &DataType| {
        Num::of(dt).ok_or(Mismatch {
            operand,
            wanted: "a number",
        })
    };
    let bound = |ta: DataType, tb: Option<DataType>, out: DataType| Bound {
        op,
        ta,
        tb,
        digits,
        out,
    };
    let b_type = || b.expect("binary ops get b");
    Ok(match op {
        Op::Add | Op::Sub | Op::Mul | Op::Div | Op::Rem => {
            let (x, y) = (num(0, a)?, num(1, b_type())?);
            let (x, y) = match (x, y) {
                (Num::Float, _) | (_, Num::Float) => (Num::Float, Num::Float),
                (Num::Int, Num::Int) if op == Op::Div => (Num::Float, Num::Float),
                (Num::Dec(s), Num::Int) => (Num::Dec(s), Num::Dec(0)),
                (Num::Int, Num::Dec(s)) => (Num::Dec(0), Num::Dec(s)),
                other => other,
            };
            // The result type is what the kernel returns for these inputs;
            // found by running it on empty columns, so it never drifts.
            let (ta, tb) = (x.data_type(), y.data_type());
            let (ea, eb) = (
                arrow_array::new_empty_array(&ta),
                arrow_array::new_empty_array(&tb),
            );
            let out = kernel(op, &ea, &eb)
                .map_err(|_| Mismatch {
                    operand: 1,
                    wanted: "a number the result fits with",
                })?
                .data_type()
                .clone();
            bound(ta, Some(tb), out)
        }
        Op::Neg | Op::Abs | Op::Round => {
            let t = num(0, a)?.data_type();
            let out = match (&t, op) {
                (DataType::Decimal128(_, s), Op::Round) if digits < *s => {
                    DataType::Decimal128(DECIMAL_PRECISION, digits)
                }
                _ => t.clone(),
            };
            bound(t, None, out)
        }
        Op::AddDays => {
            need(
                0,
                matches!(a, DataType::Date32 | DataType::Date64),
                "a date",
            )?;
            need(
                1,
                Num::of(b_type()) == Some(Num::Int),
                "a whole number of days",
            )?;
            bound(DataType::Date32, Some(DataType::Int64), DataType::Date32)
        }
        Op::DaysBetween => {
            need(0, is_time(a), "a date")?;
            need(1, is_time(b_type()), "a date")?;
            bound(DataType::Date32, Some(DataType::Date32), DataType::Int64)
        }
        Op::Year | Op::Month | Op::Day => {
            need(0, is_time(a), "a date")?;
            bound(a.clone(), None, DataType::Int64)
        }
        Op::Concat => {
            let text = |dt: &DataType| {
                Num::of(dt).is_some()
                    || is_time(dt)
                    || matches!(
                        dt,
                        DataType::Utf8
                            | DataType::LargeUtf8
                            | DataType::Utf8View
                            | DataType::Boolean
                    )
            };
            need(0, text(a), "a value that can be written as text")?;
            need(1, text(b_type()), "a value that can be written as text")?;
            bound(DataType::Utf8, Some(DataType::Utf8), DataType::Utf8)
        }
        Op::Copy => bound(a.clone(), None, a.clone()),
    })
}

/// Second operand: a column of the batch or a constant.
pub enum Operand<'a> {
    /// Column, as long as the batch.
    Column(&'a ArrayRef),
    /// One value for every record, already prepared by [`Bound::constant`].
    Const(&'a ArrayRef),
}

impl Bound {
    /// Result type.
    pub fn out(&self) -> &DataType {
        &self.out
    }

    /// `a` cast to what the kernel needs.
    fn prep_a(&self, a: &ArrayRef) -> Result<ArrayRef, ArrowError> {
        match self.op {
            Op::AddDays | Op::DaysBetween => days(a),
            _ => to(a, &self.ta),
        }
    }

    /// `b` cast to what the kernel needs.
    fn prep_b(&self, b: &ArrayRef) -> Result<ArrayRef, ArrowError> {
        let tb = self.tb.as_ref().expect("binary ops have tb");
        match self.op {
            Op::DaysBetween => days(b),
            _ => to(b, tb),
        }
    }

    /// A constant second operand (one value) prepared once for the kernel.
    ///
    /// # Errors
    /// The constant doesn't fit the type needed, or is a 0 divisor.
    pub fn constant(&self, value: &ArrayRef) -> Result<ArrayRef, String> {
        let v = self.prep_b(value).map_err(|e| e.to_string())?;
        if self.op.divides() && is_zero(&v).map_err(|e| e.to_string())?.value(0) {
            return Err("it divides by 0".into());
        }
        Ok(v)
    }

    /// Runs the op over `a` (and `b`), `rows` records long. Also returns the
    /// rows whose divisor was 0 (result empty there), for ops that divide.
    ///
    /// # Errors
    /// Arrow refusing a value: an overflow, or a date out of range.
    pub fn eval(
        &self,
        a: &ArrayRef,
        b: Option<Operand<'_>>,
        rows: usize,
    ) -> Result<(ArrayRef, Option<BooleanArray>), ArrowError> {
        let a = self.prep_a(a)?;
        let Some(b) = b else {
            return Ok((self.unary(&a)?, None));
        };
        let (b, scalar) = match b {
            Operand::Const(c) => (c.clone(), true),
            Operand::Column(c) => (self.prep_b(c)?, false),
        };
        let (b, zero) = if self.op.divides() && !scalar {
            let zero = is_zero(&b)?;
            let zero = if zero.null_count() > 0 {
                prep_null_mask_filter(&zero)
            } else {
                zero
            };
            if zero.true_count() > 0 {
                (nullif(&b, &zero)?, Some(zero))
            } else {
                (b, None)
            }
        } else {
            (b, None)
        };
        let (da, db) = (datum(&a, false), datum(&b, scalar));
        let out = match self.op {
            Op::Concat => concat(&a, &b, scalar, rows)?,
            Op::AddDays => {
                let sum = arrow_arith::numeric::add(da.as_ref(), db.as_ref())?;
                to(&to(&sum, &DataType::Int32)?, &DataType::Date32)?
            }
            Op::DaysBetween => arrow_arith::numeric::sub(db.as_ref(), da.as_ref())?,
            op => kernel(op, da.as_ref(), db.as_ref())?,
        };
        Ok((out, zero))
    }

    /// One-operand ops.
    fn unary(&self, a: &ArrayRef) -> Result<ArrayRef, ArrowError> {
        match self.op {
            Op::Neg => arrow_arith::numeric::neg(a),
            Op::Abs => abs(a),
            Op::Round => round(a, self.digits, &self.out),
            Op::Year => to(&date_part(a, DatePart::Year)?, &DataType::Int64),
            Op::Month => to(&date_part(a, DatePart::Month)?, &DataType::Int64),
            Op::Day => to(&date_part(a, DatePart::Day)?, &DataType::Int64),
            _ => Ok(a.clone()),
        }
    }
}

/// Plain-words name of a column type, for messages.
pub fn describe(dt: &DataType) -> &'static str {
    let f = arrow_schema::Field::new("", dt.clone(), true);
    types::value_type(&f).map_or("of an unsupported type", types::describe)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Result type of `op` on operands of the given types.
    fn out(op: Op, a: DataType, b: Option<DataType>) -> Result<DataType, Mismatch> {
        bind(op, &a, b.as_ref(), 0).map(|b| b.out().clone())
    }

    /// Typing rules: floats win, decimals stay exact, int / int has decimals.
    #[test]
    fn result_types() {
        use DataType::*;
        assert_eq!(out(Op::Add, Int32, Some(Int64)), Ok(Int64));
        assert_eq!(out(Op::Div, Int64, Some(Int64)), Ok(Float64));
        assert_eq!(out(Op::Rem, Int64, Some(Int64)), Ok(Int64));
        assert_eq!(out(Op::Mul, Float32, Some(Int64)), Ok(Float64));
        assert_eq!(
            out(Op::Add, Decimal128(38, 2), Some(Int64)),
            Ok(Decimal128(38, 2))
        );
        assert_eq!(out(Op::Concat, Int64, Some(Date32)), Ok(Utf8));
        assert_eq!(out(Op::Year, Date32, None), Ok(Int64));
        assert_eq!(out(Op::Copy, Boolean, None), Ok(Boolean));
        assert_eq!(
            bind(Op::Round, &Decimal128(38, 4), None, 1).map(|b| b.out().clone()),
            Ok(Decimal128(38, 1))
        );
    }

    /// Operands that don't suit say which one and why.
    #[test]
    fn mismatches() {
        use DataType::*;
        let wanted = |op, a, b| out(op, a, b).expect_err("mismatch");
        assert_eq!(
            wanted(Op::Add, Utf8, Some(Int64)),
            Mismatch {
                operand: 0,
                wanted: "a number"
            }
        );
        assert_eq!(wanted(Op::Sub, Int64, Some(Boolean)).operand, 1);
        assert_eq!(wanted(Op::AddDays, Int64, Some(Int64)).wanted, "a date");
        assert_eq!(wanted(Op::AddDays, Date32, Some(Float64)).operand, 1);
        assert_eq!(wanted(Op::DaysBetween, Date32, Some(Utf8)).operand, 1);
        assert_eq!(wanted(Op::Month, Utf8, None).wanted, "a date");
        assert_eq!(wanted(Op::Neg, Utf8, None).wanted, "a number");
        assert_eq!(wanted(Op::Concat, Binary, Some(Utf8)).operand, 0);
        assert_eq!(wanted(Op::Concat, Utf8, Some(Binary)).operand, 1);
        assert_eq!(wanted(Op::DaysBetween, Utf8, Some(Date32)).operand, 0);
        // Decimal products whose scale can't be stored.
        assert_eq!(
            wanted(Op::Mul, Decimal128(38, 30), Some(Decimal128(38, 30))).operand,
            1
        );
    }
}
