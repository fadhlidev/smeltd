//! Which field types can share one target of `record_normaliser`: only
//! widenings that keep every value exactly.
//!
//! DataFusion's own type union is looser (it turns integer + number into
//! number, which rounds integers above 2^53), so the node keeps this
//! whitelist instead.

use arrow_schema::DataType;

use crate::types::DECIMAL_PRECISION;

/// Signedness and bit width of an integer type.
fn int(t: &DataType) -> Option<(bool, u8)> {
    Some(match t {
        DataType::Int8 => (true, 8),
        DataType::Int16 => (true, 16),
        DataType::Int32 => (true, 32),
        DataType::Int64 => (true, 64),
        DataType::UInt8 => (false, 8),
        DataType::UInt16 => (false, 16),
        DataType::UInt32 => (false, 32),
        DataType::UInt64 => (false, 64),
        _ => return None,
    })
}

/// Integer type of `signed`ness and `bits` (8 to 64).
fn int_type(signed: bool, bits: u8) -> DataType {
    match (signed, bits) {
        (true, 8) => DataType::Int8,
        (true, 16) => DataType::Int16,
        (true, 32) => DataType::Int32,
        (true, _) => DataType::Int64,
        (false, 8) => DataType::UInt8,
        (false, 16) => DataType::UInt16,
        (false, 32) => DataType::UInt32,
        (false, _) => DataType::UInt64,
    }
}

/// Smallest integer type holding every value of both: same signedness
/// takes the wider one; unsigned with signed needs a signed type twice the
/// unsigned width, so `uint64` mixes with no signed type.
fn int_union((sa, ba): (bool, u8), (sb, bb): (bool, u8)) -> Option<DataType> {
    if sa == sb {
        return Some(int_type(sa, ba.max(bb)));
    }
    let (unsigned, signed) = if sa { (bb, ba) } else { (ba, bb) };
    let bits = signed.max(unsigned.checked_mul(2)?);
    (bits <= 64).then(|| int_type(true, bits))
}

/// Bit width of a float type.
fn float(t: &DataType) -> Option<u8> {
    match t {
        DataType::Float16 => Some(16),
        DataType::Float32 => Some(32),
        DataType::Float64 => Some(64),
        _ => None,
    }
}

/// Precision and scale of a decimal that fits 128 bits.
fn decimal(t: &DataType) -> Option<(u8, i8)> {
    match t {
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s) => {
            Some((*p, *s))
        }
        _ => None,
    }
}

/// Decimal holding both: the larger scale and the larger count of digits
/// before the point, if that still fits [`DECIMAL_PRECISION`].
fn decimal_union((pa, sa): (u8, i8), (pb, sb): (u8, i8)) -> Option<DataType> {
    let scale = sa.max(sb);
    let whole = (i16::from(pa) - i16::from(sa)).max(i16::from(pb) - i16::from(sb));
    let precision = u8::try_from(whole + i16::from(scale)).ok()?;
    (1..=DECIMAL_PRECISION)
        .contains(&precision)
        .then_some(DataType::Decimal128(precision, scale))
}

/// Type that holds every value of `a` and of `b` exactly, or `None` when
/// mixing them would lose data or makes no sense (integer 64 with number,
/// date with timestamp, text with number).
pub(super) fn widen(a: &DataType, b: &DataType) -> Option<DataType> {
    if a == b {
        return Some(a.clone());
    }
    match (a, b) {
        (DataType::Null, t) | (t, DataType::Null) => return Some(t.clone()),
        (DataType::Utf8, DataType::LargeUtf8) | (DataType::LargeUtf8, DataType::Utf8) => {
            return Some(DataType::LargeUtf8);
        }
        _ => {}
    }
    if let (Some(x), Some(y)) = (int(a), int(b)) {
        return int_union(x, y);
    }
    if let (Some(x), Some(y)) = (float(a), float(b)) {
        return Some(if x.max(y) == 64 {
            DataType::Float64
        } else {
            DataType::Float32
        });
    }
    // Integers up to 32 bits fit the 53-bit mantissa of a float64.
    let small_int = |t: &DataType| int(t).is_some_and(|(_, bits)| bits <= 32);
    if (float(a).is_some() && small_int(b)) || (small_int(a) && float(b).is_some()) {
        return Some(DataType::Float64);
    }
    if let (Some(x), Some(y)) = (decimal(a), decimal(b)) {
        return decimal_union(x, y);
    }
    None
}

#[cfg(test)]
mod tests {
    use arrow_schema::{DataType as T, TimeUnit};

    use super::widen;

    /// Lossless pairs widen to the type named, both ways round.
    #[test]
    fn widens_lossless_pairs() {
        let cases = [
            (T::Int8, T::Int64, T::Int64),
            (T::Int16, T::Int32, T::Int32),
            (T::UInt8, T::UInt32, T::UInt32),
            (T::UInt32, T::Int8, T::Int64),
            (T::UInt8, T::Int16, T::Int16),
            (T::UInt16, T::Int8, T::Int32),
            (T::Float32, T::Float64, T::Float64),
            (T::Float16, T::Float32, T::Float32),
            (T::Int32, T::Float64, T::Float64),
            (T::UInt32, T::Float32, T::Float64),
            (
                T::Decimal128(10, 2),
                T::Decimal128(12, 4),
                T::Decimal128(12, 4),
            ),
            (
                T::Decimal128(10, 0),
                T::Decimal64(5, 3),
                T::Decimal128(13, 3),
            ),
            (T::Decimal32(5, 2), T::Decimal32(5, 2), T::Decimal32(5, 2)),
            (T::Utf8, T::LargeUtf8, T::LargeUtf8),
            (T::Null, T::Date32, T::Date32),
            (T::Boolean, T::Boolean, T::Boolean),
        ];
        for (a, b, want) in cases {
            assert_eq!(widen(&a, &b), Some(want.clone()), "{a} + {b}");
            assert_eq!(widen(&b, &a), Some(want), "{b} + {a}");
        }
    }

    /// Pairs that would round, truncate or mix kinds don't widen.
    #[test]
    fn rejects_lossy_or_mixed_pairs() {
        let ts = T::Timestamp(TimeUnit::Microsecond, Some("+00:00".into()));
        let cases = [
            (T::Int64, T::Float64),
            (T::UInt64, T::Float64),
            (T::Int64, T::Float32),
            (T::UInt64, T::Int64),
            (T::UInt64, T::Int8),
            (T::Date32, ts.clone()),
            (T::Utf8, T::Int64),
            (T::Utf8, T::Boolean),
            (T::Decimal128(38, 0), T::Decimal128(38, 10)),
            (T::Decimal256(40, 2), T::Decimal128(10, 2)),
            (T::Int32, T::Decimal128(10, 2)),
            (T::Utf8, T::Utf8View),
            (ts, T::Timestamp(TimeUnit::Millisecond, None)),
        ];
        for (a, b) in cases {
            assert_eq!(widen(&a, &b), None, "{a} + {b}");
            assert_eq!(widen(&b, &a), None, "{b} + {a}");
        }
    }
}
