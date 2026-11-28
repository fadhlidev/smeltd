//! Logical field types and how they map onto Arrow.
//!
//! Users think in [`ValueType`]s (`date`, `big_number`, ...); batches carry Arrow
//! [`DataType`]s. This module is the single place that maps one to the other,
//! and [`convert`] turns a column from one type into another, with optional
//! format masks (`%d/%m/%Y`, `#,##0.00`).

pub mod convert;
mod json;

use std::collections::HashMap;

use arrow_schema::{DataType, Field, TimeUnit};
use smeltd_core::ValueType;

pub use convert::{BadValue, BadValueOr, Converter, Format};
pub use json::json_value;

/// Timezone stored on every timestamp column. Values are instants; the offset
/// they were written with is applied when they are parsed.
pub const TIMESTAMP_TZ: &str = "+00:00";

/// Digits after the point for `big_number` fields that don't say otherwise.
pub const DEFAULT_SCALE: i8 = 10;

/// Total digits of a `big_number` (the widest 128-bit decimal).
pub const DECIMAL_PRECISION: u8 = 38;

/// Field metadata key holding the logical type, for types Arrow can't tell
/// apart on its own (`json` is stored as text).
pub const TYPE_KEY: &str = "smeltd.type";

/// Arrow type used to store values of `ty`. `scale` is the number of digits
/// after the point for `big_number` (ignored otherwise).
pub fn data_type(ty: ValueType, scale: Option<i8>) -> DataType {
    match ty {
        ValueType::String | ValueType::Json => DataType::Utf8,
        ValueType::Integer => DataType::Int64,
        ValueType::Number => DataType::Float64,
        ValueType::BigNumber => {
            DataType::Decimal128(DECIMAL_PRECISION, scale.unwrap_or(DEFAULT_SCALE))
        }
        ValueType::Boolean => DataType::Boolean,
        ValueType::Date => DataType::Date32,
        ValueType::Timestamp => {
            DataType::Timestamp(TimeUnit::Microsecond, Some(TIMESTAMP_TZ.into()))
        }
        ValueType::Binary => DataType::Binary,
    }
}

/// Nullable Arrow field for a value of `ty`, tagged with its logical type when
/// the Arrow type alone would lose it.
pub fn field(name: &str, ty: ValueType, scale: Option<i8>) -> Field {
    let f = Field::new(name, data_type(ty, scale), true);
    if ty == ValueType::Json {
        f.with_metadata(HashMap::from([(
            TYPE_KEY.to_owned(),
            type_name(ty).to_owned(),
        )]))
    } else {
        f
    }
}

/// Logical type of an Arrow field, or `None` for Arrow types smeltd doesn't use.
pub fn value_type(field: &Field) -> Option<ValueType> {
    let ty = match field.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            match field.metadata().get(TYPE_KEY).map(String::as_str) {
                Some("json") => ValueType::Json,
                _ => ValueType::String,
            }
        }
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => ValueType::Integer,
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
            ValueType::Integer
        }
        DataType::Float16 | DataType::Float32 | DataType::Float64 => ValueType::Number,
        DataType::Decimal32(..)
        | DataType::Decimal64(..)
        | DataType::Decimal128(..)
        | DataType::Decimal256(..) => ValueType::BigNumber,
        DataType::Boolean => ValueType::Boolean,
        DataType::Date32 | DataType::Date64 => ValueType::Date,
        DataType::Timestamp(..) => ValueType::Timestamp,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => ValueType::Binary,
        _ => return None,
    };
    Some(ty)
}

/// Type name as written in YAML (`big_number`).
pub fn type_name(ty: ValueType) -> &'static str {
    match ty {
        ValueType::String => "string",
        ValueType::Integer => "integer",
        ValueType::Number => "number",
        ValueType::BigNumber => "big_number",
        ValueType::Boolean => "boolean",
        ValueType::Date => "date",
        ValueType::Timestamp => "timestamp",
        ValueType::Binary => "binary",
        ValueType::Json => "json",
    }
}

/// What a value of `ty` is called in messages ("a whole number").
pub fn describe(ty: ValueType) -> &'static str {
    match ty {
        ValueType::String => "text",
        ValueType::Integer => "a whole number",
        ValueType::Number => "a number",
        ValueType::BigNumber => "an exact number",
        ValueType::Boolean => "true or false",
        ValueType::Date => "a date",
        ValueType::Timestamp => "a date and time",
        ValueType::Binary => "bytes",
        ValueType::Json => "JSON",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every logical type that can be stored.
    const ALL: [ValueType; 9] = [
        ValueType::String,
        ValueType::Integer,
        ValueType::Number,
        ValueType::BigNumber,
        ValueType::Boolean,
        ValueType::Date,
        ValueType::Timestamp,
        ValueType::Binary,
        ValueType::Json,
    ];

    /// Mapping a type to a field and back gives the same type.
    #[test]
    fn types_round_trip_through_fields() {
        for ty in ALL {
            assert_eq!(value_type(&field("f", ty, None)), Some(ty), "{ty:?}");
        }
    }

    /// Names match the YAML spelling used by serde.
    #[test]
    fn names_match_serde() {
        for ty in ALL {
            let json = serde_json::to_value(ty).expect("serialise");
            assert_eq!(json.as_str(), Some(type_name(ty)));
            assert!(!describe(ty).is_empty());
        }
    }

    /// Big numbers keep the requested scale; timestamps are stored in UTC.
    #[test]
    fn data_types_carry_scale_and_timezone() {
        assert_eq!(
            data_type(ValueType::BigNumber, Some(2)),
            DataType::Decimal128(38, 2)
        );
        assert_eq!(
            data_type(ValueType::BigNumber, None),
            DataType::Decimal128(38, DEFAULT_SCALE)
        );
        assert_eq!(
            data_type(ValueType::Timestamp, None),
            DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into()))
        );
    }

    /// Other Arrow integer and float widths still map to a logical type.
    #[test]
    fn foreign_arrow_types_map_to_nearest() {
        let f = |dt| value_type(&Field::new("f", dt, true));
        assert_eq!(f(DataType::Int32), Some(ValueType::Integer));
        assert_eq!(f(DataType::UInt8), Some(ValueType::Integer));
        assert_eq!(f(DataType::Float32), Some(ValueType::Number));
        assert_eq!(f(DataType::Date64), Some(ValueType::Date));
        assert_eq!(f(DataType::LargeBinary), Some(ValueType::Binary));
        assert_eq!(f(DataType::Null), None);
    }
}
