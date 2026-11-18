//! The column types the PostgreSQL nodes read and write.

use smeltd_core::ValueType;

/// How a column's values travel, by its database type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// `int2`.
    Int2,
    /// `int4`.
    Int4,
    /// `int8`.
    Int8,
    /// `float4`.
    Float4,
    /// `float8`.
    Float8,
    /// `bool`.
    Bool,
    /// `text`, `varchar`, `char` and `name`.
    Text,
    /// `uuid`, written as lowercase hyphenated text.
    Uuid,
    /// `json` and `jsonb`, as the JSON text.
    Json,
    /// `numeric`.
    Numeric,
    /// `date`.
    Date,
    /// `timestamp` (no zone; taken as UTC).
    Timestamp,
    /// `timestamptz`.
    TimestampTz,
    /// `bytea`.
    Bytes,
}

impl Kind {
    /// The kind for a type name as the driver reports it (`INT4`), or
    /// `None` for types the node doesn't read.
    pub(crate) fn of(type_name: &str) -> Option<Self> {
        Some(match type_name {
            "INT2" => Self::Int2,
            "INT4" => Self::Int4,
            "INT8" => Self::Int8,
            "FLOAT4" => Self::Float4,
            "FLOAT8" => Self::Float8,
            "BOOL" => Self::Bool,
            "TEXT" | "VARCHAR" | "CHAR" | "NAME" => Self::Text,
            "UUID" => Self::Uuid,
            "JSON" | "JSONB" => Self::Json,
            "NUMERIC" => Self::Numeric,
            "DATE" => Self::Date,
            "TIMESTAMP" => Self::Timestamp,
            "TIMESTAMPTZ" => Self::TimestampTz,
            "BYTEA" => Self::Bytes,
            _ => return None,
        })
    }

    /// The smeltd type the column's values get.
    pub(crate) fn value_type(self) -> ValueType {
        match self {
            Self::Int2 | Self::Int4 | Self::Int8 => ValueType::Integer,
            Self::Float4 | Self::Float8 => ValueType::Number,
            Self::Bool => ValueType::Boolean,
            Self::Text | Self::Uuid => ValueType::String,
            Self::Json => ValueType::Json,
            Self::Numeric => ValueType::BigNumber,
            Self::Date => ValueType::Date,
            Self::Timestamp | Self::TimestampTz => ValueType::Timestamp,
            Self::Bytes => ValueType::Binary,
        }
    }
}
