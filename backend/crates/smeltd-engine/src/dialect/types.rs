//! Column types each dialect stores smeltd types in, and the smeltd type
//! each database column type is read as.

use smeltd_core::ValueType;

use super::Dialect;
use crate::types::{DECIMAL_PRECISION, DEFAULT_SCALE};

impl Dialect {
    /// The column type for values of type `t`. Key columns (`key`) get
    /// bounded text and bytes, which every database can index.
    pub fn column_type(self, t: ValueType, key: bool) -> String {
        let decimal = format!("DECIMAL({DECIMAL_PRECISION}, {DEFAULT_SCALE})");
        let ty = match (self, t) {
            (Self::Clickhouse, _) => clickhouse_type(t),
            (Self::Snowflake, _) => snowflake_type(t),
            (Self::Bigquery, _) => bigquery_type(t),
            (_, ValueType::Integer) => "BIGINT",
            (Self::Postgres, ValueType::Number) => "DOUBLE PRECISION",
            (Self::Sqlserver, ValueType::Number) => "FLOAT",
            (Self::Mysql | Self::Sqlite, ValueType::Number) => "DOUBLE",
            (_, ValueType::BigNumber) => return decimal,
            (Self::Sqlserver, ValueType::Boolean) => "BIT",
            (_, ValueType::Boolean) => "BOOLEAN",
            (_, ValueType::Date) => "DATE",
            (Self::Postgres, ValueType::Timestamp) => "TIMESTAMPTZ",
            (Self::Mysql, ValueType::Timestamp) => "DATETIME(6)",
            (Self::Sqlite, ValueType::Timestamp) => "DATETIME",
            (Self::Sqlserver, ValueType::Timestamp) => "DATETIMEOFFSET",
            (Self::Postgres, ValueType::Json) => "JSONB",
            (Self::Mysql, ValueType::Json) => "JSON",
            (Self::Postgres, ValueType::Binary) => "BYTEA",
            (Self::Mysql, ValueType::Binary) if key => "VARBINARY(255)",
            (Self::Mysql, ValueType::Binary) => "LONGBLOB",
            (Self::Sqlite, ValueType::Binary) => "BLOB",
            (Self::Sqlserver, ValueType::Binary) if key => "VARBINARY(450)",
            (Self::Sqlserver, ValueType::Binary) => "VARBINARY(MAX)",
            (Self::Mysql, ValueType::String) if key => "VARCHAR(255)",
            (Self::Mysql, ValueType::String) => "LONGTEXT",
            (Self::Sqlserver, ValueType::String | ValueType::Json) if key => "NVARCHAR(450)",
            (Self::Sqlserver, ValueType::String | ValueType::Json) => "NVARCHAR(MAX)",
            (Self::Postgres | Self::Sqlite, ValueType::String)
            | (Self::Sqlite, ValueType::Json) => "TEXT",
        };
        ty.to_owned()
    }

    /// The smeltd type a column of database type `type_name` is read as
    /// (case and any `(size)` ignored), or `None` when it has none.
    pub fn value_type(self, type_name: &str) -> Option<ValueType> {
        match self {
            Self::Clickhouse => return clickhouse_value_type(type_name),
            Self::Snowflake => return snowflake_value_type(type_name),
            Self::Bigquery => return bigquery_value_type(type_name),
            _ => {}
        }
        let upper = type_name.trim().to_ascii_uppercase();
        let base = upper.split('(').next().unwrap_or_default().trim();
        let base = base.strip_suffix(" UNSIGNED").unwrap_or(base);
        Some(match (self, base) {
            (Self::Mysql, "BOOLEAN" | "BOOL") | (Self::Sqlserver, "BIT") => ValueType::Boolean,
            (Self::Postgres, "BOOL" | "BOOLEAN") | (Self::Sqlite, "BOOLEAN" | "BOOL") => {
                ValueType::Boolean
            }
            (
                _,
                "INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT" | "MEDIUMINT" | "INT2"
                | "INT4" | "INT8" | "YEAR" | "SERIAL" | "BIGSERIAL",
            ) => ValueType::Integer,
            (_, "FLOAT" | "DOUBLE" | "REAL" | "FLOAT4" | "FLOAT8" | "DOUBLE PRECISION") => {
                ValueType::Number
            }
            (_, "DECIMAL" | "NUMERIC" | "MONEY" | "SMALLMONEY") => ValueType::BigNumber,
            (_, "DATE") => ValueType::Date,
            (
                _,
                "TIMESTAMP"
                | "TIMESTAMPTZ"
                | "DATETIME"
                | "DATETIME2"
                | "SMALLDATETIME"
                | "DATETIMEOFFSET"
                | "TIMESTAMP WITH TIME ZONE"
                | "TIMESTAMP WITHOUT TIME ZONE",
            ) => ValueType::Timestamp,
            (_, "JSON" | "JSONB") => ValueType::Json,
            (
                _,
                "BYTEA" | "BLOB" | "TINYBLOB" | "MEDIUMBLOB" | "LONGBLOB" | "BINARY" | "VARBINARY"
                | "IMAGE",
            ) => ValueType::Binary,
            (
                _,
                "TEXT" | "VARCHAR" | "CHAR" | "NAME" | "UUID" | "TINYTEXT" | "MEDIUMTEXT"
                | "LONGTEXT" | "ENUM" | "SET" | "NVARCHAR" | "NCHAR" | "NTEXT" | "XML"
                | "UNIQUEIDENTIFIER" | "CLOB" | "CHARACTER VARYING" | "CHARACTER" | "BPCHAR"
                | "TIME",
            ) => ValueType::String,
            _ => return None,
        })
    }
}

/// The ClickHouse column type for values of type `t`, without
/// `Nullable(...)`. Text keys need no bound: any `String` sorts.
const fn clickhouse_type(t: ValueType) -> &'static str {
    match t {
        ValueType::Integer => "Int64",
        ValueType::Number => "Float64",
        ValueType::BigNumber => "Decimal(38, 10)",
        ValueType::Boolean => "Bool",
        ValueType::Date => "Date32",
        ValueType::Timestamp => "DateTime64(6, 'UTC')",
        ValueType::Json => "JSON",
        ValueType::String | ValueType::Binary => "String",
    }
}

/// The Snowflake column type for values of type `t`. Snowflake doesn't
/// enforce keys, so text and bytes need no bound.
const fn snowflake_type(t: ValueType) -> &'static str {
    match t {
        ValueType::Integer => "NUMBER(38, 0)",
        ValueType::Number => "FLOAT",
        ValueType::BigNumber => "NUMBER(38, 10)",
        ValueType::Boolean => "BOOLEAN",
        ValueType::Date => "DATE",
        ValueType::Timestamp => "TIMESTAMP_TZ(6)",
        ValueType::Json => "VARIANT",
        ValueType::String => "TEXT",
        ValueType::Binary => "BINARY",
    }
}

/// The smeltd type a Snowflake column of type `type_name` is read as, or
/// `None` when it has none. Numbers of scale 0 (`NUMBER(38,0)`, and a
/// bare `NUMBER`, whose scale is 0) read as integers, others as big
/// numbers; `TIME` reads as text; semi-structured values as JSON.
pub(crate) fn snowflake_value_type(type_name: &str) -> Option<ValueType> {
    let upper = type_name.trim().to_ascii_uppercase();
    let (base, args) = upper.split_once('(').unwrap_or((&upper, ""));
    let scale = args
        .trim_end_matches(')')
        .split(',')
        .nth(1)
        .map_or("0", str::trim);
    Some(match base.trim() {
        "NUMBER" | "DECIMAL" | "NUMERIC" if scale != "0" => ValueType::BigNumber,
        "NUMBER" | "DECIMAL" | "NUMERIC" | "INT" | "INTEGER" | "BIGINT" | "SMALLINT"
        | "TINYINT" | "BYTEINT" | "FIXED" => ValueType::Integer,
        "FLOAT" | "FLOAT4" | "FLOAT8" | "DOUBLE" | "DOUBLE PRECISION" | "REAL" => ValueType::Number,
        "BOOLEAN" => ValueType::Boolean,
        "DATE" => ValueType::Date,
        "TIMESTAMP" | "TIMESTAMP_TZ" | "TIMESTAMP_LTZ" | "TIMESTAMP_NTZ" | "DATETIME" => {
            ValueType::Timestamp
        }
        "VARIANT" | "OBJECT" | "ARRAY" => ValueType::Json,
        "BINARY" | "VARBINARY" => ValueType::Binary,
        "TEXT" | "VARCHAR" | "STRING" | "CHAR" | "CHARACTER" | "NCHAR" | "NVARCHAR"
        | "NVARCHAR2" | "CHAR VARYING" | "NCHAR VARYING" | "TIME" => ValueType::String,
        _ => return None,
    })
}

/// The BigQuery column type for values of type `t`. Big numbers keep
/// smeltd's 38 digits and scale, which `NUMERIC` (scale 9) can't hold.
/// BigQuery doesn't enforce keys, so text and bytes need no bound.
const fn bigquery_type(t: ValueType) -> &'static str {
    match t {
        ValueType::Integer => "INT64",
        ValueType::Number => "FLOAT64",
        ValueType::BigNumber => "BIGNUMERIC(38, 10)",
        ValueType::Boolean => "BOOL",
        ValueType::Date => "DATE",
        ValueType::Timestamp => "TIMESTAMP",
        ValueType::Json => "JSON",
        ValueType::String => "STRING",
        ValueType::Binary => "BYTES",
    }
}

/// The smeltd type a BigQuery column of type `type_name` (as SQL or the
/// REST API names it) is read as, or `None` when it has none. `DATETIME`
/// (no zone) reads as a timestamp in UTC; `TIME`, `GEOGRAPHY` and
/// `INTERVAL` as text; arrays and records as JSON.
pub(crate) fn bigquery_value_type(type_name: &str) -> Option<ValueType> {
    let upper = type_name.trim().to_ascii_uppercase();
    let base = upper.split(['(', '<']).next().unwrap_or_default().trim();
    Some(match base {
        "INT64" | "INTEGER" | "INT" | "BIGINT" | "SMALLINT" | "TINYINT" | "BYTEINT" => {
            ValueType::Integer
        }
        "FLOAT64" | "FLOAT" => ValueType::Number,
        "NUMERIC" | "DECIMAL" | "BIGNUMERIC" | "BIGDECIMAL" => ValueType::BigNumber,
        "BOOL" | "BOOLEAN" => ValueType::Boolean,
        "DATE" => ValueType::Date,
        "TIMESTAMP" | "DATETIME" => ValueType::Timestamp,
        "JSON" | "ARRAY" | "STRUCT" | "RECORD" => ValueType::Json,
        "BYTES" => ValueType::Binary,
        "STRING" | "TIME" | "GEOGRAPHY" | "INTERVAL" => ValueType::String,
        _ => return None,
    })
}

/// The smeltd type a ClickHouse column of type `type_name` (as
/// `system.columns` or `DESCRIBE` name it) is read as, or `None` when it
/// has none. `Nullable(...)` and `LowCardinality(...)` are looked through.
/// Composite values (arrays, tuples, maps) read as JSON text; `String`
/// and `FixedString` as text (ClickHouse strings are customarily UTF-8).
pub(crate) fn clickhouse_value_type(type_name: &str) -> Option<ValueType> {
    let base = clickhouse_base(type_name);
    let head = base.split('(').next().unwrap_or_default().trim();
    Some(match head {
        "Int8" | "Int16" | "Int32" | "Int64" | "UInt8" | "UInt16" | "UInt32" | "UInt64" => {
            ValueType::Integer
        }
        "Float32" | "Float64" | "BFloat16" => ValueType::Number,
        "Decimal" | "Decimal32" | "Decimal64" | "Decimal128" | "Decimal256" | "Int128"
        | "UInt128" | "Int256" | "UInt256" => ValueType::BigNumber,
        "Bool" => ValueType::Boolean,
        "Date" | "Date32" => ValueType::Date,
        "DateTime" | "DateTime64" => ValueType::Timestamp,
        "JSON" | "Object" | "Array" | "Tuple" | "Map" | "Nested" => ValueType::Json,
        "String" | "FixedString" | "UUID" | "IPv4" | "IPv6" | "Enum8" | "Enum16" | "Time"
        | "Time64" => ValueType::String,
        _ => return None,
    })
}

/// `type_name` without the `Nullable(...)` and `LowCardinality(...)`
/// wrapped around it.
pub(crate) fn clickhouse_base(type_name: &str) -> &str {
    let mut t = type_name.trim();
    loop {
        let inner = ["Nullable(", "LowCardinality("]
            .iter()
            .find_map(|w| t.strip_prefix(w).and_then(|r| r.strip_suffix(')')));
        match inner {
            Some(i) => t = i.trim(),
            None => return t,
        }
    }
}
