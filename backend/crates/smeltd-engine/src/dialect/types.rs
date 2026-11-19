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
            (
                _,
                "FLOAT" | "DOUBLE" | "REAL" | "FLOAT4" | "FLOAT8" | "DOUBLE PRECISION" | "MONEY"
                | "SMALLMONEY",
            ) => ValueType::Number,
            (_, "DECIMAL" | "NUMERIC") => ValueType::BigNumber,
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
