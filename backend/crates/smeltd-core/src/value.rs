//! Record-level data model: logical types, values, field metadata and schemas.
//!
//! These types travel with every batch on a pipeline link, so they stay small,
//! serialisable and free of I/O.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// Logical data type of a field. It drives conversion, formatting and validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ValueType {
    /// UTF-8 text.
    String,
    /// 64-bit signed integer.
    Integer,
    /// 64-bit floating point.
    Number,
    /// Arbitrary-precision decimal (money, exact arithmetic).
    BigNumber,
    /// `true` / `false`.
    Boolean,
    /// Calendar date without time.
    Date,
    /// Point in time with timezone.
    Timestamp,
    /// Raw bytes.
    Binary,
    /// Nested JSON document.
    Json,
}

/// A single field value. `Null` is a valid value for every [`ValueType`].
///
/// Serialised untagged so YAML/JSON stay natural (`3`, `"a"`, `null`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Value {
    /// Absent value.
    Null,
    /// Boolean value.
    Boolean(bool),
    /// Integer value.
    Integer(i64),
    /// Floating point value.
    Number(f64),
    /// Text value.
    String(String),
}

/// Metadata for one field: name, type and optional size hints for writers and DDL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Field {
    /// Field name, unique within a [`Schema`].
    pub name: String,
    /// Logical type. Serialised as `type` because that is what users write.
    #[serde(rename = "type")]
    pub ty: ValueType,
    /// Max length for strings, or total digits for numbers, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub length: Option<u32>,
    /// Digits after the decimal point, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub precision: Option<u32>,
}

/// Ordered list of fields flowing through a link. Order matters because records
/// are positional: a field's index is its column in every record.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Schema {
    /// Fields in record order.
    pub fields: Vec<Field>,
}

impl Schema {
    /// Returns the position of the field called `name`. Nodes resolve a column
    /// once at init time instead of searching by name for every record.
    /// Names are case-sensitive; if a name appears twice, the first match wins.
    pub fn index_of(&self, name: &str) -> Option<usize> {
        self.fields.iter().position(|f| f.name == name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Builds a field without size hints, to keep tests short.
    fn field(name: &str, ty: ValueType) -> Field {
        Field {
            name: name.into(),
            ty,
            length: None,
            precision: None,
        }
    }

    /// Finds existing fields by position and returns `None` for unknown names.
    #[test]
    fn index_of_finds_fields_by_name() {
        let schema = Schema {
            fields: vec![
                field("id", ValueType::Integer),
                field("name", ValueType::String),
            ],
        };
        assert_eq!(schema.index_of("id"), Some(0));
        assert_eq!(schema.index_of("name"), Some(1));
        assert_eq!(schema.index_of("missing"), None);
        assert_eq!(schema.index_of(""), None);
    }

    /// An empty schema never matches.
    #[test]
    fn index_of_on_empty_schema() {
        assert_eq!(Schema::default().index_of("x"), None);
    }

    /// Names are case-sensitive and the first duplicate wins.
    #[test]
    fn index_of_is_case_sensitive_and_first_match() {
        let schema = Schema {
            fields: vec![
                field("A", ValueType::String),
                field("a", ValueType::String),
                field("a", ValueType::Integer),
            ],
        };
        assert_eq!(schema.index_of("a"), Some(1));
        assert_eq!(schema.index_of("A"), Some(0));
    }

    /// Value types use snake_case on the wire (`big_number`, not `BigNumber`).
    #[test]
    fn value_type_serialises_snake_case() {
        let json = serde_json::to_string(&ValueType::BigNumber).expect("serialise");
        assert_eq!(json, "\"big_number\"");
        let back: ValueType = serde_json::from_str("\"timestamp\"").expect("deserialise");
        assert_eq!(back, ValueType::Timestamp);
        assert!(serde_json::from_str::<ValueType>("\"BigNumber\"").is_err());
    }

    /// Untagged values map to plain JSON scalars and back.
    #[test]
    fn value_round_trips_as_plain_scalars() {
        let cases = [
            (Value::Null, "null"),
            (Value::Boolean(true), "true"),
            (Value::Integer(-7), "-7"),
            (Value::Number(1.5), "1.5"),
            (Value::String("héllo".into()), "\"héllo\""),
        ];
        for (value, json) in cases {
            assert_eq!(serde_json::to_string(&value).expect("serialise"), json);
            let back: Value = serde_json::from_str(json).expect("deserialise");
            assert_eq!(back, value);
        }
    }

    /// Integers that overflow `i64` fall back to `Number` instead of failing.
    #[test]
    fn huge_integers_become_numbers() {
        let back: Value = serde_json::from_str("18446744073709551615").expect("deserialise");
        assert!(matches!(back, Value::Number(_)));
    }

    /// `ty` is written as `type`, and missing size hints are left out.
    #[test]
    fn field_uses_type_key_and_skips_empty_hints() {
        let json = serde_json::to_value(field("id", ValueType::Integer)).expect("serialise");
        assert_eq!(json, serde_json::json!({ "name": "id", "type": "integer" }));

        let with_hints: Field =
            serde_json::from_str(r#"{"name":"amt","type":"big_number","length":18,"precision":2}"#)
                .expect("deserialise");
        assert_eq!(with_hints.length, Some(18));
        assert_eq!(with_hints.precision, Some(2));
    }
}
