//! Writing converted batches to Snowflake: rows go as text bindings into
//! `INSERT ... SELECT ... FROM VALUES (?, ...), ...`, where the server
//! casts every value to its column's type. A value the type can't hold
//! exactly (a decimal or time rounded, text cut) fails the statement
//! instead of being stored changed.
//!
//! The SQL API runs one statement per request, outside any transaction:
//! each statement is kept as it runs.

use arrow_schema::DataType;

use crate::connections::snowflake;
use crate::dialect::Dialect;

/// The longest text a Snowflake text column holds; a column this long
/// needs no length check.
const MAX_TEXT: u64 = 16_777_216;

/// `text` as a Snowflake string literal, quotes doubled and backslashes
/// escaped.
pub(crate) fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "''"))
}

/// A column type split into its upper-case name and its numbers
/// (`NUMBER(10,2)` is `NUMBER`, `[10, 2]`).
fn parts(type_name: &str) -> (String, Vec<u64>) {
    let upper = type_name.trim().to_ascii_uppercase();
    let (head, args) = upper.split_once('(').unwrap_or((&upper, ""));
    let args = args
        .trim_end_matches(')')
        .split(',')
        .filter_map(|a| a.trim().parse().ok())
        .collect();
    (head.trim().to_owned(), args)
}

/// The expression turning text value `c` into a value of Snowflake type
/// `to`, and the condition (true when the value fits) it must pass, if
/// any; `from` is the incoming Arrow type. Values arrive as smeltd writes
/// them: whole numbers, decimals with their scale's digits after the
/// point, `true`/`false`, ISO dates and timestamps with their offset, hex
/// bytes, JSON text.
fn cast_to(c: &str, from: &DataType, to: &str) -> (String, Option<String>) {
    let (head, args) = parts(to);
    let arg = |i: usize, default: u64| args.get(i).copied().unwrap_or(default);
    match head.as_str() {
        "NUMBER" | "DECIMAL" | "NUMERIC" => {
            let (p, s) = (arg(0, 38), arg(1, 0));
            let ty = format!("NUMBER({p}, {s})");
            let check = match from {
                DataType::Decimal128(_, i) if u64::try_from(*i).is_ok_and(|i| i > s) => {
                    Some(format!("{c}::{ty} = {c}::NUMBER(38, {i})"))
                }
                DataType::Float64 => Some(format!("{c}::{ty}::FLOAT = {c}::FLOAT")),
                _ => None,
            };
            (format!("{{}}::{ty}"), check)
        }
        "INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT" | "BYTEINT" => {
            ("{}::NUMBER(38, 0)".to_owned(), None)
        }
        "FLOAT" | "FLOAT4" | "FLOAT8" | "DOUBLE" | "DOUBLE PRECISION" | "REAL" => {
            ("{}::FLOAT".to_owned(), None)
        }
        "BOOLEAN" => ("{}::BOOLEAN".to_owned(), None),
        "DATE" => ("{}::DATE".to_owned(), None),
        "TIME" => {
            let p = arg(0, 9);
            let check = (p < 9).then(|| format!("{c}::TIME(9) = {c}::TIME({p})"));
            (format!("{{}}::TIME({p})"), check)
        }
        "TIMESTAMP_TZ" => {
            let p = arg(0, 9);
            let check = (p < 6).then(|| format!("{c}::TIMESTAMP_TZ(9) = {c}::TIMESTAMP_TZ({p})"));
            (format!("{{}}::TIMESTAMP_TZ({p})"), check)
        }
        "TIMESTAMP_LTZ" => {
            let p = arg(0, 9);
            let check = (p < 6).then(|| {
                format!(
                    "{c}::TIMESTAMP_TZ::TIMESTAMP_LTZ(9) = {c}::TIMESTAMP_TZ::TIMESTAMP_LTZ({p})"
                )
            });
            (format!("{{}}::TIMESTAMP_TZ::TIMESTAMP_LTZ({p})"), check)
        }
        "TIMESTAMP" | "TIMESTAMP_NTZ" | "DATETIME" => {
            let p = arg(0, 9);
            let check = (p < 6).then(|| {
                format!(
                    "{c}::TIMESTAMP_TZ::TIMESTAMP_NTZ(9) = {c}::TIMESTAMP_TZ::TIMESTAMP_NTZ({p})"
                )
            });
            (format!("{{}}::TIMESTAMP_TZ::TIMESTAMP_NTZ({p})"), check)
        }
        "BINARY" | "VARBINARY" => ("TO_BINARY({}, 'HEX')".to_owned(), None),
        "VARIANT" => ("PARSE_JSON({})".to_owned(), None),
        "OBJECT" => ("PARSE_JSON({})::OBJECT".to_owned(), None),
        "ARRAY" => ("PARSE_JSON({})::ARRAY".to_owned(), None),
        _ => {
            let n = arg(0, MAX_TEXT);
            let check = (n < MAX_TEXT).then(|| format!("LENGTH({c}) <= {n}"));
            ("{}".to_owned(), check)
        }
    }
}

/// An insert made once per target and columns: the part before the rows,
/// and how many values each row carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Insert {
    /// Quoted target, column names and incoming types it was made for.
    pub key: (String, Vec<String>, Vec<DataType>),
    /// `INSERT INTO ... SELECT ... FROM VALUES `.
    head: String,
    /// Values per row.
    width: usize,
}

impl Insert {
    /// The insert into `columns` (names and Snowflake types) of `target`
    /// (quoted), from values of the Arrow types `inputs`. A value that fails its column's check fails the statement
    /// with a message naming the field and the type: the message is cast
    /// to a number, which it isn't.
    pub(crate) fn new(target: &str, columns: &[(String, String)], inputs: &[DataType]) -> Self {
        let mut names = Vec::with_capacity(columns.len());
        let mut values = Vec::with_capacity(columns.len());
        for (i, ((name, to), from)) in columns.iter().zip(inputs).enumerate() {
            let c = format!("column{}", i + 1);
            let (cast, check) = cast_to(&c, from, to);
            let value = match check {
                None => c,
                Some(ok) => {
                    let message = literal(&format!(
                        "A value of field \"{name}\" doesn't fit column type {}.",
                        to.trim()
                    ));
                    format!(
                        "IFF({c} IS NULL OR {ok}, {c}, ({message} || LEFT({c}, 0))::NUMBER::TEXT)"
                    )
                }
            };
            names.push(Dialect::Snowflake.quote(name));
            values.push(cast.replace("{}", &value));
        }
        Self {
            key: (
                target.to_owned(),
                columns.iter().map(|(n, _)| n.clone()).collect(),
                inputs.to_vec(),
            ),
            head: format!(
                "INSERT INTO {target} ({}) SELECT {} FROM VALUES ",
                names.join(", "),
                values.join(", ")
            ),
            width: columns.len(),
        }
    }

    /// The statement carrying `rows` rows.
    pub(crate) fn sql(&self, rows: usize) -> String {
        let mut row = String::with_capacity(self.width * 3 + 2);
        row.push('(');
        for i in 0..self.width {
            if i > 0 {
                row.push_str(", ");
            }
            row.push('?');
        }
        row.push(')');
        let mut sql = String::with_capacity(self.head.len() + rows * (row.len() + 2));
        sql.push_str(&self.head);
        for i in 0..rows {
            if i > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&row);
        }
        sql
    }
}

/// Whether `e` says the table named doesn't exist.
pub(crate) fn missing(e: &snowflake::Error) -> bool {
    matches!(e, snowflake::Error::Sql { code, .. } if code == "002003")
}

/// The words for a failed write: the message of a value that failed its
/// column's check (see [`Insert::new`]), or the server's own.
pub(crate) fn unfit(e: &snowflake::Error) -> String {
    if let snowflake::Error::Sql { code, message, .. } = e
        && code == "100035"
        && let Some((_, rest)) = message.split_once("'A value of field ")
        && let Some((said, _)) = rest.rsplit_once("' to ")
    {
        return format!("A value of field {said}");
    }
    e.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Quotes double, backslashes escape.
    #[test]
    fn quotes_literals() {
        assert_eq!(literal(r"it's a\b"), r"'it''s a\\b'");
        assert_eq!(literal(""), "''");
    }

    /// Type names split into name and numbers.
    #[test]
    fn splits_types() {
        assert_eq!(parts(" number(10, 2) "), ("NUMBER".into(), vec![10, 2]));
        assert_eq!(parts("VARIANT"), ("VARIANT".into(), vec![]));
    }

    /// Casts by column type, with the checks that keep values exact.
    #[test]
    fn casts_by_type() {
        let dec = DataType::Decimal128(38, 10);
        let cast = |to: &str| cast_to("c", &DataType::Utf8, to);
        assert_eq!(
            cast_to("c", &dec, "NUMBER(10,2)"),
            (
                "{}::NUMBER(10, 2)".into(),
                Some("c::NUMBER(10, 2) = c::NUMBER(38, 10)".into())
            )
        );
        assert_eq!(cast_to("c", &dec, "NUMBER(38,12)").1, None);
        assert_eq!(
            cast_to("c", &DataType::Decimal128(38, -2), "NUMBER").1,
            None
        );
        assert_eq!(cast_to("c", &DataType::Int64, "NUMBER(10,2)").1, None);
        assert_eq!(
            cast_to("c", &DataType::Float64, "NUMBER(10,2)")
                .1
                .as_deref(),
            Some("c::NUMBER(10, 2)::FLOAT = c::FLOAT")
        );
        assert_eq!(cast("NUMBER").0, "{}::NUMBER(38, 0)");
        assert_eq!(cast("int"), ("{}::NUMBER(38, 0)".into(), None));
        assert_eq!(cast("DOUBLE").0, "{}::FLOAT");
        assert_eq!(cast("BOOLEAN").0, "{}::BOOLEAN");
        assert_eq!(cast("DATE").0, "{}::DATE");
        assert_eq!(cast("TIME(9)"), ("{}::TIME(9)".into(), None));
        assert_eq!(
            cast("TIME(3)").1.as_deref(),
            Some("c::TIME(9) = c::TIME(3)")
        );
        assert_eq!(
            cast("TIMESTAMP_TZ(6)"),
            ("{}::TIMESTAMP_TZ(6)".into(), None)
        );
        assert!(cast("TIMESTAMP_TZ(3)").1.is_some());
        assert_eq!(
            cast("TIMESTAMP_LTZ(9)").0,
            "{}::TIMESTAMP_TZ::TIMESTAMP_LTZ(9)"
        );
        assert!(cast("TIMESTAMP_LTZ(0)").1.is_some());
        assert_eq!(
            cast("TIMESTAMP_NTZ(0)"),
            (
                "{}::TIMESTAMP_TZ::TIMESTAMP_NTZ(0)".into(),
                Some(
                    "c::TIMESTAMP_TZ::TIMESTAMP_NTZ(9) = c::TIMESTAMP_TZ::TIMESTAMP_NTZ(0)".into()
                )
            )
        );
        assert_eq!(cast("TIMESTAMP").0, "{}::TIMESTAMP_TZ::TIMESTAMP_NTZ(9)");
        assert_eq!(cast("BINARY(8)").0, "TO_BINARY({}, 'HEX')");
        assert_eq!(cast("VARIANT").0, "PARSE_JSON({})");
        assert_eq!(cast("OBJECT").0, "PARSE_JSON({})::OBJECT");
        assert_eq!(cast("ARRAY").0, "PARSE_JSON({})::ARRAY");
        assert_eq!(cast("TEXT"), ("{}".into(), None));
        assert_eq!(cast("VARCHAR(16777216)").1, None);
        assert_eq!(cast("VARCHAR(3)").1.as_deref(), Some("LENGTH(c) <= 3"));
    }

    /// The statement names, casts and checks every column, one `?` per
    /// value.
    #[test]
    fn builds_insert() {
        let cols = vec![
            ("id".to_owned(), "NUMBER(38,0)".to_owned()),
            ("n's".to_owned(), "VARCHAR(2)".to_owned()),
        ];
        let types = vec![DataType::Int64, DataType::Utf8];
        let insert = Insert::new("\"t\"", &cols, &types);
        assert_eq!(
            insert.key,
            ("\"t\"".into(), vec!["id".into(), "n's".into()], types)
        );
        assert_eq!(
            insert.sql(2),
            "INSERT INTO \"t\" (\"id\", \"n's\") SELECT column1::NUMBER(38, 0), \
             IFF(column2 IS NULL OR LENGTH(column2) <= 2, column2, ('A value of field \
             \"n''s\" doesn''t fit column type VARCHAR(2).' || LEFT(column2, 0))\
             ::NUMBER::TEXT) FROM VALUES (?, ?), (?, ?)"
        );
        assert!(insert.sql(1).ends_with("VALUES (?, ?)"));
        assert_eq!(
            Insert::new("t", &[], &[]).sql(1),
            "INSERT INTO t () SELECT  FROM VALUES ()"
        );
    }

    /// The error of a value that failed its check reads as the check's
    /// message; others as the server's.
    #[test]
    fn words_failures() {
        let sql = |code: &str, message: &str| snowflake::Error::Sql {
            code: code.into(),
            sql_state: "22007".into(),
            message: message.into(),
        };
        let e = sql(
            "100035",
            "100035 (22007): Conversion Error: Could not convert string 'A value of field \
             \"i\" doesn't fit column type NUMBER(5,0).' to INT64",
        );
        assert_eq!(
            unfit(&e),
            "A value of field \"i\" doesn't fit column type NUMBER(5,0)."
        );
        let other = sql("100035", "Could not cast value 1234567 to DECIMAL(5,0)");
        assert_eq!(unfit(&other), other.to_string());
        assert_eq!(unfit(&sql("002003", "x")), sql("002003", "x").to_string());
        assert!(missing(&sql("002003", "x")));
        assert!(!missing(&other));
    }
}
