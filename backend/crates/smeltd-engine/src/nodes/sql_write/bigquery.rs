//! Writing converted batches to BigQuery: rows go as text parameters into
//! `INSERT ... SELECT ... FROM (SELECT ?, ... UNION ALL SELECT ?, ...)`,
//! where the server casts every value to its column's type. A value the
//! type can't hold exactly (a decimal rounded, text or bytes too long)
//! fails the statement through `ERROR(...)` instead of being stored
//! changed.
//!
//! Every query is a job of its own, outside any transaction: each
//! statement is kept as it runs.

use arrow_schema::DataType;

use crate::connections::bigquery;
use crate::dialect::Dialect;

/// Digits after the point an unparameterized `NUMERIC` keeps.
const NUMERIC_SCALE: u64 = 9;

/// Digits after the point an unparameterized `BIGNUMERIC` keeps.
const BIGNUMERIC_SCALE: u64 = 38;

/// `text` as a BigQuery string literal, quotes and backslashes escaped.
pub(crate) fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// A column type split into its upper-case name and its numbers
/// (`NUMERIC(10, 2)` is `NUMERIC`, `[10, 2]`).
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

/// The expression turning text value `c` into a value of BigQuery type
/// `to`, and the condition (true when the value fits) it must pass, if
/// any; `from` is the incoming Arrow type. Values arrive as smeltd binds
/// them: whole numbers, decimals with their scale's digits after the
/// point, `true`/`false`, ISO dates and timestamps with their offset, hex
/// bytes, JSON text.
fn cast_to(c: &str, from: &DataType, to: &str) -> (String, Option<String>) {
    let (head, args) = parts(to);
    match head.as_str() {
        "NUMERIC" | "DECIMAL" | "BIGNUMERIC" | "BIGDECIMAL" => {
            let big = matches!(head.as_str(), "BIGNUMERIC" | "BIGDECIMAL");
            let ty = if big { "BIGNUMERIC" } else { "NUMERIC" };
            let default = if big { BIGNUMERIC_SCALE } else { NUMERIC_SCALE };
            let s = args
                .get(1)
                .copied()
                .unwrap_or(if args.is_empty() { default } else { 0 });
            let ty = match args.as_slice() {
                [] => ty.to_owned(),
                [p] => format!("{ty}({p})"),
                [p, s, ..] => format!("{ty}({p}, {s})"),
            };
            let finer = match from {
                DataType::Decimal128(_, i) => u64::try_from(*i).is_ok_and(|i| i > s),
                DataType::Float64 => true,
                _ => false,
            };
            let check = finer
                .then(|| format!("CAST({c} AS BIGNUMERIC) = ROUND(CAST({c} AS BIGNUMERIC), {s})"));
            (format!("CAST({{}} AS {ty})"), check)
        }
        "INT64" | "INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT" | "BYTEINT" => {
            ("CAST({} AS INT64)".to_owned(), None)
        }
        "FLOAT64" | "FLOAT" => ("CAST({} AS FLOAT64)".to_owned(), None),
        "BOOL" | "BOOLEAN" => ("CAST({} AS BOOL)".to_owned(), None),
        "DATE" => ("CAST({} AS DATE)".to_owned(), None),
        "TIME" => ("CAST({} AS TIME)".to_owned(), None),
        "DATETIME" => ("CAST({} AS DATETIME)".to_owned(), None),
        "TIMESTAMP" => ("CAST({} AS TIMESTAMP)".to_owned(), None),
        "BYTES" => {
            let check = args
                .first()
                .map(|n| format!("BYTE_LENGTH(FROM_HEX({c})) <= {n}"));
            ("FROM_HEX({})".to_owned(), check)
        }
        "JSON" => ("PARSE_JSON({})".to_owned(), None),
        _ => {
            let check = args.first().map(|n| format!("CHAR_LENGTH({c}) <= {n}"));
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
    /// `INSERT INTO ... SELECT ... FROM (SELECT `.
    head: String,
    /// The first row's values: each `?` named for the outer select.
    first: String,
    /// Each later row's values. Every `?` is cast to text, as the emulator
    /// otherwise guesses a later row's types from the values.
    row: String,
}

impl Insert {
    /// The insert into `columns` (names and BigQuery types) of `target`
    /// (quoted), from values of the Arrow types `inputs`. A value that
    /// fails its column's check fails the statement with a message naming
    /// the field and the type.
    pub(crate) fn new(target: &str, columns: &[(String, String)], inputs: &[DataType]) -> Self {
        let mut names = Vec::with_capacity(columns.len());
        let mut values = Vec::with_capacity(columns.len());
        let mut first = Vec::with_capacity(columns.len());
        for (i, ((name, to), from)) in columns.iter().zip(inputs).enumerate() {
            let c = format!("smeltd_v.c{}", i + 1);
            let (cast, check) = cast_to(&c, from, to);
            let value = match check {
                None => c,
                Some(ok) => {
                    let message = literal(&format!(
                        "A value of field \"{name}\" doesn't fit column type {}.",
                        to.trim()
                    ));
                    format!("IF({c} IS NULL OR {ok}, {c}, ERROR({message}))")
                }
            };
            names.push(Dialect::Bigquery.quote(name));
            values.push(cast.replace("{}", &value));
            first.push(format!("CAST(? AS STRING) AS c{}", i + 1));
        }
        Self {
            key: (
                target.to_owned(),
                columns.iter().map(|(n, _)| n.clone()).collect(),
                inputs.to_vec(),
            ),
            head: format!(
                "INSERT INTO {target} ({}) SELECT {} FROM (SELECT ",
                names.join(", "),
                values.join(", ")
            ),
            first: first.join(", "),
            row: vec!["CAST(? AS STRING)"; columns.len()].join(", "),
        }
    }

    /// The statement carrying `rows` rows.
    pub(crate) fn sql(&self, rows: usize) -> String {
        let row = &self.row;
        let mut sql = String::with_capacity(
            self.head.len() + self.first.len() + rows * (row.len() + 18) + 12,
        );
        sql.push_str(&self.head);
        sql.push_str(&self.first);
        for _ in 1..rows {
            sql.push_str(" UNION ALL SELECT ");
            sql.push_str(row);
        }
        sql.push_str(") AS smeltd_v");
        sql
    }
}

/// The words for a failed write: the message of a value that failed its
/// column's check (see [`Insert::new`]), or the server's own.
pub(crate) fn unfit(e: &bigquery::Error) -> String {
    if let bigquery::Error::Api { message, .. } = e
        && let Some(at) = message.find("A value of field ")
        && let Some(ty) = message[at..].find("doesn't fit column type ")
        && let Some(end) = message[at + ty..].find('.')
    {
        return message[at..=at + ty + end].to_owned();
    }
    e.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Quotes and backslashes escape.
    #[test]
    fn quotes_literals() {
        assert_eq!(literal(r"it's a\b"), r"'it\'s a\\b'");
        assert_eq!(literal(""), "''");
    }

    /// Type names split into name and numbers.
    #[test]
    fn splits_types() {
        assert_eq!(parts(" numeric(10, 2) "), ("NUMERIC".into(), vec![10, 2]));
        assert_eq!(parts("JSON"), ("JSON".into(), vec![]));
    }

    /// Casts by column type, with the checks that keep values exact.
    #[test]
    fn casts_by_type() {
        let dec = DataType::Decimal128(38, 10);
        let cast = |to: &str| cast_to("c", &DataType::Utf8, to);
        assert_eq!(
            cast_to("c", &dec, "NUMERIC(10, 2)"),
            (
                "CAST({} AS NUMERIC(10, 2))".into(),
                Some("CAST(c AS BIGNUMERIC) = ROUND(CAST(c AS BIGNUMERIC), 2)".into())
            )
        );
        assert_eq!(
            cast_to("c", &dec, "NUMERIC").1.as_deref(),
            Some("CAST(c AS BIGNUMERIC) = ROUND(CAST(c AS BIGNUMERIC), 9)")
        );
        assert_eq!(
            cast_to("c", &dec, "BIGNUMERIC"),
            ("CAST({} AS BIGNUMERIC)".into(), None)
        );
        assert_eq!(cast_to("c", &dec, "BIGNUMERIC(38, 12)").1, None);
        assert_eq!(
            cast_to("c", &dec, "NUMERIC(5)").1.as_deref(),
            Some("CAST(c AS BIGNUMERIC) = ROUND(CAST(c AS BIGNUMERIC), 0)")
        );
        assert_eq!(cast_to("c", &dec, "NUMERIC(5)").0, "CAST({} AS NUMERIC(5))");
        assert_eq!(
            cast_to("c", &DataType::Decimal128(38, -2), "NUMERIC").1,
            None
        );
        assert_eq!(cast_to("c", &DataType::Int64, "NUMERIC(10, 2)").1, None);
        assert!(cast_to("c", &DataType::Float64, "NUMERIC").1.is_some());
        assert_eq!(cast("INT64"), ("CAST({} AS INT64)".into(), None));
        assert_eq!(cast("FLOAT64").0, "CAST({} AS FLOAT64)");
        assert_eq!(cast("BOOL").0, "CAST({} AS BOOL)");
        assert_eq!(cast("DATE").0, "CAST({} AS DATE)");
        assert_eq!(cast("TIME").0, "CAST({} AS TIME)");
        assert_eq!(cast("DATETIME").0, "CAST({} AS DATETIME)");
        assert_eq!(cast("TIMESTAMP").0, "CAST({} AS TIMESTAMP)");
        assert_eq!(cast("BYTES"), ("FROM_HEX({})".into(), None));
        assert_eq!(
            cast("BYTES(4)").1.as_deref(),
            Some("BYTE_LENGTH(FROM_HEX(c)) <= 4")
        );
        assert_eq!(cast("JSON").0, "PARSE_JSON({})");
        assert_eq!(cast("STRING"), ("{}".into(), None));
        assert_eq!(cast("STRING(3)").1.as_deref(), Some("CHAR_LENGTH(c) <= 3"));
    }

    /// The statement names, casts and checks every column, one `?` per
    /// value, rows joined by `UNION ALL`.
    #[test]
    fn builds_insert() {
        let cols = vec![
            ("id".to_owned(), "INT64".to_owned()),
            ("n's".to_owned(), "STRING(2)".to_owned()),
        ];
        let types = vec![DataType::Int64, DataType::Utf8];
        let insert = Insert::new("`t`", &cols, &types);
        assert_eq!(
            insert.key,
            ("`t`".into(), vec!["id".into(), "n's".into()], types)
        );
        assert_eq!(
            insert.sql(2),
            "INSERT INTO `t` (`id`, `n's`) SELECT CAST(smeltd_v.c1 AS INT64), \
             IF(smeltd_v.c2 IS NULL OR CHAR_LENGTH(smeltd_v.c2) <= 2, smeltd_v.c2, \
             ERROR('A value of field \"n\\'s\" doesn\\'t fit column type STRING(2).')) \
             FROM (SELECT CAST(? AS STRING) AS c1, CAST(? AS STRING) AS c2 \
             UNION ALL SELECT CAST(? AS STRING), CAST(? AS STRING)) AS smeltd_v"
        );
        assert!(insert.sql(1).ends_with("AS c2) AS smeltd_v"));
    }

    /// The error of a value that failed its check reads as the check's
    /// message; others as the server's.
    #[test]
    fn words_failures() {
        let api = |status: u16, reason: &str, message: &str| bigquery::Error::Api {
            status,
            reason: reason.into(),
            message: message.into(),
        };
        let e = api(
            400,
            "invalidQuery",
            "Error: A value of field \"a.b\" doesn't fit column type STRING(2).; error in ERROR",
        );
        assert_eq!(
            unfit(&e),
            "A value of field \"a.b\" doesn't fit column type STRING(2)."
        );
        let other = api(400, "invalidQuery", "Bad int64 value: x");
        assert_eq!(unfit(&other), other.to_string());
    }
}
