//! Turning the single statement `execute_sql_script` runs per record on
//! PostgreSQL into a temporary function that runs it for every record of
//! a batch: one round-trip per batch instead of one per record.
//!
//! The function takes one array per parameter plus the record count, and
//! loops over the records in order, running the statement as written with
//! `$n` replaced by the record's element cast back to the parameter's
//! type. Being plain PL/pgSQL, each run sees what the earlier ones did,
//! exactly as separate statements would.

use std::fmt::Write as _;

use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};

use crate::connections::offset;
use crate::nodes::postgres::Kind;

/// Name of the temporary function.
const FUNCTION: &str = "pg_temp.smeltd_each_record";

/// The SQL that creates the function, and the call that runs it.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Wrapped {
    /// `CREATE OR REPLACE FUNCTION ...`.
    pub create: String,
    /// `SELECT pg_temp.smeltd_each_record($1, ..., $n)`: the parameters'
    /// arrays, then the record count.
    pub call: String,
}

/// `sql` wrapped for parameters of `params` (kind and type name as the
/// driver reports it, `$1` first), or `None` when it can't be: more than
/// one statement, a statement other than `INSERT`, `UPDATE`, `DELETE`,
/// `MERGE` or `SELECT` (whose rows are dropped, as per record), a
/// `RETURNING` (its rows have nowhere to go in a function), a `SELECT
/// ... INTO`, a name the function itself uses (`found`, `smeltd_i`), or a
/// `$n` without a parameter.
pub(super) fn wrap(sql: &str, params: &[(Kind, &str)]) -> Option<Wrapped> {
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql)
        .tokenize_with_location()
        .ok()?;
    let (mut body, mut last, mut end, mut first) = (String::new(), 0, sql.len(), true);
    let mut select = false;
    for t in tokens {
        let at = || offset(sql, t.span.start);
        match &t.token {
            Token::Whitespace(_) | Token::EOF => continue,
            _ if end < sql.len() => return None,
            Token::SemiColon if !first => end = at(),
            Token::Word(w) if first => {
                select = w.keyword == Keyword::SELECT;
                let start = at();
                body.push_str(&sql[last..start]);
                body.push_str(match w.keyword {
                    Keyword::SELECT => "PERFORM",
                    Keyword::INSERT | Keyword::UPDATE | Keyword::DELETE | Keyword::MERGE => {
                        &w.value
                    }
                    _ => return None,
                });
                last = start + w.value.len();
            }
            Token::Word(w) if w.quote_style.is_none() && w.keyword == Keyword::RETURNING => {
                return None;
            }
            // `SELECT ... INTO` fills variables in a function, and these
            // names are its variables there, not columns.
            Token::Word(w)
                if (select && w.quote_style.is_none() && w.keyword == Keyword::INTO)
                    || ["found", "smeltd_i"]
                        .iter()
                        .any(|v| w.value.eq_ignore_ascii_case(v)) =>
            {
                return None;
            }
            Token::Placeholder(p) if !first => {
                let n: usize = p.strip_prefix('$')?.parse().ok()?;
                let (_, name) = params.get(n.checked_sub(1)?)?;
                let start = at();
                body.push_str(&sql[last..start]);
                let _ = write!(body, "(${n}[smeltd_i])::{}", cast(name));
                last = start + p.len();
            }
            _ if first => return None,
            _ => {}
        }
        first = false;
    }
    if first {
        return None;
    }
    body.push_str(&sql[last..end]);
    let mut tag = "smeltd".to_owned();
    while body.contains(&format!("${tag}$")) {
        tag.push('_');
    }
    let count = params.len() + 1;
    let mut args: Vec<&str> = params.iter().map(|(k, _)| carrier(*k)).collect();
    args.push("int4");
    let marks: Vec<String> = (1..=count).map(|i| format!("${i}")).collect();
    Some(Wrapped {
        create: format!(
            "CREATE OR REPLACE FUNCTION {FUNCTION}({}) RETURNS void LANGUAGE plpgsql AS \
             ${tag}$\nBEGIN\nFOR smeltd_i IN 1..${count} LOOP\n{body}\n;\nEND LOOP;\nEND\n${tag}$",
            args.join(", ")
        ),
        call: format!("SELECT {FUNCTION}({})", marks.join(", ")),
    })
}

/// The array type a parameter of `kind` travels in. Text carries the
/// kinds whose values are sent as text (JSON, numeric) and is cast back
/// in the body.
pub(super) fn carrier(kind: Kind) -> &'static str {
    match kind {
        Kind::Int2 => "int2[]",
        Kind::Int4 => "int4[]",
        Kind::Int8 => "int8[]",
        Kind::Float4 => "float4[]",
        Kind::Float8 => "float8[]",
        Kind::Bool => "bool[]",
        Kind::Text | Kind::Json | Kind::Numeric => "text[]",
        Kind::Uuid => "uuid[]",
        Kind::Date => "date[]",
        Kind::Timestamp => "timestamp[]",
        Kind::TimestampTz => "timestamptz[]",
        Kind::Bytes => "bytea[]",
    }
}

/// The SQL name of a parameter type as the driver reports it (`INT4`):
/// lowercased, except the blank-padded `CHAR`, which in SQL would mean
/// `char(1)`.
fn cast(name: &str) -> String {
    match name {
        "CHAR" => "bpchar".to_owned(),
        n => n.to_lowercase(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The body `wrap` gives `sql`, from the created function.
    fn body(sql: &str, params: &[(Kind, &str)]) -> Option<String> {
        let w = wrap(sql, params)?;
        let start = w.create.find("LOOP\n")? + 5;
        let end = w.create.find("\n;\nEND LOOP")?;
        Some(w.create[start..end].to_owned())
    }

    /// Parameters become the record's element cast to their type; the
    /// function takes their arrays and the count; the call passes all.
    #[test]
    fn wraps_parameters() {
        let p = [
            (Kind::Int8, "INT8"),
            (Kind::Json, "JSONB"),
            (Kind::Text, "CHAR"),
        ];
        let w = wrap("UPDATE t SET j = $2, c = $3 WHERE id = $1;", &p).expect("wraps");
        assert_eq!(
            w.create,
            "CREATE OR REPLACE FUNCTION pg_temp.smeltd_each_record(int8[], text[], text[], int4) \
             RETURNS void LANGUAGE plpgsql AS $smeltd$\nBEGIN\nFOR smeltd_i IN 1..$4 LOOP\n\
             UPDATE t SET j = ($2[smeltd_i])::jsonb, c = ($3[smeltd_i])::bpchar \
             WHERE id = ($1[smeltd_i])::int8\n;\nEND LOOP;\nEND\n$smeltd$"
        );
        assert_eq!(w.call, "SELECT pg_temp.smeltd_each_record($1, $2, $3, $4)");
        let none = wrap("delete from t", &[]).expect("no params");
        assert_eq!(none.call, "SELECT pg_temp.smeltd_each_record($1)");
        assert!(none.create.contains("int4) RETURNS"));
    }

    /// `SELECT` becomes `PERFORM`; strings, quoted names, comments and
    /// trailing blanks stay as written.
    #[test]
    fn keeps_the_rest() {
        let p = [(Kind::Text, "TEXT")];
        assert_eq!(
            body(" -- note\nselect f($1, '$1', \"$1\") -- end", &p).as_deref(),
            Some(" -- note\nPERFORM f(($1[smeltd_i])::text, '$1', \"$1\") -- end")
        );
        assert_eq!(
            body("INSERT INTO t VALUES ('é', $1) ; -- done\n", &p).as_deref(),
            Some("INSERT INTO t VALUES ('é', ($1[smeltd_i])::text) ")
        );
        assert_eq!(
            body("MERGE INTO t USING s ON true WHEN MATCHED THEN DELETE", &[]).as_deref(),
            Some("MERGE INTO t USING s ON true WHEN MATCHED THEN DELETE")
        );
    }

    /// The dollar quote around the body never appears in it.
    #[test]
    fn picks_a_free_quote() {
        let w = wrap("INSERT INTO t SELECT $smeltd$a$smeltd$", &[]).expect("wraps");
        assert!(w.create.contains("AS $smeltd_$\n") && w.create.ends_with("\n$smeltd_$"));
    }

    /// What a function can't run the same way stays per record.
    #[test]
    fn refuses_the_rest() {
        let p = [(Kind::Int4, "INT4")];
        for sql in [
            "UPDATE t SET n = 1; UPDATE t SET n = 2",
            "INSERT INTO t VALUES ($1) RETURNING n",
            "WITH x AS (SELECT 1) SELECT * FROM x",
            "VACUUM t",
            "CALL p($1)",
            "SELECT $2",
            "SELECT $0",
            "SELECT 'open",
            "  -- nothing\n ;",
            "",
            "(SELECT 1)",
            "SELECT n INTO copy FROM t",
            "UPDATE t SET n = 1 WHERE found",
            "UPDATE t SET \"Smeltd_I\" = 1",
        ] {
            assert_eq!(wrap(sql, &p), None, "{sql}");
        }
        assert!(wrap("UPDATE t SET \"returning\" = $1", &p).is_some());
        assert!(wrap("INSERT INTO t SELECT $1", &p).is_some());
    }

    /// Every kind travels in an array type PostgreSQL has.
    #[test]
    fn carriers() {
        assert_eq!(carrier(Kind::Numeric), "text[]");
        assert_eq!(carrier(Kind::TimestampTz), "timestamptz[]");
        assert_eq!(carrier(Kind::Bytes), "bytea[]");
        assert_eq!(carrier(Kind::Uuid), "uuid[]");
        assert_eq!(cast("VARCHAR"), "varchar");
    }
}
