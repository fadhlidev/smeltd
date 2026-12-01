//! The SQL each kind of database speaks: how names are quoted, how a query
//! is cut into pages, how a row is inserted or updated by key, which
//! column types hold which smeltd types, and the `CREATE TABLE` for a
//! schema.
//!
//! PostgreSQL, MySQL/MariaDB and SQLite statements are built with
//! sea-query; it has no SQL Server or ClickHouse backend, so those
//! dialects are written here (`MERGE`, `[name]` quoting, `OFFSET ...
//! FETCH`; `ENGINE = MergeTree`). Snowflake quotes and creates tables as
//! PostgreSQL does, and upserts with `MERGE`. BigQuery quotes with
//! backticks (escaped with `\\`), upserts with `MERGE` and declares keys
//! `NOT ENFORCED`.

#[cfg(test)]
mod tests;
pub(crate) mod types;

use sea_query::{
    Alias, ColumnDef, Expr, Index, IntoIden as _, MysqlQueryBuilder, OnConflict,
    PostgresQueryBuilder, Query, QuotedBuilder as _, SqliteQueryBuilder, Table,
};
use smeltd_core::ValueType;

use crate::connections::Driver;

/// A kind of SQL. MySQL and MariaDB share one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dialect {
    /// PostgreSQL.
    Postgres,
    /// MySQL and MariaDB.
    Mysql,
    /// SQLite.
    Sqlite,
    /// Microsoft SQL Server.
    Sqlserver,
    /// ClickHouse.
    Clickhouse,
    /// Snowflake.
    Snowflake,
    /// BigQuery (GoogleSQL).
    Bigquery,
}

impl From<Driver> for Dialect {
    /// The SQL a database of type `d` speaks.
    fn from(d: Driver) -> Self {
        match d {
            Driver::Postgres => Self::Postgres,
            Driver::Mysql | Driver::Mariadb => Self::Mysql,
            Driver::Sqlite => Self::Sqlite,
            Driver::Sqlserver => Self::Sqlserver,
            Driver::Clickhouse => Self::Clickhouse,
            Driver::Snowflake => Self::Snowflake,
            Driver::Bigquery => Self::Bigquery,
        }
    }
}

/// A column of a table to create.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnSpec<'a> {
    /// Column name, as written.
    pub name: &'a str,
    /// smeltd type of its values.
    pub value_type: ValueType,
    /// Whether it may hold null.
    pub nullable: bool,
}

impl Dialect {
    /// `name` as a quoted identifier, kept exactly as written: `"a"` for
    /// PostgreSQL, SQLite and Snowflake, `` `a` `` for MySQL and
    /// ClickHouse, `[a]` for SQL Server, with the closing quote doubled
    /// inside; `` `a` `` for BigQuery, with `\` and `` ` `` escaped by
    /// `\`.
    pub fn quote(self, name: &str) -> String {
        let iden = Alias::new(name).into_iden();
        let mut out = String::with_capacity(name.len() + 2);
        match self {
            Self::Postgres | Self::Snowflake => {
                PostgresQueryBuilder.prepare_iden(&iden, &mut out);
            }
            Self::Mysql | Self::Clickhouse => MysqlQueryBuilder.prepare_iden(&iden, &mut out),
            Self::Sqlite => SqliteQueryBuilder.prepare_iden(&iden, &mut out),
            Self::Sqlserver => {
                out.push('[');
                out.push_str(&name.replace(']', "]]"));
                out.push(']');
            }
            Self::Bigquery => {
                out.push('`');
                for ch in name.chars() {
                    if matches!(ch, '\\' | '`') {
                        out.push('\\');
                    }
                    out.push(ch);
                }
                out.push('`');
            }
        }
        out
    }

    /// `table` in `schema` (when given), quoted: `"s"."t"`.
    pub fn table(self, schema: Option<&str>, table: &str) -> String {
        match schema {
            Some(s) => format!("{}.{}", self.quote(s), self.quote(table)),
            None => self.quote(table),
        }
    }

    /// The `n`th statement parameter, counted from 1: `$n` for PostgreSQL,
    /// `@Pn` for SQL Server, the server parameter `{pn:String}` for
    /// ClickHouse (which converts it where it is used), `?` for the others.
    pub fn placeholder(self, n: usize) -> String {
        match self {
            Self::Postgres => format!("${n}"),
            Self::Sqlserver => format!("@P{n}"),
            Self::Clickhouse => format!("{{p{n}:String}}"),
            Self::Mysql | Self::Sqlite | Self::Snowflake | Self::Bigquery => "?".to_owned(),
        }
    }

    /// `sql` cut to `limit` rows after skipping `offset`. `sql` must order
    /// its rows (`ORDER BY`), or pages may overlap; SQL Server even refuses
    /// a page without one.
    pub fn paginate(self, sql: &str, limit: u64, offset: u64) -> String {
        let sql = sql.trim_end().trim_end_matches(';');
        match self {
            Self::Sqlserver => {
                format!("{sql} OFFSET {offset} ROWS FETCH NEXT {limit} ROWS ONLY")
            }
            _ => format!("{sql} LIMIT {limit} OFFSET {offset}"),
        }
    }

    /// Query reading the first `limit` rows of `table` (already quoted,
    /// see [`Self::table`]) in the order the database keeps them: for a
    /// quick look at a table, where any rows will do.
    pub fn select_first(self, table: &str, limit: u64) -> String {
        match self {
            Self::Sqlserver => format!("SELECT TOP ({limit}) * FROM {table}"),
            _ => format!("SELECT * FROM {table} LIMIT {limit}"),
        }
    }

    /// One-row statement inserting `columns` into `table` (already
    /// quoted, see [`Self::table`]), or updating the other columns of the
    /// row with the same `keys`. Values are parameters 1.. in `columns`
    /// order. When every column is a key, an existing row is left alone.
    ///
    /// # Panics
    /// When `keys` is empty or names a column not in `columns`: callers
    /// check both first. On ClickHouse, which has no one-row upsert:
    /// rows change by key there through staged tables.
    pub fn upsert(self, table: &str, columns: &[&str], keys: &[&str]) -> String {
        assert!(self != Self::Clickhouse, "ClickHouse has no one-row upsert");
        assert!(!keys.is_empty(), "upsert needs a key");
        assert!(
            keys.iter().all(|k| columns.contains(k)),
            "keys must be columns"
        );
        let rest: Vec<&str> = columns
            .iter()
            .copied()
            .filter(|c| !keys.contains(c))
            .collect();
        if matches!(self, Self::Sqlserver | Self::Snowflake | Self::Bigquery) {
            return self.merge(table, columns, keys, &rest);
        }
        let mut on = OnConflict::columns(keys.iter().map(|k| Alias::new(*k)));
        if rest.is_empty() {
            on.do_nothing();
        } else {
            on.update_columns(rest.iter().map(|c| Alias::new(*c)));
        }
        let mut q = Query::insert();
        q.into_table(Alias::new(RAW_TABLE))
            .columns(columns.iter().map(|c| Alias::new(*c)))
            .values_panic(columns.iter().map(|_| Expr::val(0_i64)))
            .on_conflict(on);
        let sql = match self {
            Self::Postgres => q.build(PostgresQueryBuilder).0,
            Self::Mysql => q.build(MysqlQueryBuilder).0,
            _ => q.build(SqliteQueryBuilder).0,
        };
        sql.replacen(&self.quote(RAW_TABLE), table, 1)
    }

    /// The upsert of SQL Server, Snowflake and BigQuery: one `MERGE` keyed
    /// on `keys`. SQL Server locks the key range; Snowflake and BigQuery
    /// name the values in a one-row `SELECT`.
    fn merge(self, table: &str, columns: &[&str], keys: &[&str], rest: &[&str]) -> String {
        let q = |c: &&str| self.quote(c);
        let list = |f: &dyn Fn(&&str) -> String, of: &[&str], sep: &str| {
            of.iter().map(f).collect::<Vec<_>>().join(sep)
        };
        let on = list(&|k| format!("t.{0} = s.{0}", q(k)), keys, " AND ");
        let mut sql = if matches!(self, Self::Snowflake | Self::Bigquery) {
            let values = columns
                .iter()
                .enumerate()
                .map(|(i, c)| format!("{} AS {}", self.placeholder(i + 1), q(c)))
                .collect::<Vec<_>>()
                .join(", ");
            format!("MERGE INTO {table} AS t USING (SELECT {values}) AS s ON {on}")
        } else {
            let params = (1..=columns.len())
                .map(|n| self.placeholder(n))
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "MERGE INTO {table} WITH (HOLDLOCK) AS t USING (VALUES ({params})) AS s ({}) ON {on}",
                list(&q, columns, ", ")
            )
        };
        if !rest.is_empty() {
            sql.push_str(" WHEN MATCHED THEN UPDATE SET ");
            sql.push_str(&list(&|c| format!("t.{0} = s.{0}", q(c)), rest, ", "));
        }
        sql.push_str(&format!(
            " WHEN NOT MATCHED THEN INSERT ({}) VALUES ({})",
            list(&q, columns, ", "),
            list(&|c| format!("s.{}", q(c)), columns, ", ")
        ));
        // SQL Server wants a `MERGE` ended by `;`.
        if self == Self::Sqlserver {
            sql.push(';');
        }
        sql
    }

    /// `CREATE TABLE` for `columns`, with `keys` as primary key when given.
    /// `table` is the unquoted name, `schema` its schema if any. Key
    /// columns get types the database can index (bounded text and bytes).
    /// ClickHouse tables are `MergeTree`s sorted by the keys (by nothing
    /// without keys); they don't refuse a second row with the same key,
    /// nor do BigQuery tables (their keys are `NOT ENFORCED`).
    pub fn create_table(
        self,
        schema: Option<&str>,
        table: &str,
        columns: &[ColumnSpec<'_>],
        keys: &[&str],
    ) -> String {
        let def = |c: &ColumnSpec<'_>| -> (String, String, bool) {
            let ty = self.column_type(c.value_type, keys.contains(&c.name));
            (c.name.to_owned(), ty, c.nullable && !keys.contains(&c.name))
        };
        if self == Self::Clickhouse {
            return self.create_merge_tree(schema, table, columns, keys);
        }
        if matches!(self, Self::Sqlserver | Self::Bigquery) {
            let mut parts: Vec<String> = columns
                .iter()
                .map(|c| {
                    let (n, ty, null) = def(c);
                    let null = match (null, self) {
                        // BigQuery columns are nullable unless told not to.
                        (true, Self::Bigquery) => "",
                        (true, _) => " NULL",
                        (false, _) => " NOT NULL",
                    };
                    format!("{} {ty}{null}", self.quote(&n))
                })
                .collect();
            if !keys.is_empty() {
                let k: Vec<String> = keys.iter().map(|k| self.quote(k)).collect();
                // BigQuery keeps keys as a hint only.
                let enforced = if self == Self::Bigquery {
                    " NOT ENFORCED"
                } else {
                    ""
                };
                parts.push(format!("PRIMARY KEY ({}){enforced}", k.join(", ")));
            }
            return format!(
                "CREATE TABLE {} ({})",
                self.table(schema, table),
                parts.join(", ")
            );
        }
        let mut t = Table::create();
        match schema {
            Some(s) => t.table((Alias::new(s), Alias::new(table))),
            None => t.table(Alias::new(table)),
        };
        for c in columns {
            let (n, ty, null) = def(c);
            let mut col = ColumnDef::new(Alias::new(n));
            col.custom(Alias::new(ty));
            if null {
                col.null();
            } else {
                col.not_null();
            }
            t.col(&mut col);
        }
        if !keys.is_empty() {
            let mut pk = Index::create();
            for k in keys {
                pk.col(Alias::new(*k));
            }
            t.primary_key(&mut pk);
        }
        match self {
            // Snowflake reads PostgreSQL's quoting and constraints.
            Self::Postgres | Self::Snowflake => t.build(PostgresQueryBuilder),
            Self::Mysql => t.build(MysqlQueryBuilder),
            _ => t.build(SqliteQueryBuilder),
        }
    }
}

impl Dialect {
    /// ClickHouse's `CREATE TABLE`: nullable columns are `Nullable(...)`,
    /// keys never are (a sorting key can't hold null).
    fn create_merge_tree(
        self,
        schema: Option<&str>,
        table: &str,
        columns: &[ColumnSpec<'_>],
        keys: &[&str],
    ) -> String {
        let parts: Vec<String> = columns
            .iter()
            .map(|c| {
                let key = keys.contains(&c.name);
                let ty = self.column_type(c.value_type, key);
                let ty = if c.nullable && !key {
                    format!("Nullable({ty})")
                } else {
                    ty
                };
                format!("{} {ty}", self.quote(c.name))
            })
            .collect();
        let order = if keys.is_empty() {
            "tuple()".to_owned()
        } else {
            let k: Vec<String> = keys.iter().map(|k| self.quote(k)).collect();
            format!("({})", k.join(", "))
        };
        format!(
            "CREATE TABLE {} ({}) ENGINE = MergeTree ORDER BY {order}",
            self.table(schema, table),
            parts.join(", ")
        )
    }
}

/// Stand-in table name sea-query statements are built with, replaced by
/// the caller's quoted table (which may carry a schema).
const RAW_TABLE: &str = "smeltd_table";
