//! The statements changing rows by key on MySQL, MariaDB, SQLite, SQL
//! Server, ClickHouse, Snowflake and BigQuery.
//!
//! Every record of a run goes into a temporary stage table with its
//! arrival number; the last record of each key is then copied into a
//! second temporary table, and that one is applied to the table: an update
//! joined on the keys, an insert of the keys the table lacks, or a delete.
//! Records sharing a key so count once, the last winning, as if applied in
//! order. Each statement names a temporary table once: MySQL can't open
//! one twice in a statement.
//!
//! ClickHouse has no joined `UPDATE` or `DELETE`: the last records go into
//! a `Join` table keyed by the keys as one text (`toString(tuple(...))`),
//! and mutations read the new values from it with `joinGet`. Its temporary
//! tables are plain tables of the connection's database with a unique
//! name: `joinGet` can't see session tables.
//!
//! Snowflake's SQL API opens a session per statement, so its temporary
//! tables are transient tables of the connection's schema with a unique
//! name, dropped when the run ends.
//!
//! BigQuery has no session either: its temporary tables are plain tables
//! of the connection's dataset with a unique name, dropped when the run
//! ends. It updates and deletes through `MERGE`, and names the changed
//! table and the source `smeltd_t` and `smeltd_s`: a column named `t` or
//! `s` would otherwise shadow the alias in a correlated subquery.

use super::conn::Table;
use crate::dialect::Dialect;
use crate::nodes::postgres::keyed::Action;

/// Column of the stage table counting records in arrival order.
pub(crate) const SEQ: &str = "smeltd_seq";

/// Name of the temporary table `name`: a `#` makes it one on SQL Server;
/// ClickHouse's, Snowflake's and BigQuery's are plain tables, so a unique
/// suffix keeps runs apart.
pub(crate) fn temp_name(dialect: Dialect, name: &str) -> String {
    match dialect {
        Dialect::Sqlserver => format!("#{name}"),
        Dialect::Clickhouse | Dialect::Snowflake | Dialect::Bigquery => {
            format!("{name}_{}", uuid::Uuid::now_v7().simple())
        }
        _ => name.to_owned(),
    }
}

/// Empties temporary table `name` (quoted): ClickHouse's `Memory` tables
/// take no `DELETE`, and BigQuery's needs a `WHERE`.
pub(crate) fn empty_temp(dialect: Dialect, name: &str) -> String {
    match dialect {
        Dialect::Clickhouse | Dialect::Bigquery => format!("TRUNCATE TABLE {name}"),
        _ => format!("DELETE FROM {name}"),
    }
}

/// `text` as a SQL string literal, quotes and backslashes escaped.
pub(crate) fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// Drops temporary table `name` (quoted) if it is there.
pub(crate) fn drop_temp(dialect: Dialect, name: &str) -> String {
    match dialect {
        Dialect::Mysql => format!("DROP TEMPORARY TABLE IF EXISTS {name}"),
        Dialect::Sqlite => format!("DROP TABLE IF EXISTS temp.{name}"),
        Dialect::Sqlserver
        | Dialect::Postgres
        | Dialect::Clickhouse
        | Dialect::Snowflake
        | Dialect::Bigquery => format!("DROP TABLE IF EXISTS {name}"),
    }
}

/// The type a `CAST` makes a 64-bit integer with.
pub(crate) const fn int_type(dialect: Dialect) -> &'static str {
    match dialect {
        Dialect::Mysql => "SIGNED",
        Dialect::Sqlite => "INTEGER",
        Dialect::Sqlserver | Dialect::Postgres => "BIGINT",
        Dialect::Clickhouse => "Int64",
        Dialect::Snowflake => "NUMBER(38, 0)",
        Dialect::Bigquery => "INT64",
    }
}

/// An empty temporary table `name` (quoted) with the `columns` (quoted)
/// of `table` (quoted), typed like the table's, without keys or identity
/// (the `UNION` drops SQL Server's identity property), plus `extra`
/// (`, <expr> AS <name>`). No `ALTER TABLE` after: MySQL commits the
/// transaction on one. ClickHouse keeps it in memory; Snowflake's is
/// transient (no fail-safe storage); BigQuery's is a plain table.
pub(crate) fn empty_copy(
    dialect: Dialect,
    table: &str,
    columns: &[String],
    name: &str,
    extra: &str,
) -> String {
    let (t, cols) = (table, columns.join(", "));
    match dialect {
        Dialect::Mysql => {
            format!("CREATE TEMPORARY TABLE {name} AS SELECT {cols}{extra} FROM {t} WHERE 1 = 0")
        }
        Dialect::Sqlite => {
            format!("CREATE TEMP TABLE {name} AS SELECT {cols}{extra} FROM {t} WHERE 0")
        }
        Dialect::Sqlserver => format!(
            "SELECT {cols}{extra} INTO {name} FROM {t} WHERE 1 = 0 \
             UNION ALL SELECT {cols}{extra} FROM {t} WHERE 1 = 0"
        ),
        Dialect::Postgres => {
            format!("CREATE TEMPORARY TABLE {name} AS SELECT {cols}{extra} FROM {t} WITH NO DATA")
        }
        Dialect::Clickhouse => {
            format!("CREATE TABLE {name} ENGINE = Memory AS SELECT {cols}{extra} FROM {t} LIMIT 0")
        }
        Dialect::Snowflake => {
            format!("CREATE TRANSIENT TABLE {name} AS SELECT {cols}{extra} FROM {t} WHERE 1 = 0")
        }
        Dialect::Bigquery => {
            format!("CREATE TABLE {name} AS SELECT {cols}{extra} FROM {t} WHERE FALSE")
        }
    }
}

/// The statements of one run, for one set of written columns.
pub(crate) struct Statements {
    /// SQL spoken.
    dialect: Dialect,
    /// The changed table, quoted.
    table: String,
    /// Every staged record, quoted.
    stage: String,
    /// The last staged record of each key, quoted.
    last: String,
    /// `last` as the text literal `joinGet` names it by (`'db.name'`).
    last_ref: String,
    /// Written columns, quoted, keys first.
    all: Vec<String>,
    /// Written columns as text literals, for `joinGet`.
    names: Vec<String>,
    /// How many of `all` are keys.
    keys: usize,
}

impl Statements {
    /// Statements changing `table` (quoted) through its `columns`, the
    /// first `keys` of them the keys, staging in temporary tables `stage`
    /// and `last`.
    pub(crate) fn new(
        dialect: Dialect,
        table: &str,
        columns: &[String],
        keys: usize,
        stage: &Table,
        last: &Table,
    ) -> Self {
        let quoted = |t: &Table| dialect.table(t.schema.as_deref(), &t.name);
        let last_ref = match &last.schema {
            Some(s) => format!("{s}.{}", last.name),
            None => last.name.clone(),
        };
        Self {
            dialect,
            table: table.to_owned(),
            stage: quoted(stage),
            last: quoted(last),
            last_ref: literal(&last_ref),
            all: columns.iter().map(|c| dialect.quote(c)).collect(),
            names: columns.iter().map(|c| literal(c)).collect(),
            keys,
        }
    }

    /// ClickHouse's text of the keys of a row: one value to join on.
    fn key_text(&self) -> String {
        format!("toString(tuple({}))", self.all[..self.keys].join(", "))
    }

    /// Written columns besides the keys.
    pub(crate) fn rest(&self) -> &[String] {
        &self.all[self.keys..]
    }

    /// The aliases of the changed table and of the source: BigQuery's
    /// can't be a column's name (see the module doc).
    const fn aliases(&self) -> (&'static str, &'static str) {
        match self.dialect {
            Dialect::Bigquery => ("smeltd_t", "smeltd_s"),
            _ => ("t", "s"),
        }
    }

    /// The match of the changed table and the source on every key.
    fn on(&self) -> String {
        let (t, s) = self.aliases();
        self.all[..self.keys]
            .iter()
            .map(|k| format!("{t}.{k} = {s}.{k}"))
            .collect::<Vec<_>>()
            .join(" AND ")
    }

    /// Drops the temporary tables: a pooled connection keeps them from an
    /// earlier run until then.
    pub(crate) fn drop_temps(&self) -> Vec<String> {
        [&self.stage, &self.last]
            .into_iter()
            .map(|s| drop_temp(self.dialect, s))
            .collect()
    }

    /// Makes both temporary tables, dropping old ones first; the stage
    /// gets the arrival number column too. ClickHouse makes the second one
    /// in [`Self::keep_last`].
    pub(crate) fn create_temps(&self) -> Vec<String> {
        let seq = format!(
            ", CAST(0 AS {}) AS {}",
            int_type(self.dialect),
            self.dialect.quote(SEQ)
        );
        let mut out = self.drop_temps();
        out.push(empty_copy(
            self.dialect,
            &self.table,
            &self.all,
            &self.stage,
            &seq,
        ));
        if self.dialect == Dialect::Clickhouse {
            return out;
        }
        out.push(empty_copy(
            self.dialect,
            &self.table,
            &self.all,
            &self.last,
            "",
        ));
        out
    }

    /// Copies the last staged record of each key into the second table.
    pub(crate) fn keep_last(&self) -> String {
        let cols = self.all.join(", ");
        let last = format!(
            "SELECT {cols} FROM (SELECT {cols}, ROW_NUMBER() OVER \
             (PARTITION BY {keys} ORDER BY {seq} DESC) AS smeltd_rn FROM {stage}) AS x \
             WHERE smeltd_rn = 1",
            keys = self.all[..self.keys].join(", "),
            seq = self.dialect.quote(SEQ),
            stage = self.stage,
        );
        if self.dialect == Dialect::Clickhouse {
            return format!(
                "CREATE TABLE {} ENGINE = Join(ANY, LEFT, smeltd_key) SETTINGS persistent = 0 \
                 AS SELECT {} AS smeltd_key, {cols} FROM ({last}) AS l",
                self.last,
                self.key_text(),
            );
        }
        format!("INSERT INTO {} ({cols}) {last}", self.last)
    }

    /// ClickHouse's filter of the rows whose keys are kept.
    fn kept(&self) -> String {
        format!(
            "{} IN (SELECT smeltd_key FROM {})",
            self.key_text(),
            self.last
        )
    }

    /// ClickHouse's filter of the kept keys the table lacks.
    fn new_keys(&self) -> String {
        format!(
            "smeltd_key NOT IN (SELECT {} FROM {})",
            self.key_text(),
            self.table
        )
    }

    /// Counts the kept keys matching no row of the table.
    pub(crate) fn missing(&self) -> String {
        if self.dialect == Dialect::Clickhouse {
            return format!(
                "SELECT toInt64(count()) FROM {} WHERE {}",
                self.last,
                self.new_keys()
            );
        }
        let (t, s) = self.aliases();
        format!(
            "SELECT COUNT(*) FROM {} AS {s} WHERE NOT EXISTS (SELECT 1 FROM {} AS {t} WHERE {})",
            self.last,
            self.table,
            self.on()
        )
    }

    /// Updates the rows the kept keys match.
    fn update(&self) -> String {
        let (s, t, on) = (&self.last, &self.table, self.on());
        let set = |prefix: &str| {
            self.rest()
                .iter()
                .map(|c| format!("{prefix}{c} = s.{c}"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        match self.dialect {
            Dialect::Mysql => format!("UPDATE {t} AS t JOIN {s} AS s ON {on} SET {}", set("t.")),
            Dialect::Sqlserver => {
                format!(
                    "UPDATE t SET {} FROM {t} AS t JOIN {s} AS s ON {on}",
                    set("t.")
                )
            }
            Dialect::Sqlite | Dialect::Postgres | Dialect::Snowflake => {
                format!("UPDATE {t} AS t SET {} FROM {s} AS s WHERE {on}", set(""))
            }
            Dialect::Bigquery => {
                let set: Vec<String> = self
                    .rest()
                    .iter()
                    .map(|c| format!("{c} = smeltd_s.{c}"))
                    .collect();
                format!(
                    "MERGE {t} AS smeltd_t USING {s} AS smeltd_s ON {on} \
                     WHEN MATCHED THEN UPDATE SET {}",
                    set.join(", ")
                )
            }
            Dialect::Clickhouse => {
                let key = self.key_text();
                let set: Vec<String> = self
                    .rest()
                    .iter()
                    .zip(&self.names[self.keys..])
                    .map(|(c, n)| format!("{c} = joinGet({}, {n}, {key})", self.last_ref))
                    .collect();
                format!(
                    "ALTER TABLE {t} UPDATE {} WHERE {} SETTINGS mutations_sync = 2",
                    set.join(", "),
                    self.kept()
                )
            }
        }
    }

    /// Inserts the kept records whose key the table lacks.
    fn insert_new(&self) -> String {
        if self.dialect == Dialect::Clickhouse {
            let cols = self.all.join(", ");
            return format!(
                "INSERT INTO {} ({cols}) SELECT {cols} FROM {} WHERE {}",
                self.table,
                self.last,
                self.new_keys()
            );
        }
        let (ta, sa) = self.aliases();
        let source: Vec<String> = self.all.iter().map(|c| format!("{sa}.{c}")).collect();
        format!(
            "INSERT INTO {t} ({cols}) SELECT {source} FROM {s} AS {sa} \
             WHERE NOT EXISTS (SELECT 1 FROM {t} AS {ta} WHERE {on})",
            t = self.table,
            cols = self.all.join(", "),
            source = source.join(", "),
            s = self.last,
            on = self.on(),
        )
    }

    /// Deletes the rows the kept keys match.
    fn delete(&self) -> String {
        let (s, t, on) = (&self.last, &self.table, self.on());
        match self.dialect {
            Dialect::Mysql | Dialect::Sqlserver => {
                format!("DELETE t FROM {t} AS t JOIN {s} AS s ON {on}")
            }
            Dialect::Sqlite | Dialect::Postgres => {
                format!("DELETE FROM {t} AS t WHERE EXISTS (SELECT 1 FROM {s} AS s WHERE {on})")
            }
            Dialect::Snowflake => format!("DELETE FROM {t} AS t USING {s} AS s WHERE {on}"),
            Dialect::Bigquery => format!(
                "MERGE {t} AS smeltd_t USING {s} AS smeltd_s ON {on} WHEN MATCHED THEN DELETE"
            ),
            Dialect::Clickhouse => format!(
                "ALTER TABLE {t} DELETE WHERE {} SETTINGS mutations_sync = 2",
                self.kept()
            ),
        }
    }

    /// The statements applying the kept records to the table for `action`.
    pub(crate) fn apply(&self, action: Action) -> Vec<String> {
        match action {
            Action::Upsert { update: true } if !self.rest().is_empty() => {
                vec![self.update(), self.insert_new()]
            }
            Action::Upsert { .. } => vec![self.insert_new()],
            Action::Update(_) => vec![self.update()],
            Action::Delete(_) => vec![self.delete()],
        }
    }
}
