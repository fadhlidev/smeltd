//! The statements changing rows by key on MySQL, MariaDB, SQLite and SQL
//! Server.
//!
//! Every record of a run goes into a temporary stage table with its
//! arrival number; the last record of each key is then copied into a
//! second temporary table, and that one is applied to the table: an update
//! joined on the keys, an insert of the keys the table lacks, or a delete.
//! Records sharing a key so count once, the last winning, as if applied in
//! order. Each statement names a temporary table once: MySQL can't open
//! one twice in a statement.

use crate::dialect::Dialect;
use crate::nodes::postgres::keyed::Action;

/// Column of the stage table counting records in arrival order.
pub(crate) const SEQ: &str = "smeltd_seq";

/// Name of the temporary table `name`: a `#` makes it one on SQL Server.
pub(crate) fn temp_name(dialect: Dialect, name: &str) -> String {
    match dialect {
        Dialect::Sqlserver => format!("#{name}"),
        _ => name.to_owned(),
    }
}

/// Drops temporary table `name` (quoted) if it is there.
pub(crate) fn drop_temp(dialect: Dialect, name: &str) -> String {
    match dialect {
        Dialect::Mysql => format!("DROP TEMPORARY TABLE IF EXISTS {name}"),
        Dialect::Sqlite => format!("DROP TABLE IF EXISTS temp.{name}"),
        Dialect::Sqlserver | Dialect::Postgres => format!("DROP TABLE IF EXISTS {name}"),
    }
}

/// The type a `CAST` makes a 64-bit integer with.
pub(crate) const fn int_type(dialect: Dialect) -> &'static str {
    match dialect {
        Dialect::Mysql => "SIGNED",
        Dialect::Sqlite => "INTEGER",
        Dialect::Sqlserver | Dialect::Postgres => "BIGINT",
    }
}

/// An empty temporary table `name` (quoted) with the `columns` (quoted)
/// of `table` (quoted), typed like the table's, without keys or identity
/// (the `UNION` drops SQL Server's identity property), plus `extra`
/// (`, <expr> AS <name>`). No `ALTER TABLE` after: MySQL commits the
/// transaction on one.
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
    /// Written columns, quoted, keys first.
    all: Vec<String>,
    /// How many of `all` are keys.
    keys: usize,
}

impl Statements {
    /// Statements changing `table` (quoted) through its `columns`, the
    /// first `keys` of them the keys.
    pub(crate) fn new(dialect: Dialect, table: &str, columns: &[String], keys: usize) -> Self {
        Self {
            dialect,
            table: table.to_owned(),
            stage: dialect.quote(&temp_name(dialect, "smeltd_stage")),
            last: dialect.quote(&temp_name(dialect, "smeltd_last")),
            all: columns.iter().map(|c| dialect.quote(c)).collect(),
            keys,
        }
    }

    /// Written columns besides the keys.
    pub(crate) fn rest(&self) -> &[String] {
        &self.all[self.keys..]
    }

    /// The match of table `t` and source `s` on every key.
    fn on(&self) -> String {
        self.all[..self.keys]
            .iter()
            .map(|k| format!("t.{k} = s.{k}"))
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
    /// gets the arrival number column too.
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
        format!(
            "INSERT INTO {last} ({cols}) SELECT {cols} FROM (SELECT {cols}, ROW_NUMBER() OVER \
             (PARTITION BY {keys} ORDER BY {seq} DESC) AS smeltd_rn FROM {stage}) AS x \
             WHERE smeltd_rn = 1",
            last = self.last,
            keys = self.all[..self.keys].join(", "),
            seq = self.dialect.quote(SEQ),
            stage = self.stage,
        )
    }

    /// Counts the kept keys matching no row of the table.
    pub(crate) fn missing(&self) -> String {
        format!(
            "SELECT COUNT(*) FROM {} AS s WHERE NOT EXISTS (SELECT 1 FROM {} AS t WHERE {})",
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
            Dialect::Sqlite | Dialect::Postgres => {
                format!("UPDATE {t} AS t SET {} FROM {s} AS s WHERE {on}", set(""))
            }
        }
    }

    /// Inserts the kept records whose key the table lacks.
    fn insert_new(&self) -> String {
        let source: Vec<String> = self.all.iter().map(|c| format!("s.{c}")).collect();
        format!(
            "INSERT INTO {t} ({cols}) SELECT {source} FROM {s} AS s \
             WHERE NOT EXISTS (SELECT 1 FROM {t} AS t WHERE {on})",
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
