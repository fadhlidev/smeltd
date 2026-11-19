//! The runner shared by the nodes that change rows by key (`upsert`,
//! `update`, `delete`).
//!
//! On PostgreSQL, records stream through one binary bulk copy into a
//! temporary stage table (columns typed like the target's, plus the order
//! they came in), and one `MERGE` then applies the whole run to the table,
//! inside one transaction. Records with the same key collapse to the last
//! one, as if applied one after another. Needs PostgreSQL 15 or later.
//! Other databases stage through insert statements (see `sql_write`).

use bytes::BytesMut;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use sqlx::postgres::PgConnection;
use sqlx::{AssertSqlSafe, Connection as _};

use super::copy::{failed, table_columns};
use super::feed::{Feed, Picks};
use super::fields::{FieldColumn, check_fields};
use super::{TableRef, close, quote};
use crate::connections::{ConnectionRef, Database, Pool};
use crate::nodes::db_source::{LoginKeys, Source, connect_failed, not_read};
use crate::nodes::sql_write;
use crate::pipeline::{Node, NodeFuture, NodeIo};

/// Name of the stage table (temporary, dropped at commit).
const STAGE: &str = "smeltd_stage";
/// Column of the stage table counting records in arrival order.
const SEQ: &str = "smeltd_seq";

/// What to do when a key matches no row.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Missing {
    /// Leave it: nothing to change for that record.
    #[default]
    Ignore,
    /// Fail the run; nothing is changed.
    Fail,
}

/// What a run does to the rows the keys match.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Action {
    /// Insert records whose key matches no row; update matched rows when
    /// `update` (else leave them).
    Upsert {
        /// Update rows that match.
        update: bool,
    },
    /// Update matched rows.
    Update(Missing),
    /// Delete matched rows.
    Delete(Missing),
}

/// The checked config of a keyed node.
pub(crate) struct Keyed {
    /// Where to connect.
    pub source: Source,
    /// Schema the table is in, as written; the connection's own when
    /// `None`.
    pub schema: Option<String>,
    /// The table changed, as written.
    pub table_name: String,
    /// The table changed, quoted for PostgreSQL.
    pub table: TableRef,
    /// Key fields and the columns they match.
    pub keys: Vec<FieldColumn>,
    /// Fields written besides the keys; every other incoming field when
    /// `None`. Unused by `Delete`.
    pub fields: Option<Vec<FieldColumn>>,
    /// What to do.
    pub action: Action,
}

impl Keyed {
    /// Checks the keys every keyed node takes: where to connect, the
    /// table, and the key and field lists (`fields` is `None` for
    /// `delete`).
    ///
    /// # Errors
    /// The first problem, pointed at its key.
    pub(crate) fn check(
        connection: Option<ConnectionRef>,
        login: LoginKeys<'_>,
        schema: Option<String>,
        table_name: String,
        keys: Vec<FieldColumn>,
        fields: Option<Vec<FieldColumn>>,
        action: Action,
    ) -> Result<Self, Diagnostic> {
        let source = Source::check(connection, login)?;
        let table = TableRef::check(schema.as_deref(), &table_name)?;
        check_keys(&keys, fields.as_deref())?;
        Ok(Self {
            source,
            schema,
            table_name,
            table,
            keys,
            fields,
            action,
        })
    }
}

/// Checks the `keys` list and the `fields` list (which can't write a key
/// column again).
///
/// # Errors
/// The first problem, pointed at it.
fn check_keys(keys: &[FieldColumn], fields: Option<&[FieldColumn]>) -> Result<(), Diagnostic> {
    if keys.is_empty() {
        return Err(
            Diagnostic::error("\"keys\" lists no field.").at_path(KeyPath::root().key("keys"))
        );
    }
    check_fields(keys, "keys", &[])?;
    if let Some(f) = fields {
        check_fields(f, "fields", keys)?;
    }
    Ok(())
}

/// Runnable keyed node.
pub(crate) struct KeyedWriter {
    /// Checked config.
    pub(crate) config: Keyed,
    /// Fields to write to the stage: keys first.
    pub(crate) picks: Picks,
}

impl KeyedWriter {
    /// A writer for a checked config.
    pub(crate) fn new(config: Keyed) -> Self {
        let mut listed = FieldColumn::picks(&config.keys, "keys", true);
        let rest = match (&config.action, &config.fields) {
            (Action::Delete(_), _) => false,
            (_, Some(f)) => {
                listed.extend(FieldColumn::picks(f, "fields", false));
                false
            }
            (_, None) => true,
        };
        Self {
            config,
            picks: Picks { listed, rest },
        }
    }

    /// Stages every incoming record, then applies them to the table, all
    /// inside the open transaction on `conn`.
    ///
    /// # Errors
    /// A field or column that doesn't bind, a rejected record without an
    /// error link, nothing to update, keys matching no row with
    /// `missing: fail`, or the database refusing a statement.
    async fn apply_all(&self, conn: &mut PgConnection, io: &mut NodeIo) -> Result<(), Diagnostic> {
        let c = &self.config;
        let columns = table_columns(conn, &c.table).await?;
        let mut feed = Feed::new(&self.picks, &c.table, columns);
        let mut buf = BytesMut::with_capacity(1 << 20);
        if !feed.start(io, &mut buf).await? {
            return Ok(());
        }
        let names = Names::new(feed.written(), c.keys.len());
        if matches!(c.action, Action::Update(_)) && names.rest.is_empty() {
            return Err(nothing_to_update());
        }
        // Named like the target, so a failed copy reads as a failed write.
        let stage = TableRef {
            name: c.table.name.clone(),
            sql: quote(STAGE),
        };
        let create = format!(
            "CREATE TEMPORARY TABLE {stage} ON COMMIT DROP AS SELECT {cols} FROM {table} WITH NO DATA; \
             ALTER TABLE {stage} ADD COLUMN {seq} bigint GENERATED ALWAYS AS IDENTITY",
            stage = stage.sql,
            cols = names.all.join(", "),
            table = c.table.sql,
            seq = quote(SEQ),
        );
        self.run(conn, create, "Writing to table").await?;
        feed.copy_into(conn, &stage, io, &mut buf).await?;
        if let Action::Update(Missing::Fail) | Action::Delete(Missing::Fail) = c.action {
            self.check_missing(conn, &names).await?;
        }
        self.run(conn, merge(c, &names), "Writing to table").await
    }

    /// Runs `sql` on `conn`; `what` names the step in a failure.
    ///
    /// # Errors
    /// The database refuses it.
    async fn run(
        &self,
        conn: &mut PgConnection,
        sql: String,
        what: &str,
    ) -> Result<(), Diagnostic> {
        sqlx::raw_sql(AssertSqlSafe(sql))
            .execute(&mut *conn)
            .await
            .map(drop)
            .map_err(|e| failed(&self.config.table, what, &e))
    }

    /// Fails when a staged key matches no row of the table.
    ///
    /// # Errors
    /// The count of such keys, or the database refusing the query.
    async fn check_missing(
        &self,
        conn: &mut PgConnection,
        names: &Names,
    ) -> Result<(), Diagnostic> {
        let c = &self.config;
        let sql = format!(
            "SELECT count(*) FROM (SELECT DISTINCT {keys} FROM {stage}) AS s \
             WHERE NOT EXISTS (SELECT 1 FROM {table} AS t WHERE {on})",
            keys = names.keys.join(", "),
            stage = quote(STAGE),
            table = c.table.sql,
            on = names.on(),
        );
        let missing: i64 = sqlx::query_scalar(AssertSqlSafe(sql))
            .fetch_one(&mut *conn)
            .await
            .map_err(|e| failed(&c.table, "Matching keys in table", &e))?;
        no_missing(missing, &c.table.name)
    }

    /// Stages and applies every incoming record on a `connection` to `db`.
    ///
    /// # Errors
    /// As [`Self::apply_all`], or no connection to be had.
    async fn apply_to(&self, db: &Database, io: &mut NodeIo) -> Result<(), Diagnostic> {
        let Pool::Postgres(pool) = &db.pool else {
            return sql_write::apply_keyed(&self.config, &self.picks, db, io).await;
        };
        let mut tx = pool.begin().await.map_err(|e| connect_failed(db, e))?;
        self.apply_all(&mut tx, io).await?;
        tx.commit()
            .await
            .map_err(|e| failed(&self.config.table, "Writing to table", &e))
    }
}

/// The failure of an `update` whose records carry only key fields.
pub(crate) fn nothing_to_update() -> Diagnostic {
    Diagnostic::error("There is nothing to update: the records carry only the key fields.")
        .at_path(KeyPath::root().key("fields"))
}

/// Fails when `missing` keys (counted by the database) match no row of
/// `table` (as written in messages).
///
/// # Errors
/// The count, pointed at `missing`, when not zero.
pub(crate) fn no_missing(missing: i64, table: &str) -> Result<(), Diagnostic> {
    if missing == 0 {
        return Ok(());
    }
    let noun = if missing == 1 {
        "key matches"
    } else {
        "keys match"
    };
    Err(Diagnostic::error(format!(
        "{missing} {noun} no row in table \"{table}\"; nothing was changed."
    ))
    .with_detail("Set \"missing: ignore\" to skip records without a row.")
    .at_path(KeyPath::root().key("missing")))
}

/// Quoted column names of a run.
struct Names {
    /// Every written column, keys first.
    all: Vec<String>,
    /// Key columns.
    keys: Vec<String>,
    /// Columns besides the keys.
    rest: Vec<String>,
}

impl Names {
    /// Names of `written` columns, the first `keys` of them keys.
    fn new(written: &[String], keys: usize) -> Self {
        let all: Vec<String> = written.iter().map(|n| quote(n)).collect();
        Self {
            keys: all[..keys].to_vec(),
            rest: all[keys..].to_vec(),
            all,
        }
    }

    /// The join of table `t` and source `s` on every key.
    fn on(&self) -> String {
        self.keys
            .iter()
            .map(|k| format!("t.{k} = s.{k}"))
            .collect::<Vec<_>>()
            .join(" AND ")
    }
}

/// The `MERGE` applying the stage to the table: one source row per key
/// (the last staged), then the clauses of the action.
fn merge(c: &Keyed, names: &Names) -> String {
    let keys = names.keys.join(", ");
    let source = format!(
        "(SELECT DISTINCT ON ({keys}) * FROM {stage} ORDER BY {keys}, {seq} DESC)",
        stage = quote(STAGE),
        seq = quote(SEQ),
    );
    let set = names
        .rest
        .iter()
        .map(|n| format!("{n} = s.{n}"))
        .collect::<Vec<_>>()
        .join(", ");
    let insert = format!(
        "WHEN NOT MATCHED THEN INSERT ({}) VALUES ({})",
        names.all.join(", "),
        names
            .all
            .iter()
            .map(|n| format!("s.{n}"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let clauses = match c.action {
        Action::Upsert { update: true } if !names.rest.is_empty() => {
            format!("WHEN MATCHED THEN UPDATE SET {set} {insert}")
        }
        Action::Upsert { .. } => insert,
        Action::Update(_) => format!("WHEN MATCHED THEN UPDATE SET {set}"),
        Action::Delete(_) => "WHEN MATCHED THEN DELETE".to_owned(),
    };
    format!(
        "MERGE INTO {} AS t USING {source} AS s ON {} {clauses}",
        c.table.sql,
        names.on()
    )
}

impl Node for KeyedWriter {
    /// Connects, applies every record in one transaction, commits, and
    /// closes the connection. Any failure leaves the table as it was.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            match &self.config.source {
                Source::Login(server) => {
                    let mut conn = server.connect().await?;
                    let done = async {
                        let fail =
                            |e: sqlx::Error| failed(&self.config.table, "Writing to table", &e);
                        let mut tx = conn.begin().await.map_err(fail)?;
                        self.apply_all(&mut tx, &mut io).await?;
                        tx.commit().await.map_err(fail)
                    }
                    .await;
                    close(conn).await;
                    done
                }
                Source::Connection(c) => {
                    let db = Database::open(c)?;
                    let done = self.apply_to(&db, &mut io).await;
                    db.close().await;
                    done
                }
                Source::Named(name) => Err(not_read(name)),
            }
        })
    }
}

#[cfg(test)]
mod tests;
