//! Running `execute_sql_script` on PostgreSQL: one connection, an optional
//! transaction around everything, and the SQL once or per record. Other
//! databases go through [`sql`].

use arrow_array::RecordBatch;
use smeltd_core::{Diagnostic, KeyPath};
use sqlx::postgres::{PgConnection, PgStatement};
use sqlx::{AssertSqlSafe, Executor as _, SqlSafeStr as _, Statement as _};

use super::batch::bind_all;
use super::params::{Params, bind, columns};
use super::wrap::{Wrapped, wrap};
use super::{Checked, sql};
use crate::connections::{Database, Pool};
use crate::nodes::db_source::{Source, connect_failed, not_read};
use crate::nodes::plan_cache::PlanCache;
use crate::nodes::postgres::plan::Plan;
use crate::nodes::postgres::{Kind, close};
use crate::pipeline::{Node, NodeFuture, NodeIo};

/// Runnable `execute_sql_script`.
pub(super) struct Script {
    /// Checked config.
    config: Checked,
}

/// How the SQL runs per record, worked out once.
struct Each {
    /// The SQL prepared with its parameters, when it has any.
    bound: Option<Prepared>,
    /// The call of the function that runs it for a whole batch, when the
    /// SQL could be made into one.
    call: Option<PgStatement>,
}

/// A statement prepared once, with its parameters.
struct Prepared {
    /// The statement.
    statement: PgStatement,
    /// Its parameters.
    params: Params,
    /// Plan per set of incoming fields.
    plans: PlanCache<Plan>,
}

impl Script {
    /// A script for a checked config.
    pub(super) fn new(config: Checked) -> Self {
        Self { config }
    }

    /// Runs everything on PostgreSQL connection `conn`, then closes it.
    ///
    /// # Errors
    /// As [`Self::run_all`].
    async fn run_on(&self, mut conn: PgConnection, io: &mut NodeIo) -> Result<(), Diagnostic> {
        let done = self.run_all(&mut conn, io).await;
        close(conn).await;
        done
    }

    /// Runs everything on `conn`: the script once, or the SQL per record.
    ///
    /// # Errors
    /// The database refusing a statement, a field that doesn't bind, or a
    /// rejection without an error link.
    async fn run_all(&self, conn: &mut PgConnection, io: &mut NodeIo) -> Result<(), Diagnostic> {
        let c = &self.config;
        let mut each = if c.each_record {
            Some(self.each(conn).await?)
        } else {
            None
        };
        if c.transaction {
            exec(conn, "BEGIN", None).await?;
        }
        if let Some(each) = &mut each {
            while let Some(batch) = io.input.recv().await {
                let sent = match &mut each.bound {
                    Some(p) => self.bound(conn, p, each.call.as_ref(), io, &batch).await?,
                    None => {
                        let rows = batch.num_rows();
                        if !self
                            .batched(conn, each.call.as_ref(), &[], &[], rows)
                            .await?
                        {
                            for row in 0..rows {
                                exec(conn, &c.sql, Some(row)).await?;
                            }
                        }
                        io.output.send(batch).await
                    }
                };
                if !sent {
                    break;
                }
            }
        } else {
            exec(conn, &c.sql, None).await?;
            while let Some(batch) = io.input.recv().await {
                if !io.output.send(batch).await {
                    break;
                }
            }
        }
        if c.transaction {
            exec(conn, "COMMIT", None).await?;
        }
        Ok(())
    }

    /// Works out how the SQL runs per record: prepared when it has
    /// parameters, and through a temporary function per batch when it can
    /// be made into one ([`wrap`]). Runs before any transaction starts,
    /// so a function the server refuses costs nothing.
    ///
    /// # Errors
    /// As [`Self::prepare`].
    async fn each(&self, conn: &mut PgConnection) -> Result<Each, Diagnostic> {
        let c = &self.config;
        let bound = if c.params.is_empty() {
            None
        } else {
            Some(self.prepare(conn).await?)
        };
        let types: Vec<(Kind, &str)> = bound.as_ref().map_or_else(Vec::new, |b| {
            let names = b.params.table.iter().map(|t| t.type_name.as_str());
            b.params.kinds.iter().copied().zip(names).collect()
        });
        let call = match wrap(&c.sql, &types) {
            Some(w) => function(conn, &w).await,
            None => None,
        };
        Ok(Each { bound, call })
    }

    /// Runs the SQL for the `rows` records of a batch in one call of the
    /// function `call`, binding `columns` (of `kinds`) as arrays. Returns
    /// false, with nothing of it kept, when there is no function or the
    /// call fails: the caller then runs the records one by one, so a
    /// failure names its record and keeps what ran before it exactly as
    /// it would have. In a transaction a savepoint undoes the call.
    ///
    /// # Errors
    /// A value that can't be bound (only on a bug), or the savepoint
    /// failing.
    async fn batched(
        &self,
        conn: &mut PgConnection,
        call: Option<&PgStatement>,
        columns: &[arrow_array::ArrayRef],
        kinds: &[Kind],
        rows: usize,
    ) -> Result<bool, Diagnostic> {
        let Some(call) = call else {
            return Ok(false);
        };
        if rows == 0 {
            return Ok(true);
        }
        let mut q = call.query();
        for (a, &kind) in columns.iter().zip(kinds) {
            q = bind_all(q, kind, a)?;
        }
        let q = q.bind(i32::try_from(rows).unwrap_or(i32::MAX));
        let tx = self.config.transaction;
        if tx {
            exec(conn, "SAVEPOINT smeltd_batch", None).await?;
        }
        let ran = q.execute(&mut *conn).await.is_ok();
        let end = if ran { "RELEASE" } else { "ROLLBACK TO" };
        if tx {
            exec(conn, &format!("{end} SAVEPOINT smeltd_batch"), None).await?;
        }
        Ok(ran)
    }

    /// Prepares the single statement and reads its parameters.
    ///
    /// # Errors
    /// The database refusing the statement, or parameters that don't fit
    /// `params`.
    async fn prepare(&self, conn: &mut PgConnection) -> Result<Prepared, Diagnostic> {
        let c = &self.config;
        let sql = AssertSqlSafe(c.sql.clone()).into_sql_str();
        let statement = conn.prepare(sql).await.map_err(|e| failed(&e, None))?;
        let params = columns(&statement, &c.params)?;
        Ok(Prepared {
            statement,
            params,
            plans: PlanCache::default(),
        })
    }

    /// Runs the prepared statement for every record of `batch` that binds
    /// (through the function `call` when there is one), rejects the
    /// others, and sends the batch's bound records on.
    ///
    /// # Errors
    /// As [`Self::run_all`].
    async fn bound(
        &self,
        conn: &mut PgConnection,
        p: &mut Prepared,
        call: Option<&PgStatement>,
        io: &mut NodeIo,
        batch: &RecordBatch,
    ) -> Result<bool, Diagnostic> {
        let Prepared {
            statement,
            params,
            plans,
        } = p;
        let plan = plans.get(batch.schema_ref(), |schema| {
            Plan::new(&params.picks, &params.table, "the SQL", schema)
        })?;
        let converted = plan.apply(batch)?;
        io.output.reject(batch, &converted.rejected).await?;
        let columns = converted.out.columns();
        let rows = converted.out.num_rows();
        if self
            .batched(conn, call, columns, &params.kinds, rows)
            .await?
        {
            return self.pass(io, converted.passed).await;
        }
        for row in 0..rows {
            let mut q = statement.query();
            for (a, &kind) in columns.iter().zip(params.kinds.iter()) {
                q = bind(q, kind, a, row)?;
            }
            q.execute(&mut *conn)
                .await
                .map_err(|e| failed(&e, Some(row)))?;
        }
        self.pass(io, converted.passed).await
    }

    /// Sends the records that ran on, unless there are none. Returns
    /// whether downstream still listens.
    async fn pass(&self, io: &mut NodeIo, passed: RecordBatch) -> Result<bool, Diagnostic> {
        if passed.num_rows() == 0 {
            return Ok(true);
        }
        Ok(io.output.send(passed).await)
    }
}

impl Node for Script {
    /// Connects, runs, and closes the connection. A failure inside the
    /// transaction leaves the database as it was: closing the connection
    /// without a commit rolls back.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            match &self.config.source {
                Source::Login(server) => {
                    let conn = server.connect().await?;
                    self.run_on(conn, &mut io).await
                }
                Source::Connection(c) => {
                    let db = Database::open(c)?;
                    let done = match &db.pool {
                        Pool::Postgres(pool) => match pool.acquire().await {
                            Ok(conn) => self.run_on(conn.detach(), &mut io).await,
                            Err(e) => Err(connect_failed(&db, e)),
                        },
                        _ => sql::run(&self.config, &db, &mut io).await,
                    };
                    db.close().await;
                    done
                }
                Source::Named(name) => Err(not_read(name)),
            }
        })
    }
}

/// Creates the function of `w` on `conn` and prepares its call, or `None`
/// when the server refuses either (the SQL then runs per record, where
/// the server says what is wrong with it).
async fn function(conn: &mut PgConnection, w: &Wrapped) -> Option<PgStatement> {
    exec(conn, &w.create, None).await.ok()?;
    let call = AssertSqlSafe(w.call.clone()).into_sql_str();
    conn.prepare(call).await.ok()
}

/// Runs `sql` (any number of statements) on `conn`; `row` is the record
/// of the batch it runs for, if any, for the message.
///
/// # Errors
/// The database refusing a statement.
async fn exec(conn: &mut PgConnection, sql: &str, row: Option<usize>) -> Result<(), Diagnostic> {
    sqlx::raw_sql(AssertSqlSafe(sql.to_owned()))
        .execute(&mut *conn)
        .await
        .map(drop)
        .map_err(|e| failed(&e, row))
}

/// Failure of the SQL (for record `row` of a batch, if any), pointed at
/// `sql`.
pub(super) fn failed(e: &dyn std::fmt::Display, row: Option<usize>) -> Diagnostic {
    let summary = match row {
        Some(r) => format!("Running the SQL for record {} of a batch failed.", r + 1),
        None => "Running the SQL failed.".to_owned(),
    };
    Diagnostic::error(summary)
        .with_detail(e.to_string())
        .at_path(KeyPath::root().key("sql"))
}
