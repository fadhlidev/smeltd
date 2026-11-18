//! Running `table_output`: one transaction, an optional truncate, and one
//! binary bulk copy fed batch by batch.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::BytesMut;
use pgpq::ArrowToPostgresBinaryEncoder;
use pgpq::encoders::{EncoderBuilder, StringEncoderBuilder};
use pgpq::pg_schema::PostgresType;
use smeltd_core::{Diagnostic, KeyPath};
use sqlx::postgres::PgConnection;
use sqlx::{AssertSqlSafe, Column as _, Connection as _, Executor as _, SqlSafeStr as _};
use sqlx::{Statement as _, TypeInfo as _};

use super::Checked;
use super::plan::{Plan, TableColumn};
use crate::nodes::plan_cache::PlanCache;
use crate::nodes::postgres::{close, quote};
use crate::pipeline::{Node, NodeFuture, NodeIo};

/// Runnable `table_output`.
pub(super) struct Writer {
    /// Checked config.
    config: Checked,
}

/// A plan with the encoder for the batches it makes.
struct Bound {
    /// Field-to-column binding.
    plan: Plan,
    /// Encoder of `plan.schema` batches into copy rows.
    encoder: ArrowToPostgresBinaryEncoder,
}

impl Writer {
    /// A writer for a checked config.
    pub(super) fn new(config: Checked) -> Self {
        Self { config }
    }

    /// Failure of a statement on the table, pointed at `table`.
    fn failed(&self, what: &str, e: &sqlx::Error) -> Diagnostic {
        Diagnostic::error(format!("{what} \"{}\" failed.", self.config.table_name))
            .with_detail(e.to_string())
            .at_path(KeyPath::root().key("table"))
    }

    /// The columns of the table, read without reading any row.
    ///
    /// # Errors
    /// The table doesn't exist or can't be read.
    async fn columns(&self, conn: &mut PgConnection) -> Result<Vec<TableColumn>, Diagnostic> {
        let sql = AssertSqlSafe(format!("SELECT * FROM {}", self.config.table_sql)).into_sql_str();
        let statement = conn
            .prepare(sql)
            .await
            .map_err(|e| self.failed("Reading the columns of table", &e))?;
        Ok(statement
            .columns()
            .iter()
            .map(|c| TableColumn {
                name: c.name().to_owned(),
                type_name: c.type_info().name().to_owned(),
            })
            .collect())
    }

    /// Writes every incoming batch inside the open transaction on `conn`,
    /// sending written records on and rejected ones down the error link.
    /// The copy starts with the first record to write, so a run with
    /// nothing to write never touches the table (beyond `truncate`).
    ///
    /// # Errors
    /// A field or column that doesn't bind, a rejected record without an
    /// error link, or the database refusing the copy. A copy left
    /// unfinished is cancelled when dropped.
    async fn write_all(&self, conn: &mut PgConnection, io: &mut NodeIo) -> Result<(), Diagnostic> {
        let c = &self.config;
        if c.truncate {
            let sql = AssertSqlSafe(format!("TRUNCATE {}", c.table_sql));
            sqlx::raw_sql(sql)
                .execute(&mut *conn)
                .await
                .map_err(|e| self.failed("Emptying table", &e))?;
        }
        let mut feed = Feed {
            config: c,
            table: self.columns(conn).await?,
            plans: PlanCache::default(),
            columns: None,
            forward: true,
        };
        let mut buf = BytesMut::with_capacity(1 << 20);
        header(&mut buf);
        if !feed.next(io, &mut buf).await? {
            return Ok(());
        }
        let list: Vec<String> = feed.columns.iter().flatten().map(|n| quote(n)).collect();
        let sql = format!(
            "COPY {} ({}) FROM STDIN WITH (FORMAT binary)",
            c.table_sql,
            list.join(", ")
        );
        let sent = |e: sqlx::Error| self.failed("Writing to table", &e);
        let mut writer = conn.copy_in_raw(&sql).await.map_err(sent)?;
        loop {
            writer.send(&buf[..]).await.map_err(sent)?;
            buf.clear();
            if !feed.next(io, &mut buf).await? {
                break;
            }
        }
        // The trailer: a row with -1 fields.
        writer.send(&[0xff_u8, 0xff][..]).await.map_err(sent)?;
        writer.finish().await.map_err(sent)?;
        Ok(())
    }
}

/// The incoming side of a run: batches in, converted and encoded copy
/// rows out.
struct Feed<'a> {
    /// Checked config.
    config: &'a Checked,
    /// Columns of the table.
    table: Vec<TableColumn>,
    /// Plan per set of incoming fields.
    plans: PlanCache<Bound>,
    /// Columns the copy writes, once the first batch set them.
    columns: Option<Vec<String>>,
    /// False once nothing downstream listens.
    forward: bool,
}

impl Feed<'_> {
    /// Receives batches until one has records to write, appends them to
    /// `buf` as copy rows, and sends them on. Rejected records go down the
    /// error link. Returns `false` once the input is done.
    ///
    /// # Errors
    /// A field or column that doesn't bind, columns that changed between
    /// batches, or a rejected record without an error link.
    async fn next(&mut self, io: &mut NodeIo, buf: &mut BytesMut) -> Result<bool, Diagnostic> {
        while let Some(batch) = io.input.recv().await {
            let (config, table) = (self.config, &self.table);
            let bound = self
                .plans
                .get(batch.schema_ref(), |s| bind(config, table, s))?;
            let converted = bound.plan.apply(&batch)?;
            io.output.reject(&batch, &converted.rejected).await?;
            if converted.out.num_rows() == 0 {
                continue;
            }
            match &self.columns {
                None => self.columns = Some(bound.plan.column_names().map(str::to_owned).collect()),
                Some(names) => same_columns(names, &bound.plan)?,
            }
            bound
                .encoder
                .write_batch(&converted.out, buf)
                .map_err(encode_problem)?;
            if self.forward {
                self.forward = io.output.send(converted.passed).await;
            }
            return Ok(true);
        }
        Ok(false)
    }
}

/// Binds the incoming fields of `schema` to the table and makes the
/// encoder for the result. The copy has one header, written by [`header`];
/// each encoder is moved past its own into a throwaway buffer.
///
/// # Errors
/// From [`Plan::new`], or a column the encoder can't write.
fn bind(
    c: &Checked,
    table: &[TableColumn],
    schema: &arrow_schema::SchemaRef,
) -> Result<Bound, Diagnostic> {
    let plan = Plan::new(c.fields.as_deref(), table, &c.table_name, schema)?;
    let mut encoders = HashMap::with_capacity(plan.schema.fields().len());
    for (field, jsonb) in plan.schema.fields().iter().zip(&plan.jsonb) {
        let builder = if *jsonb {
            EncoderBuilder::String(
                StringEncoderBuilder::new_with_output(Arc::clone(field), PostgresType::Jsonb)
                    .map_err(encode_problem)?,
            )
        } else {
            EncoderBuilder::try_new(Arc::clone(field)).map_err(encode_problem)?
        };
        encoders.insert(field.name().clone(), builder);
    }
    let mut encoder = ArrowToPostgresBinaryEncoder::try_new_with_encoders(&plan.schema, &encoders)
        .map_err(encode_problem)?;
    encoder
        .write_header(&mut BytesMut::new())
        .map_err(encode_problem)?;
    Ok(Bound { plan, encoder })
}

/// Fails when a later batch writes other columns than the copy started
/// with (incoming fields changed while every field is written).
///
/// # Errors
/// The two column lists, when they differ.
fn same_columns(started: &[String], plan: &Plan) -> Result<(), Diagnostic> {
    if plan.column_names().eq(started.iter().map(String::as_str)) {
        return Ok(());
    }
    Err(Diagnostic::error(
        "The incoming fields changed while writing. List the fields to write under \"fields\".",
    )
    .with_detail(format!(
        "first: {}; now: {}",
        started.join(", "),
        plan.column_names().collect::<Vec<_>>().join(", ")
    )))
}

/// A record batch the encoder can't write.
fn encode_problem(e: pgpq::error::ErrorKind) -> Diagnostic {
    Diagnostic::error("The records could not be prepared for the database.")
        .with_detail(e.to_string())
}

/// The fixed header of a binary copy: signature, flags, no extension.
pub(super) fn header(buf: &mut BytesMut) {
    buf.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
    buf.extend_from_slice(&[0; 8]);
}

impl Node for Writer {
    /// Connects, writes every record in one transaction, commits, and
    /// closes the connection. Any failure leaves the table as it was.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut conn = self.config.server.connect().await?;
            let written = async {
                let mut tx = conn
                    .begin()
                    .await
                    .map_err(|e| self.failed("Writing to table", &e))?;
                self.write_all(&mut tx, &mut io).await?;
                tx.commit()
                    .await
                    .map_err(|e| self.failed("Writing to table", &e))
            }
            .await;
            close(conn).await;
            written
        })
    }
}
