//! The incoming side of the writing nodes: batches in, bound to the
//! table's columns, converted, and encoded as binary copy rows, then
//! streamed into one bulk copy.

use arrow_schema::SchemaRef;
use bytes::BytesMut;
use pgpq::ArrowToPostgresBinaryEncoder;
use smeltd_core::Diagnostic;
use sqlx::postgres::PgConnection;

use super::TableRef;
use super::copy::{TRAILER, copy_sql, encode_problem, encoder, failed, header, same_columns};
use super::plan::{Pick, Plan, TableColumn};
use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::NodeIo;

/// Which incoming fields are written.
pub(crate) struct Picks {
    /// Fields listed in the config (keys first), always written.
    pub listed: Vec<Pick>,
    /// Also write every other incoming field to the column of its name.
    pub rest: bool,
}

impl Picks {
    /// The picks for incoming fields `schema`.
    pub(crate) fn for_schema(&self, schema: &SchemaRef) -> Vec<Pick> {
        if !self.rest {
            return self.listed.clone();
        }
        let skip: Vec<&str> = self.listed.iter().map(|p| p.field.as_str()).collect();
        let mut all = self.listed.clone();
        all.extend(Pick::every(schema, &skip));
        all
    }
}

/// A plan with the encoder for the batches it makes.
struct Bound {
    /// Field-to-column binding.
    plan: Plan,
    /// Encoder of `plan.schema` batches into copy rows.
    encoder: ArrowToPostgresBinaryEncoder,
}

/// Batches in, copy rows out, for one run.
pub(crate) struct Feed<'a> {
    /// Fields to write.
    picks: &'a Picks,
    /// The table the columns belong to, for messages.
    table: &'a TableRef,
    /// Its columns.
    columns: Vec<TableColumn>,
    /// Plan per set of incoming fields.
    plans: PlanCache<Bound>,
    /// Columns written, once the first batch set them.
    written: Option<Vec<String>>,
    /// False once nothing downstream listens.
    forward: bool,
}

impl<'a> Feed<'a> {
    /// A feed writing `picks` to `columns` of `table`.
    pub(crate) fn new(picks: &'a Picks, table: &'a TableRef, columns: Vec<TableColumn>) -> Self {
        Self {
            picks,
            table,
            columns,
            plans: PlanCache::default(),
            written: None,
            forward: true,
        }
    }

    /// The columns written, set by the first record. Empty before it.
    pub(crate) fn written(&self) -> &[String] {
        self.written.as_deref().unwrap_or_default()
    }

    /// Receives batches until one has records to write, appends them to
    /// `buf` as copy rows, and sends them on. Rejected records go down the
    /// error link. Returns `false` once the input is done.
    ///
    /// # Errors
    /// A field or column that doesn't bind, columns that changed between
    /// batches, or a rejected record without an error link.
    pub(crate) async fn next(
        &mut self,
        io: &mut NodeIo,
        buf: &mut BytesMut,
    ) -> Result<bool, Diagnostic> {
        while let Some(batch) = io.input.recv().await {
            let (picks, columns, table) = (self.picks, &self.columns, &self.table.name);
            let bound = self.plans.get(batch.schema_ref(), |s| {
                let plan = Plan::new(&picks.for_schema(s), columns, table, s)?;
                let encoder = encoder(&plan.schema, &plan.jsonb)?;
                Ok(Bound { plan, encoder })
            })?;
            let converted = bound.plan.apply(&batch)?;
            io.output.reject(&batch, &converted.rejected).await?;
            if converted.out.num_rows() == 0 {
                continue;
            }
            match &self.written {
                None => self.written = Some(bound.plan.column_names().map(str::to_owned).collect()),
                Some(names) => same_columns(names, bound.plan.column_names())?,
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

    /// Waits for the first record to write; `false` when the input ends
    /// without one. On `true`, [`Self::written`] is set and `buf` holds
    /// the copy header and the first rows, ready for [`Self::copy_into`].
    ///
    /// # Errors
    /// As [`Self::next`].
    pub(crate) async fn start(
        &mut self,
        io: &mut NodeIo,
        buf: &mut BytesMut,
    ) -> Result<bool, Diagnostic> {
        header(buf);
        self.next(io, buf).await
    }

    /// Copies `buf` and every later batch into `target` (`into` names it
    /// in messages). Call after [`Self::start`] returned `true`.
    ///
    /// # Errors
    /// As [`Self::next`], or the database refusing the copy. A copy left
    /// unfinished is cancelled when dropped.
    pub(crate) async fn copy_into(
        &mut self,
        conn: &mut PgConnection,
        target: &TableRef,
        io: &mut NodeIo,
        buf: &mut BytesMut,
    ) -> Result<u64, Diagnostic> {
        let sent = |e: sqlx::Error| failed(target, "Writing to table", &e);
        let sql = copy_sql(&target.sql, self.written().iter().map(String::as_str));
        let mut writer = conn.copy_in_raw(&sql).await.map_err(sent)?;
        loop {
            writer.send(&buf[..]).await.map_err(sent)?;
            buf.clear();
            if !self.next(io, buf).await? {
                break;
            }
        }
        writer.send(&TRAILER[..]).await.map_err(sent)?;
        writer.finish().await.map_err(sent)
    }
}
