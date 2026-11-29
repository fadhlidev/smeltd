//! Runtime of `json_output`: encodes batches with arrow-json, frames them
//! for the file, and adds the per-record JSON field.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use super::encode::{Objects, as_text};
use super::{Checked, Layout, Target};
use crate::nodes::append::{Appender, NewField};
use crate::nodes::file_write::{self, Plan, Sink, WriteOptions};
use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::types;

/// The running node.
pub(super) struct Writer {
    /// Checked config.
    config: Checked,
}

impl Writer {
    /// A writer for a checked config.
    pub(super) fn new(config: Checked) -> Self {
        Self { config }
    }
}

/// The file being written and where its framing stands.
struct Out<'a> {
    /// File settings.
    target: &'a Target,
    /// Open file.
    sink: Sink,
    /// Whether a record went into the file already.
    wrote: bool,
}

impl<'a> Out<'a> {
    /// Opens `target`, writing the start of the array (and block).
    async fn open(target: &'a Target, io: &NodeIo) -> Result<Self, Diagnostic> {
        let place = io.vars.place(&target.file, target.storage.as_ref())?;
        let options = WriteOptions {
            charset: target.charset,
            gzip: target.gzip,
            append: target.append,
        };
        let (mut sink, _) = file_write::create(&target.file, &place, options).await?;
        if target.layout == Layout::Array {
            sink.write(&match &target.block {
                Some(b) => format!("{{{}:[", serde_json::Value::from(b.as_str())),
                None => "[".to_owned(),
            })
            .await?;
        }
        Ok(Self {
            target,
            sink,
            wrote: false,
        })
    }

    /// Writes the records of `batch` with separators.
    async fn write(
        &mut self,
        objects: &Objects,
        batch: &RecordBatch,
        buf: &mut Vec<u8>,
    ) -> Result<(), Diagnostic> {
        let rows = batch.num_rows();
        let (array, wrote) = (self.target.layout == Layout::Array, self.wrote);
        buf.clear();
        objects.encode(batch, buf, |i, out| {
            if array {
                if i < rows && (i > 0 || wrote) {
                    out.push(b',');
                }
            } else if i > 0 {
                out.push(b'\n');
            }
        })?;
        self.wrote |= rows > 0;
        self.sink.write(as_text(buf)?).await
    }

    /// Closes the array (and block) and moves the file into place.
    async fn finish(mut self) -> Result<(), Diagnostic> {
        if self.target.layout == Layout::Array {
            let end = if self.target.block.is_some() {
                "]}"
            } else {
                "]"
            };
            self.sink.write(end).await?;
        }
        self.sink.finish().await
    }
}

impl Node for Writer {
    /// Writes and forwards every incoming batch, then moves the file into
    /// place.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let c = &self.config;
            let objects = Objects::new(c.nulls);
            let mut file = match &c.target {
                Some(t) => Some(Out::open(t, &io).await?),
                None => None,
            };
            let mut field = c.output_field.as_ref().map(|name| {
                Appender::new(vec![NewField {
                    field: types::field(name, ValueType::Json, None),
                    at: KeyPath::root().key("output_field"),
                }])
            });
            let mut plans: PlanCache<Plan> = PlanCache::default();
            let mut buf = Vec::with_capacity(64 * 1024);
            let mut forward = true;
            while let Some(batch) = io.input.recv().await {
                let plan = plans.get(&batch.schema(), |s| Plan::new(c.fields.as_deref(), s))?;
                let out = plan.apply(&batch)?;
                if let Some(f) = file.as_mut() {
                    f.write(&objects, &out, &mut buf).await?;
                }
                let batch = match field.as_mut() {
                    Some(a) => {
                        let texts: ArrayRef = Arc::new(objects.texts(&out, &mut buf)?);
                        a.append(&batch, [texts])?
                    }
                    None => batch,
                };
                if forward {
                    forward = io.output.send(batch).await;
                }
            }
            match file {
                Some(f) => f.finish().await,
                None => Ok(()),
            }
        })
    }
}
