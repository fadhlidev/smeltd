//! `json_input` reading documents from files.

use crate::vfs::Place;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use smeltd_core::Diagnostic;

use super::Prepared;
use super::extract::{self, Columns};
use crate::nodes::file_read::{self, arrow_problem};
use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo};

/// Runnable `json_input` over files.
pub(super) struct FileReader {
    /// File or pattern as written in the config.
    pub(super) file: String,
    /// See [`super::JsonInputConfig::storage`].
    pub(super) storage: Option<crate::vfs::StorageRef>,
    /// Paths and typing.
    pub(super) prepared: Prepared,
}

impl FileReader {
    /// Reads, queries and sends the records of one file. `false` once
    /// nothing downstream listens.
    ///
    /// # Errors
    /// The file can't be read, isn't JSON, its paths don't line up, or a
    /// bad value with no error link.
    async fn read_file(&self, place: &Place, io: &mut NodeIo) -> Result<bool, Diagnostic> {
        let shown = place.shown();
        let mut chunks = file_read::open(&shown, place, file_read::CHUNK_BYTES).await?;
        let mut text = Vec::new();
        while let Some(b) = chunks.next().await? {
            text.extend_from_slice(&b.to_bytes());
        }
        let what = format!("\"{shown}\"");
        let doc = extract::parse(&text, &what)?;
        drop(text);
        let p = &self.prepared;
        let mut columns = Columns::new(p.paths.len());
        let rows = extract::extract(&doc, &p.paths, &p.names, &mut columns)
            .map_err(|d| d.with_detail(format!("in {what}")))?;
        drop(doc);
        let columns: Vec<ArrayRef> = columns
            .0
            .iter_mut()
            .map(|b| Arc::new(b.finish()) as ArrayRef)
            .collect();
        let raw = RecordBatch::try_new(p.typing.raw_schema(), columns).map_err(arrow_problem)?;
        let origin = p.typing.origin(shown);
        let mut read = 0;
        let mut start = 0;
        while start < rows {
            let len = BATCH_ROWS.min(rows - start);
            if !p
                .typing
                .emit(raw.slice(start, len), io, &mut read, Some(&origin))
                .await?
            {
                return Ok(false);
            }
            start += len;
        }
        Ok(true)
    }
}

impl Node for FileReader {
    /// Reads every file named by `file` in turn.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let place = io.vars.place(&self.file, self.storage.as_ref())?;
            for p in file_read::find_files(&self.file, &place).await? {
                if !self.read_file(&p, &mut io).await? {
                    break;
                }
            }
            Ok(())
        })
    }
}
