//! Holds batches a node can't send yet, in arrival order: in memory up to a
//! limit, then in anonymous temporary files (Arrow IPC streams) that the OS
//! removes once closed. Used by nodes that wait before passing records on
//! (`blocking`, `wait_for_nodes`), so held input never outgrows the limit.

use std::fs::File;
use std::io::{BufWriter, Seek, SeekFrom};
use std::path::PathBuf;

use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::SchemaRef;
use smeltd_core::Diagnostic;

use crate::nodes::feed;
use crate::pipeline::{LINK_CAPACITY, NodeIo, Output};

/// Memory in MiB a node may hold before spilling, when the config doesn't say.
pub(crate) const DEFAULT_MEMORY_MB: u32 = 256;

/// Serde default of `memory_mb` keys.
pub(crate) fn default_memory_mb() -> u32 {
    DEFAULT_MEMORY_MB
}

/// Refuses a `memory_mb` of 0: nothing could be held.
///
/// # Errors
/// `mb` is 0.
pub(crate) fn check_memory(mb: u32) -> Result<(), Diagnostic> {
    if mb == 0 {
        return Err(
            Diagnostic::error("The memory limit must be at least 1 MiB.")
                .at_path(smeltd_core::KeyPath::root().key("memory_mb")),
        );
    }
    Ok(())
}

/// One run of held batches sharing a place: memory, or one file per schema.
enum Part {
    /// Batches kept as they are.
    Memory(Vec<RecordBatch>),
    /// Batches written to a file, all of one schema.
    File {
        /// Writer of the file; `None` only while a write is under way.
        writer: Option<Box<StreamWriter<BufWriter<File>>>>,
        /// Schema of every batch in the file.
        schema: SchemaRef,
    },
}

/// Batches held in order, spilling to disk past `limit` bytes.
pub(crate) struct Spool {
    /// Bytes the memory parts may hold.
    limit: usize,
    /// Bytes the memory parts hold now.
    held: usize,
    /// Held batches, oldest first.
    parts: Vec<Part>,
    /// Folder for spill files; the system temporary folder when `None`.
    dir: Option<PathBuf>,
}

impl Spool {
    /// A spool for a node of `io` holding `memory_mb` MiB, spilling into
    /// `temp_folder` (resolved against the definition) when set.
    ///
    /// # Errors
    /// The folder doesn't exist.
    pub(crate) fn open(
        io: &NodeIo,
        memory_mb: u32,
        temp_folder: Option<&str>,
    ) -> Result<Self, Diagnostic> {
        let dir = temp_folder.map(|f| feed::spill_dir(io, f)).transpose()?;
        let limit = usize::try_from(memory_mb)
            .unwrap_or(usize::MAX)
            .saturating_mul(1024 * 1024);
        Ok(Self::new(limit, dir))
    }

    /// An empty spool keeping up to `limit` bytes in memory, spilling into
    /// `dir` (or the system temporary folder).
    pub(crate) fn new(limit: usize, dir: Option<PathBuf>) -> Self {
        Self {
            limit,
            held: 0,
            parts: Vec::new(),
            dir,
        }
    }

    /// Holds `batch` after the ones before it. Empty batches are dropped:
    /// they carry no record. Once one batch spilled, later ones spill too,
    /// so the order stays.
    ///
    /// # Errors
    /// The spill file can't be made or written.
    pub(crate) async fn push(&mut self, batch: RecordBatch) -> Result<(), Diagnostic> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let size = batch.get_array_memory_size();
        let spilling = matches!(self.parts.last(), Some(Part::File { .. }));
        if !spilling && self.held.saturating_add(size) <= self.limit {
            self.held += size;
            if let Some(Part::Memory(v)) = self.parts.last_mut() {
                v.push(batch);
            } else {
                self.parts.push(Part::Memory(vec![batch]));
            }
            return Ok(());
        }
        let same = matches!(self.parts.last(), Some(Part::File { schema, .. }) if *schema == batch.schema());
        if !same {
            let dir = self.dir.clone();
            let schema = batch.schema();
            let writer = blocking(move || {
                let file = match dir {
                    Some(d) => tempfile::tempfile_in(d),
                    None => tempfile::tempfile(),
                }
                .map_err(|e| spill_failed(&e))?;
                StreamWriter::try_new_buffered(file, &schema)
                    .map(Box::new)
                    .map_err(|e| spill_failed(&e))
            })
            .await?;
            self.parts.push(Part::File {
                writer: Some(writer),
                schema: batch.schema(),
            });
        }
        let Some(Part::File { writer, .. }) = self.parts.last_mut() else {
            unreachable!("a file part was just ensured")
        };
        let Some(mut w) = writer.take() else {
            unreachable!("a writer is only out during a write")
        };
        let w = blocking(move || {
            w.write(&batch).map_err(|e| spill_failed(&e))?;
            Ok(w)
        })
        .await?;
        *writer = Some(w);
        Ok(())
    }

    /// Sends every held batch to `out`, oldest first, emptying the spool.
    /// Returns `false` once nobody listens any more.
    ///
    /// # Errors
    /// A spill file can't be read back.
    pub(crate) async fn drain(&mut self, out: &mut Output) -> Result<bool, Diagnostic> {
        self.held = 0;
        for part in std::mem::take(&mut self.parts) {
            let open = match part {
                Part::Memory(batches) => {
                    let mut open = true;
                    for b in batches {
                        if !out.send(b).await {
                            open = false;
                            break;
                        }
                    }
                    open
                }
                Part::File { writer, .. } => {
                    let Some(w) = writer else {
                        unreachable!("a writer is only out during a write")
                    };
                    replay(w, out).await?
                }
            };
            if !open {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// Reads the batches written with `w` back, on a blocking thread, and sends
/// them to `out` in order. Returns `false` once nobody listens.
async fn replay(
    mut w: Box<StreamWriter<BufWriter<File>>>,
    out: &mut Output,
) -> Result<bool, Diagnostic> {
    let (tx, rx) = async_channel::bounded::<Result<RecordBatch, Diagnostic>>(LINK_CAPACITY);
    let reader = tokio::task::spawn_blocking(move || {
        let file = (|| {
            w.finish()?;
            let mut file = w
                .into_inner()?
                .into_inner()
                .map_err(|e| arrow_schema::ArrowError::IoError(e.to_string(), e.into_error()))?;
            file.seek(SeekFrom::Start(0))?;
            Ok::<_, arrow_schema::ArrowError>(file)
        })();
        let batches = file.and_then(|f| StreamReader::try_new_buffered(f, None));
        match batches {
            Ok(r) => {
                for b in r {
                    // A closed channel means the sender side stopped: stop too.
                    if tx.send_blocking(b.map_err(|e| spill_failed(&e))).is_err() {
                        return;
                    }
                }
            }
            Err(e) => {
                let _ = tx.send_blocking(Err(spill_failed(&e)));
            }
        }
    });
    let mut open = true;
    while let Ok(b) = rx.recv().await {
        if !out.send(b?).await {
            open = false;
            break;
        }
    }
    drop(rx);
    let _ = reader.await;
    Ok(open)
}

/// Runs `f` on a blocking thread: file work must not hold up the runtime.
async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, Diagnostic> + Send + 'static,
) -> Result<T, Diagnostic> {
    tokio::task::spawn_blocking(f).await.map_err(|e| {
        Diagnostic::error("Writing records to a temporary file stopped unexpectedly.")
            .with_detail(e.to_string())
    })?
}

/// A spill file problem, worded for the user.
fn spill_failed(e: &dyn std::fmt::Display) -> Diagnostic {
    Diagnostic::error(
        "Can't hold records in a temporary file. Free some disk space or set \"temp_folder\".",
    )
    .with_detail(e.to_string())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, StringArray};

    use super::*;
    use crate::pipeline::Stats;

    /// `n` records `id` from `first`.
    fn ints(first: i64, n: i64) -> RecordBatch {
        let c: ArrayRef = Arc::new(Int64Array::from_iter_values(first..first + n));
        RecordBatch::try_from_iter([("id", c)]).expect("batch")
    }

    /// One text record.
    fn text(s: &str) -> RecordBatch {
        let c: ArrayRef = Arc::new(StringArray::from(vec![s]));
        RecordBatch::try_from_iter([("s", c)]).expect("batch")
    }

    /// Drains `spool` into a collecting output.
    async fn drained(spool: &mut Spool) -> Vec<RecordBatch> {
        let (tx, rx) = async_channel::unbounded();
        let mut out = Output::new(smeltd_spec::Movement::Copy, Arc::new(Stats::default()));
        out.connect(None, tx);
        assert!(spool.drain(&mut out).await.expect("drain"));
        drop(out);
        let mut v = Vec::new();
        while let Ok(b) = rx.recv().await {
            v.push(b);
        }
        v
    }

    /// Memory, spilled and mixed spools give the batches back in order,
    /// with schema changes kept and empty batches dropped.
    #[tokio::test]
    async fn keeps_order() {
        for limit in [usize::MAX, 0, ints(0, 3).get_array_memory_size()] {
            let mut s = Spool::new(limit, None);
            let input = [ints(0, 3), ints(3, 0), ints(3, 2), text("x"), ints(5, 1)];
            for b in input.clone() {
                s.push(b).await.expect("push");
            }
            let got = drained(&mut s).await;
            let want: Vec<_> = input.into_iter().filter(|b| b.num_rows() > 0).collect();
            assert_eq!(got, want, "limit {limit}");
            assert!(drained(&mut s).await.is_empty(), "emptied");
        }
    }

    /// A closed output stops the drain, from memory and from disk.
    #[tokio::test]
    async fn stops_when_nobody_listens() {
        for limit in [usize::MAX, 0] {
            let mut s = Spool::new(limit, None);
            s.push(ints(0, 2)).await.expect("push");
            s.push(ints(2, 2)).await.expect("push");
            let (tx, rx) = async_channel::bounded(1);
            let mut out = Output::new(smeltd_spec::Movement::Copy, Arc::new(Stats::default()));
            out.connect(None, tx);
            drop(rx);
            assert!(!s.drain(&mut out).await.expect("drain"));
        }
    }

    /// Zero memory is refused; a missing temp folder fails on open.
    #[test]
    fn checks() {
        assert!(check_memory(0).is_err());
        assert!(check_memory(default_memory_mb()).is_ok());
        let (io, _) = crate::nodes::testing::io(None);
        let e = Spool::open(&io, 1, Some("/no/such/smeltd/folder")).err();
        assert!(e.is_some());
        assert_eq!(Spool::open(&io, 1, None).expect("open").limit, 1024 * 1024);
    }

    /// A spill folder that doesn't exist fails with advice.
    #[tokio::test]
    async fn bad_folder() {
        let mut s = Spool::new(0, Some(PathBuf::from("/no/such/smeltd/folder")));
        let e = s.push(ints(0, 1)).await.expect_err("fails");
        assert!(e.summary.starts_with("Can't hold records"), "{e:?}");
    }
}
