//! Execution of [`super::ZipFile`].

use std::collections::BTreeMap;
use std::io::{Cursor, Write as _};
use std::path::{Path, PathBuf};

use arrow_array::cast::AsArray;
use arrow_array::{Array as _, ArrayRef, RecordBatch, UInt32Array};
use arrow_schema::DataType;
use arrow_select::take::take;
use smeltd_core::{Diagnostic, KeyPath};
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipWriter};

use super::{AfterZip, Checked, Target};
use crate::nodes::file_read::{self, arrow_problem};
use crate::nodes::file_write::{self, Charset, WriteOptions};
use crate::nodes::keys::find as find_field;
use crate::pipeline::{Node, NodeFuture, NodeIo, Rejection};
use crate::vfs::Place;

/// Runnable `zip_file` node.
pub(super) struct Zipper {
    /// Validated configuration.
    spec: Checked,
}

impl Zipper {
    /// Creates a zipper for `spec`.
    pub(super) fn new(spec: Checked) -> Self {
        Self { spec }
    }
}

/// One queued entry for a target archive.
struct Entry {
    /// Entry path inside the `.zip` archive.
    name: String,
    /// Raw bytes read from the source file.
    bytes: Vec<u8>,
    /// Local path for optional `after_zip` action (`None` for remote sources).
    local_source: Option<PathBuf>,
}

impl Node for Zipper {
    /// Reads source files named by incoming records, writes each `.zip` archive,
    /// runs optional `after_zip` actions, and forwards processed records.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut archives: BTreeMap<String, Vec<Entry>> = BTreeMap::new();
            let mut out_batches: Vec<RecordBatch> = Vec::new();

            while let Some(batch) = io.input.recv().await {
                if batch.num_rows() == 0 {
                    continue;
                }
                let schema = batch.schema_ref();
                let src_idx = find_field(
                    schema,
                    &self.spec.source_field,
                    KeyPath::root().key("source_field"),
                )?;
                let tgt_idx = match &self.spec.target {
                    Target::Fixed(_) => None,
                    Target::Field(f) => {
                        Some(find_field(schema, f, KeyPath::root().key("target_field"))?)
                    }
                };
                let entry_idx = match &self.spec.entry_name_field {
                    Some(f) => Some(find_field(
                        schema,
                        f,
                        KeyPath::root().key("entry_name_field"),
                    )?),
                    None => None,
                };

                let mut kept: Vec<u32> = Vec::with_capacity(batch.num_rows());
                let mut rejections: Vec<Rejection> = Vec::new();

                for row in 0..batch.num_rows() {
                    let Some(src_path) = text_at(batch.column(src_idx), row)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    else {
                        rejections.push(
                            Rejection::new(
                                row,
                                "empty_path",
                                format!(
                                    "Source field \"{}\" is null or empty.",
                                    self.spec.source_field
                                ),
                            )
                            .on_field(&self.spec.source_field),
                        );
                        continue;
                    };

                    let tgt_path = match (&self.spec.target, tgt_idx) {
                        (Target::Fixed(t), _) => t.as_str(),
                        (Target::Field(f), Some(ti)) => match text_at(batch.column(ti), row)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        {
                            Some(t) => t,
                            None => {
                                rejections.push(
                                    Rejection::new(
                                        row,
                                        "empty_path",
                                        format!("Target field \"{f}\" is null or empty."),
                                    )
                                    .on_field(f),
                                );
                                continue;
                            }
                        },
                        _ => unreachable!(),
                    };

                    let place = match io.vars.place(src_path, self.spec.storage.as_ref()) {
                        Ok(p) => p,
                        Err(d) => {
                            rejections.push(
                                Rejection::new(row, "bad_path", d.summary)
                                    .on_field(&self.spec.source_field),
                            );
                            continue;
                        }
                    };
                    let bytes = match read_source(src_path, &place).await {
                        Ok(b) => b,
                        Err(d) => {
                            rejections.push(
                                Rejection::new(row, "missing_file", d.summary)
                                    .on_field(&self.spec.source_field),
                            );
                            continue;
                        }
                    };

                    let entry_name = entry_idx
                        .and_then(|ei| text_at(batch.column(ei), row))
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                        .unwrap_or_else(|| default_entry_name(src_path));

                    let local_source = match place {
                        Place::Local(p) => Some(p),
                        _ => None,
                    };

                    archives
                        .entry(tgt_path.to_owned())
                        .or_default()
                        .push(Entry {
                            name: entry_name,
                            bytes,
                            local_source,
                        });
                    kept.push(u32::try_from(row).expect("batch fits u32"));
                }

                if !rejections.is_empty() {
                    io.output.reject(&batch, &rejections).await?;
                }
                if !kept.is_empty() {
                    let out = if kept.len() == batch.num_rows() {
                        batch
                    } else {
                        let idx = UInt32Array::from(kept);
                        let cols: Vec<ArrayRef> = batch
                            .columns()
                            .iter()
                            .map(|c| take(c.as_ref(), &idx, None))
                            .collect::<Result<_, _>>()
                            .map_err(arrow_problem)?;
                        RecordBatch::try_new(batch.schema(), cols).map_err(arrow_problem)?
                    };
                    out_batches.push(out);
                }
            }

            // Write each target archive and perform post-zip actions once committed.
            for (target_path, entries) in archives {
                write_archive(&self.spec, &target_path, &entries, &io).await?;
                apply_after_zip(&self.spec, &entries, &io)?;
            }

            for batch in out_batches {
                if !io.output.send(batch).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

/// Reads all bytes of `place` via VFS.
async fn read_source(file: &str, place: &Place) -> Result<Vec<u8>, Diagnostic> {
    let mut raw = file_read::open_raw(file, place, file_read::CHUNK_BYTES).await?;
    let mut buf = Vec::new();
    while let Some(chunk) = raw.next().await? {
        buf.extend_from_slice(&chunk.to_bytes());
    }
    Ok(buf)
}

/// Encodes `entries` into a `.zip` archive and writes it atomically to `target_path`.
async fn write_archive(
    spec: &Checked,
    target_path: &str,
    entries: &[Entry],
    io: &NodeIo,
) -> Result<(), Diagnostic> {
    let place = io.vars.place(target_path, spec.storage.as_ref())?;
    if !spec.overwrite
        && let Place::Local(ref p) = place
        && p.exists()
    {
        return Err(Diagnostic::error(format!(
            "Target archive \"{target_path}\" already exists and \"overwrite\" is false."
        )));
    }

    let method = if spec.compression_level == 0 {
        CompressionMethod::Stored
    } else {
        CompressionMethod::Deflated
    };
    let opts = SimpleFileOptions::default()
        .compression_method(method)
        .compression_level(Some(spec.compression_level));

    let mut cursor = Cursor::new(Vec::new());
    {
        let mut zw = ZipWriter::new(&mut cursor);
        for e in entries {
            zw.start_file(&e.name, opts).map_err(|err| {
                Diagnostic::error(format!(
                    "Could not add \"{}\" to \"{target_path}\".",
                    e.name
                ))
                .with_detail(err.to_string())
            })?;
            zw.write_all(&e.bytes).map_err(|err| {
                Diagnostic::error(format!(
                    "Could not write \"{}\" to \"{target_path}\".",
                    e.name
                ))
                .with_detail(err.to_string())
            })?;
        }
        zw.finish().map_err(|err| {
            Diagnostic::error(format!("Could not finalize archive \"{target_path}\"."))
                .with_detail(err.to_string())
        })?;
    }

    let (mut sink, _) = file_write::create(
        target_path,
        &place,
        WriteOptions {
            charset: Charset::Utf8,
            gzip: false,
            append: false,
        },
    )
    .await?;
    sink.write_bytes(cursor.into_inner()).await?;
    sink.finish().await
}

/// Applies `after_zip` (`delete` or `move_to`) to local source files after commit.
fn apply_after_zip(spec: &Checked, entries: &[Entry], io: &NodeIo) -> Result<(), Diagnostic> {
    match spec.after_zip {
        AfterZip::Nothing => Ok(()),
        AfterZip::Delete => {
            for e in entries {
                if let Some(ref p) = e.local_source {
                    std::fs::remove_file(p).map_err(|err| {
                        Diagnostic::error(format!(
                            "Could not delete \"{}\" after zipping.",
                            p.display()
                        ))
                        .with_detail(err.to_string())
                    })?;
                }
            }
            Ok(())
        }
        AfterZip::MoveTo => {
            let folder = spec.move_to_folder.as_deref().expect("checked");
            let dest_place = io.vars.place(folder, None)?;
            let Place::Local(dest_dir) = dest_place else {
                return Err(Diagnostic::error(
                    "\"move_to_folder\" must be a local folder.",
                ));
            };
            std::fs::create_dir_all(&dest_dir).map_err(|err| {
                Diagnostic::error(format!(
                    "Could not create \"move_to_folder\" \"{}\".",
                    dest_dir.display()
                ))
                .with_detail(err.to_string())
            })?;
            for e in entries {
                if let Some(ref p) = e.local_source {
                    let fname = p
                        .file_name()
                        .ok_or_else(|| Diagnostic::error("Source path has no file name."))?;
                    let target = dest_dir.join(fname);
                    std::fs::rename(p, &target).map_err(|err| {
                        Diagnostic::error(format!(
                            "Could not move \"{}\" to \"{}\".",
                            p.display(),
                            target.display()
                        ))
                        .with_detail(err.to_string())
                    })?;
                }
            }
            Ok(())
        }
    }
}

/// Extracts the file basename for use as the default ZIP entry name.
fn default_entry_name(src: &str) -> String {
    Path::new(src)
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or(src)
        .to_owned()
}

/// Reads text at `row` from a string column.
fn text_at(col: &ArrayRef, row: usize) -> Option<&str> {
    if col.is_null(row) {
        return None;
    }
    match col.data_type() {
        DataType::Utf8 => Some(col.as_string::<i32>().value(row)),
        DataType::LargeUtf8 => Some(col.as_string::<i64>().value(row)),
        DataType::Utf8View => Some(col.as_string_view().value(row)),
        _ => None,
    }
}
