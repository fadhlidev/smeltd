//! Scanning local paths/globs and emitting file metadata record batches.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use arrow_array::builder::{Int64Builder, StringBuilder, TimestampMicrosecondBuilder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use globset::GlobBuilder;
use smeltd_core::Diagnostic;

use super::{Checked, CompiledRule, EntryFilter};
use crate::nodes::file_read::arrow_problem;
use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo};
use crate::types::TIMESTAMP_TZ;

/// Runnable `get_file_names`.
pub(super) struct Lister {
    /// Checked config.
    config: Checked,
}

impl Lister {
    /// Creates a lister for a checked config.
    pub(super) fn new(config: Checked) -> Self {
        Self { config }
    }
}

/// One matched filesystem entry.
struct Entry {
    /// Full path.
    filename: String,
    /// Base file/dir name.
    short_filename: String,
    /// Parent directory path.
    parent: String,
    /// `"file"` or `"directory"`.
    kind: &'static str,
    /// File extension without leading `.`, if any.
    extension: Option<String>,
    /// Byte size (0 for directories).
    size: i64,
    /// Modification time in microseconds since Unix epoch, if available.
    last_modified: Option<i64>,
    /// `file://...` URI.
    uri: String,
}

impl Node for Lister {
    /// Scans all configured rules and emits metadata batches in sorted path order.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let entries = collect_entries(&self.config, &io)?;
            let schema = build_schema(self.config.row_number_field.as_deref());
            let mut row_num = 1_i64;
            for chunk in entries.chunks(BATCH_ROWS) {
                let batch = build_batch(
                    &schema,
                    chunk,
                    &mut row_num,
                    self.config.row_number_field.is_some(),
                )?;
                if !io.output.send(batch).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

/// Collects, filters, sorts, and caps all matching entries across rules.
fn collect_entries(c: &Checked, io: &NodeIo) -> Result<Vec<Entry>, Diagnostic> {
    let mut found: Vec<PathBuf> = Vec::new();
    for rule in &c.rules {
        scan_rule(rule, io, c.filter, &mut found)?;
    }
    found.sort();
    found.dedup();
    if let Some(limit) = c.limit {
        found.truncate(limit);
    }
    let mut out = Vec::with_capacity(found.len());
    for p in found {
        let meta = std::fs::metadata(&p).map_err(|e| {
            Diagnostic::error(format!("Could not inspect \"{}\".", p.display()))
                .with_detail(e.to_string())
        })?;
        let is_dir = meta.is_dir();
        let filename = p.to_string_lossy().into_owned();
        let short_filename = p
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        let parent = p
            .parent()
            .map(|d| d.to_string_lossy().into_owned())
            .unwrap_or_default();
        let extension = if is_dir {
            None
        } else {
            p.extension().map(|e| e.to_string_lossy().into_owned())
        };
        let size = if is_dir {
            0
        } else {
            i64::try_from(meta.len()).unwrap_or(i64::MAX)
        };
        let last_modified = meta.modified().ok().and_then(|t| {
            let dur = t.duration_since(UNIX_EPOCH).ok()?;
            i64::try_from(dur.as_micros()).ok()
        });
        let uri = format!("file://{filename}");
        out.push(Entry {
            filename,
            short_filename,
            parent,
            kind: if is_dir { "directory" } else { "file" },
            extension,
            size,
            last_modified,
            uri,
        });
    }
    Ok(out)
}

/// Scans one rule, pushing matching paths into `out`.
fn scan_rule(
    rule: &CompiledRule,
    io: &NodeIo,
    filter: EntryFilter,
    out: &mut Vec<PathBuf>,
) -> Result<(), Diagnostic> {
    let resolved = PathBuf::from(io.vars.place(&rule.path, None)?.shown());
    let pattern_chars = ['*', '?', '[', '{'];
    let is_glob = resolved
        .file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n.contains(pattern_chars));
    if is_glob {
        let dir = resolved.parent().unwrap_or_else(|| Path::new("."));
        let pat = resolved
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        let matcher = GlobBuilder::new(pat)
            .literal_separator(true)
            .build()
            .map_err(|e| {
                Diagnostic::error(format!("\"{}\" is not a valid glob pattern.", rule.path))
                    .with_detail(e.to_string())
            })?
            .compile_matcher();
        walk_dir(dir, rule.recursive, Some(&matcher), rule, filter, out)?;
    } else if resolved.is_dir() {
        walk_dir(&resolved, rule.recursive, None, rule, filter, out)?;
    } else if resolved.exists() {
        if matches_entry(&resolved, false, None, rule, filter) {
            out.push(resolved);
        }
    } else {
        return Err(Diagnostic::error(format!(
            "Path \"{}\" does not exist.",
            resolved.display()
        )));
    }
    Ok(())
}

/// Walks `dir` (recursively when `recursive` is true) collecting matching paths.
fn walk_dir(
    dir: &Path,
    recursive: bool,
    glob: Option<&globset::GlobMatcher>,
    rule: &CompiledRule,
    filter: EntryFilter,
    out: &mut Vec<PathBuf>,
) -> Result<(), Diagnostic> {
    let rd = std::fs::read_dir(dir).map_err(|e| {
        Diagnostic::error(format!("Could not read folder \"{}\".", dir.display()))
            .with_detail(e.to_string())
    })?;
    for entry in rd {
        let entry = entry.map_err(|e| {
            Diagnostic::error(format!("Could not read folder \"{}\".", dir.display()))
                .with_detail(e.to_string())
        })?;
        let path = entry.path();
        let is_dir = path.is_dir();
        if matches_entry(&path, is_dir, glob, rule, filter) {
            out.push(path.clone());
        }
        if is_dir && recursive {
            walk_dir(&path, true, glob, rule, filter, out)?;
        }
    }
    Ok(())
}

/// Checks entry kind, optional glob, include regex, and exclude regex.
fn matches_entry(
    path: &Path,
    is_dir: bool,
    glob: Option<&globset::GlobMatcher>,
    rule: &CompiledRule,
    filter: EntryFilter,
) -> bool {
    match filter {
        EntryFilter::Files if is_dir => return false,
        EntryFilter::Directories if !is_dir => return false,
        _ => {}
    }
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default();
    if let Some(g) = glob
        && !g.is_match(name)
    {
        return false;
    }
    if let Some(inc) = &rule.include
        && !inc.is_match(name)
    {
        return false;
    }
    if let Some(exc) = &rule.exclude
        && exc.is_match(name)
    {
        return false;
    }
    true
}

/// Builds the output Arrow schema.
fn build_schema(row_num: Option<&str>) -> Arc<Schema> {
    let mut fields = vec![
        Field::new("filename", DataType::Utf8, false),
        Field::new("short_filename", DataType::Utf8, false),
        Field::new("path", DataType::Utf8, false),
        Field::new("type", DataType::Utf8, false),
        Field::new("extension", DataType::Utf8, true),
        Field::new("size", DataType::Int64, false),
        Field::new(
            "last_modified",
            DataType::Timestamp(TimeUnit::Microsecond, Some(TIMESTAMP_TZ.into())),
            true,
        ),
        Field::new("uri", DataType::Utf8, false),
    ];
    if let Some(name) = row_num {
        fields.push(Field::new(name, DataType::Int64, false));
    }
    Arc::new(Schema::new(fields))
}

/// Converts a slice of [`Entry`] into a `RecordBatch`.
fn build_batch(
    schema: &Arc<Schema>,
    entries: &[Entry],
    row_num: &mut i64,
    with_row_num: bool,
) -> Result<RecordBatch, Diagnostic> {
    let n = entries.len();
    let mut filename = StringBuilder::with_capacity(n, n * 32);
    let mut short = StringBuilder::with_capacity(n, n * 16);
    let mut parent = StringBuilder::with_capacity(n, n * 24);
    let mut kind = StringBuilder::with_capacity(n, n * 8);
    let mut ext = StringBuilder::with_capacity(n, n * 4);
    let mut size = Int64Builder::with_capacity(n);
    let mut modified = TimestampMicrosecondBuilder::with_capacity(n).with_timezone(TIMESTAMP_TZ);
    let mut uri = StringBuilder::with_capacity(n, n * 40);
    let mut seq = with_row_num.then(|| Int64Builder::with_capacity(n));

    for e in entries {
        filename.append_value(&e.filename);
        short.append_value(&e.short_filename);
        parent.append_value(&e.parent);
        kind.append_value(e.kind);
        ext.append_option(e.extension.as_deref());
        size.append_value(e.size);
        modified.append_option(e.last_modified);
        uri.append_value(&e.uri);
        if let Some(ref mut s) = seq {
            s.append_value(*row_num);
            *row_num += 1;
        }
    }
    let mut cols: Vec<ArrayRef> = vec![
        Arc::new(filename.finish()),
        Arc::new(short.finish()),
        Arc::new(parent.finish()),
        Arc::new(kind.finish()),
        Arc::new(ext.finish()),
        Arc::new(size.finish()),
        Arc::new(modified.finish()),
        Arc::new(uri.finish()),
    ];
    if let Some(mut s) = seq {
        cols.push(Arc::new(s.finish()));
    }
    RecordBatch::try_new(schema.clone(), cols).map_err(arrow_problem)
}
