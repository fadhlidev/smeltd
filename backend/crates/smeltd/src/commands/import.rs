//! `smeltd import`: converts `.ktr` / `.kjb` files, ZIP archives of them,
//! repository exports and folders into Smeltd definition files and prints
//! what changed on the way. All conversion lives in the
//! `smeltd-import-pentaho` crate; this module only reads, writes and prints.

use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::Context;
use smeltd_engine::Registry;
use smeltd_import_pentaho::{
    Code, Entry, FileKind, Import, ImportError, Level, Limits, Source, import as convert,
};

use crate::exit::{Exit, Failure};
use crate::render;

/// What `smeltd import` was asked to do.
pub(super) struct Options<'a> {
    /// Source files, archives, exports or folders.
    pub inputs: &'a [PathBuf],
    /// Folder the files go to.
    pub out_dir: &'a Path,
    /// Only print what would be written.
    pub dry_run: bool,
    /// Replace files that already exist.
    pub overwrite: bool,
    /// Print JSON instead of text.
    pub json: bool,
    /// How much one import may read.
    pub limits: Limits,
}

/// Converts `opts.inputs`, checks every produced file with the engine,
/// writes them (unless `dry_run`) and prints the report.
///
/// # Errors
/// Exit 1 when an input can't be read or imported, or an output file
/// exists without `overwrite`; exit 2 when the import worked but has
/// placeholders, warnings or files the engine rejects.
pub(super) fn import(
    opts: &Options<'_>,
    out: &mut impl Write,
    err: &mut impl Write,
) -> anyhow::Result<()> {
    let sources = read_inputs(opts.inputs, opts.limits)?;
    let result = convert(sources, opts.limits).map_err(|e| failure(&e))?;
    let invalid = check(&result, opts.out_dir, err)?;
    if !opts.dry_run {
        write_files(&result, opts.out_dir, opts.overwrite)?;
    }
    if opts.json {
        let body = serde_json::json!({
            "written": !opts.dry_run,
            "files": result.files.iter().map(|f| serde_json::json!({
                "path": f.path, "kind": f.kind, "source": f.source,
            })).collect::<Vec<_>>(),
            "report": result.report,
        });
        writeln!(out, "{}", serde_json::to_string_pretty(&body)?)?;
    } else {
        print_text(&result, opts, out)?;
    }
    if result.report.is_clean() && invalid == 0 {
        return Ok(());
    }
    let problems = result
        .report
        .entries()
        .iter()
        .filter(|e| e.level != Level::Info)
        .count();
    Err(Failure::error(
        Exit::Invalid,
        format!(
            "Imported with {problems} thing{} to look at. See the report above.",
            if problems == 1 { "" } else { "s" }
        ),
    ))
}

/// The CLI failure for an import that could not start: the summary, then
/// the cause.
fn failure(e: &ImportError) -> anyhow::Error {
    let msg = e.to_string();
    match e.detail() {
        Some(d) => Failure::error(Exit::Failed, format!("{msg}\n  cause: {d}")),
        None => Failure::error(Exit::Failed, msg),
    }
}

/// Reads every input as a source: a file under its own name, a folder as
/// the `.ktr` / `.kjb` files below it (paths relative to the folder).
/// Sizes are checked before reading so a huge file is never loaded.
///
/// # Errors
/// An input that can't be read, a folder without anything to import, or
/// files bigger than `limits` allow.
fn read_inputs(inputs: &[PathBuf], limits: Limits) -> anyhow::Result<Vec<Source>> {
    let mut found = Vec::new();
    for input in inputs {
        if input.is_dir() {
            let before = found.len();
            walk(input, &mut found)?;
            anyhow::ensure!(
                found.len() > before,
                "No .ktr or .kjb files in {}.",
                input.display()
            );
        } else {
            let name = input.file_name().map_or_else(
                || input.display().to_string(),
                |n| n.to_string_lossy().into_owned(),
            );
            found.push((name, input.clone()));
        }
    }
    let mut total = 0_u64;
    let mut sources = Vec::with_capacity(found.len());
    for (name, path) in found {
        let len = std::fs::metadata(&path)
            .with_context(|| format!("Can't read {}", path.display()))?
            .len();
        total = total.saturating_add(len);
        if total > limits.max_bytes {
            return Err(failure(&ImportError::TooBig {
                file: name,
                what: format!("more than {} bytes", limits.max_bytes),
            }));
        }
        let bytes =
            std::fs::read(&path).with_context(|| format!("Can't read {}", path.display()))?;
        sources.push(Source::new(name, bytes));
    }
    Ok(sources)
}

/// Adds `(path relative to dir, file)` for every `.ktr` / `.kjb` file under
/// `dir`, sorted; hidden folders are skipped.
fn walk(dir: &Path, found: &mut Vec<(String, PathBuf)>) -> anyhow::Result<()> {
    let entries = ignore::WalkBuilder::new(dir)
        .standard_filters(false)
        .sort_by_file_name(std::cmp::Ord::cmp)
        .filter_entry(|e| e.depth() == 0 || !e.file_name().to_string_lossy().starts_with('.'))
        .build();
    for entry in entries {
        let entry = entry.with_context(|| format!("Can't read {}", dir.display()))?;
        let is_file = entry.file_type().is_some_and(|t| t.is_file());
        let ext = entry
            .path()
            .extension()
            .map(|e| e.to_string_lossy().to_ascii_lowercase());
        if !is_file || !matches!(ext.as_deref(), Some("ktr" | "kjb")) {
            continue;
        }
        let rel = entry.path().strip_prefix(dir).unwrap_or(entry.path());
        let name = rel
            .components()
            .map(|c| c.as_os_str().to_string_lossy())
            .collect::<Vec<_>>()
            .join("/");
        found.push((name, entry.into_path()));
    }
    Ok(())
}

/// Runs the engine's full check on every produced file and prints the
/// problems on `err`. Returns how many files have errors.
fn check(result: &Import, out_dir: &Path, err: &mut impl Write) -> anyhow::Result<usize> {
    let reg = Registry::builtin();
    let mut invalid = 0;
    for f in &result.files {
        let ds = if f.kind == FileKind::Connection {
            match smeltd_spec::connection::parse_connection_file(&f.content) {
                Ok(map) => smeltd_engine::connections::check_written(&map),
                Err(ds) => ds,
            }
        } else {
            reg.check_source(&f.content).1
        };
        render::issues(&out_dir.join(&f.path), &ds, err)?;
        if ds.has_errors() {
            invalid += 1;
        }
    }
    Ok(invalid)
}

/// Writes every file under `out_dir`. Nothing is written when one of them
/// exists and `overwrite` is off.
fn write_files(result: &Import, out_dir: &Path, overwrite: bool) -> anyhow::Result<()> {
    if !overwrite {
        let taken: Vec<String> = result
            .files
            .iter()
            .map(|f| out_dir.join(&f.path))
            .filter(|p| p.exists())
            .map(|p| p.display().to_string())
            .collect();
        if !taken.is_empty() {
            return Err(Failure::error(
                Exit::Failed,
                format!(
                    "Nothing was written: these files already exist. Pass --overwrite to replace them.\n  {}",
                    taken.join("\n  ")
                ),
            ));
        }
    }
    for f in &result.files {
        let path = out_dir.join(&f.path);
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)
                .with_context(|| format!("Can't create {}", dir.display()))?;
        }
        std::fs::write(&path, &f.content)
            .with_context(|| format!("Can't write {}", path.display()))?;
    }
    Ok(())
}

/// Text output: one line per file, every non-info report entry, then a
/// one-line summary.
fn print_text(result: &Import, opts: &Options<'_>, out: &mut impl Write) -> anyhow::Result<()> {
    let verb = if opts.dry_run { "would write" } else { "wrote" };
    for f in &result.files {
        writeln!(out, "{verb}  {}", opts.out_dir.join(&f.path).display())?;
    }
    for e in result
        .report
        .entries()
        .iter()
        .filter(|e| e.level != Level::Info)
    {
        entry(e, out)?;
    }
    let r = &result.report;
    writeln!(
        out,
        "{} converted, {} placeholder{}, {} warning{}",
        r.count(Code::Converted),
        r.count(Code::Placeholder),
        plural(r.count(Code::Placeholder)),
        r.entries()
            .iter()
            .filter(|e| e.level != Level::Info)
            .count(),
        plural(
            r.entries()
                .iter()
                .filter(|e| e.level != Level::Info)
                .count()
        ),
    )?;
    Ok(())
}

/// `"s"` unless `n` is 1.
fn plural(n: usize) -> &'static str {
    if n == 1 { "" } else { "s" }
}

/// Writes one report entry: level and message, then where, then the cause.
fn entry(e: &Entry, out: &mut impl Write) -> anyhow::Result<()> {
    let level = match e.level {
        Level::Info => "info",
        Level::Warning => "warning",
        Level::Error => "error",
    };
    writeln!(out, "{level}: {}", e.message)?;
    let mut place = e.source.clone();
    match (&e.step, &e.id) {
        (Some(s), Some(id)) => place.push_str(&format!(" (step \"{s}\", now {id})")),
        (Some(s), None) => place.push_str(&format!(" (step \"{s}\")")),
        _ => {}
    }
    writeln!(out, "  --> {place}")?;
    if let Some(d) = &e.detail {
        writeln!(out, "  cause: {d}")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
