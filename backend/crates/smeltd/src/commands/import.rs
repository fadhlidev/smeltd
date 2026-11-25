//! `smeltd import`: converts `.ktr` / `.kjb` files into Smeltd definition
//! files and prints what changed on the way. All conversion lives in the
//! `smeltd-import-pentaho` crate; this module only reads, writes and prints.

use std::io::Write;
use std::path::Path;

use anyhow::Context;
use smeltd_engine::Registry;
use smeltd_import_pentaho::{Code, Entry, Import, Level, import_file};

use crate::exit::{Exit, Failure};
use crate::render;

/// What `smeltd import` was asked to do.
pub(super) struct Options<'a> {
    /// Source file.
    pub input: &'a Path,
    /// Folder the files go to.
    pub out_dir: &'a Path,
    /// Only print what would be written.
    pub dry_run: bool,
    /// Replace files that already exist.
    pub overwrite: bool,
    /// Print JSON instead of text.
    pub json: bool,
}

/// Converts `opts.input`, checks every produced file with the engine,
/// writes them (unless `dry_run`) and prints the report.
///
/// # Errors
/// Exit 1 when the input can't be read or imported, or an output file
/// exists without `overwrite`; exit 2 when the import worked but has
/// placeholders, warnings or files the engine rejects.
pub(super) fn import(
    opts: &Options<'_>,
    out: &mut impl Write,
    err: &mut impl Write,
) -> anyhow::Result<()> {
    let bytes = std::fs::read(opts.input)
        .with_context(|| format!("Can't read {}", opts.input.display()))?;
    let name = opts.input.file_name().map_or_else(
        || opts.input.display().to_string(),
        |n| n.to_string_lossy().into_owned(),
    );
    let result = import_file(&name, &bytes).map_err(|e| {
        let msg = e.to_string();
        match e.detail() {
            Some(d) => Failure::error(Exit::Failed, format!("{msg}\n  cause: {d}")),
            None => Failure::error(Exit::Failed, msg),
        }
    })?;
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

/// Runs the engine's full check on every produced file and prints the
/// problems on `err`. Returns how many files have errors.
fn check(result: &Import, out_dir: &Path, err: &mut impl Write) -> anyhow::Result<usize> {
    let reg = Registry::builtin();
    let mut invalid = 0;
    for f in &result.files {
        let (_, ds) = reg.check_source(&f.content);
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
