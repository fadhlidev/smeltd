//! `smeltd preview`: shows the first records one node of a pipeline sends,
//! as a table, JSON or CSV on stdout. Only the node and what feeds it run.

use std::io::Write;
use std::path::Path;

use anyhow::Context;
use arrow_array::RecordBatch;
use smeltd_core::Error;
use smeltd_engine::Registry;
use smeltd_engine::preview::{Preview, PreviewRequest};

use super::{RunOptions, definition_dir};
use crate::cli::PreviewFormat;
use crate::exit::{Exit, Failure};
use crate::render;

/// Loads pipeline `file`, previews `req` with the values from `opts` and
/// writes the records in `format` to `out`. A note on `err` says whether
/// more records exist. Ctrl-C stops it.
///
/// # Errors
/// Problems in the file or request (exit 2), a node failing (exit 1), or
/// Ctrl-C (exit 130).
pub(super) async fn run(
    file: &Path,
    opts: &RunOptions,
    req: &PreviewRequest,
    format: PreviewFormat,
    out: &mut impl Write,
    err: &mut impl Write,
) -> anyhow::Result<()> {
    let ctx = opts
        .context_or_fail(err)?
        .with_definition_dir(definition_dir(file));
    let cancel = tokio_util::sync::CancellationToken::new();
    let on_ctrl_c = cancel.clone();
    let ctrl_c = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            on_ctrl_c.cancel();
        }
    });
    let src = std::fs::read_to_string(file);
    let result = match src {
        Ok(src) => {
            let registry = Registry::builtin();
            match registry.load(&src) {
                Ok(def) => smeltd_engine::preview::preview(&registry, &def, &ctx, req, &cancel)
                    .await
                    .map_err(|e| super::run::with_lines(e, &src)),
                Err(e) => Err(e),
            }
        }
        Err(e) => Err(e.into()),
    };
    ctrl_c.abort();
    match result {
        Ok(p) => show(file, &p, req, format, out, err),
        Err(Error::InvalidDefinition(ds)) => {
            render::issues(file, &ds, err)?;
            let msg = format!(
                "{} can't be previewed: {}",
                file.display(),
                render::counts(&ds)
            );
            Err(Failure::error(Exit::Invalid, msg))
        }
        Err(e) => Err(e).with_context(|| format!("Can't preview {}", file.display())),
    }
}

/// Writes the outcome of preview `p`: the records, or why there are none.
fn show(
    file: &Path,
    p: &Preview,
    req: &PreviewRequest,
    format: PreviewFormat,
    out: &mut impl Write,
    err: &mut impl Write,
) -> anyhow::Result<()> {
    if p.cancelled {
        let msg = format!("Preview of {} was cancelled.", file.display());
        return Err(Failure::error(Exit::Cancelled, msg));
    }
    if let Some(d) = p.failure() {
        render::issues(file, &std::iter::once(d.clone()).collect(), err)?;
        let msg = format!("Preview of {} failed: {}", file.display(), d.summary);
        return Err(Failure::error(Exit::Failed, msg));
    }
    write_records(&p.batches, format, out)?;
    let rows = p.rows();
    let what = if req.errors {
        "error records"
    } else {
        "records"
    };
    let note = if p.complete {
        format!("{rows} {what} from node \"{}\" (all of them).", req.node)
    } else {
        format!(
            "First {rows} {what} from node \"{}\"; there are more (raise --limit).",
            req.node
        )
    };
    writeln!(err, "{note}")?;
    Ok(())
}

/// Writes `batches` to `out` in `format`. JSON is one array of objects
/// with nulls kept so every record shows every field; CSV has a header.
///
/// # Errors
/// A value can't be formatted, or writing fails.
fn write_records(
    batches: &[RecordBatch],
    format: PreviewFormat,
    out: &mut impl Write,
) -> anyhow::Result<()> {
    match format {
        PreviewFormat::Table => {
            writeln!(
                out,
                "{}",
                arrow_cast::pretty::pretty_format_batches(batches)?
            )?;
        }
        PreviewFormat::Json => {
            let mut w = arrow_json::WriterBuilder::new()
                .with_explicit_nulls(true)
                .build::<_, arrow_json::writer::JsonArray>(&mut *out);
            for b in batches {
                w.write(b)?;
            }
            w.finish()?;
            drop(w);
            writeln!(out)?;
        }
        PreviewFormat::Csv => {
            let mut w = arrow_csv::WriterBuilder::new()
                .with_header(true)
                .build(&mut *out);
            for b in batches {
                w.write(b)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
