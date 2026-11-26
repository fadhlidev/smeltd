//! A whole upload in one go: every source unpacked and converted, each
//! connection written once, and the pipelines and workflows that tasks run
//! pointed at the converted files of the same upload.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;
use smeltd_spec::model::Definition;

use crate::error::ImportError;
use crate::report::{Code, Entry, Level, Report};
use crate::upload::{self, Budget, Limits, Source};
use crate::{Converted, Import, OutputFile, convert_one, ids, paths, split};

/// Task types that run another definition, with the config key naming it
/// and the output extension it points at.
const RUNNERS: [(&str, &str, &str); 2] = [
    ("run_pipeline", "pipeline", ".pipeline.yaml"),
    ("run_workflow", "workflow", ".workflow.yaml"),
];

/// Converts every definition in `sources` (single files, ZIP archives,
/// repository exports) within `limits`. A file that can't be read is left
/// out and reported; the rest is still converted.
///
/// # Errors
/// An [`ImportError`] for the upload as a whole: unsafe paths, limits
/// crossed, unreadable archives, nothing to import, or every file failing
/// (the first failure is returned).
pub fn import(sources: Vec<Source>, limits: Limits) -> Result<Import, ImportError> {
    let upload = sources
        .first()
        .map_or_else(|| "upload".to_owned(), |s| s.path.clone());
    let mut report = Report::default();
    let mut budget = Budget::new(limits);
    let mut files = Vec::new();
    for src in sources {
        upload::unpack(src, &mut budget, &mut files, &mut report)?;
    }
    if files.is_empty() {
        return Err(ImportError::Empty { file: upload });
    }
    let mut converted = Vec::new();
    let mut first_error = None;
    let mut taken: BTreeMap<String, String> = BTreeMap::new();
    for f in files {
        match convert_one(&f.path, &f.bytes) {
            Ok(c) => {
                if let Some(other) = taken.get(&c.path) {
                    report.push(clash(&c.source, &c.path, other));
                    continue;
                }
                taken.insert(c.path.clone(), c.source.clone());
                converted.push(c);
            }
            Err(e) => {
                report.push(unreadable(&e));
                first_error.get_or_insert(e);
            }
        }
    }
    if converted.is_empty() {
        // Not empty: every file failed and the first failure was kept.
        return Err(first_error.unwrap_or(ImportError::Empty { file: upload }));
    }
    resolve(&mut converted);
    let mut out = Import {
        files: Vec::new(),
        report,
    };
    let mut connections = Vec::new();
    for c in converted {
        let Import { files, report } = c.finish()?;
        out.report.extend(report);
        for f in files {
            if f.kind == crate::FileKind::Connection {
                connections.push(f);
            } else {
                out.files.push(f);
            }
        }
    }
    dedupe(connections, &mut out);
    Ok(out)
}

/// Report entry for the source `source` whose output `path` another
/// source (`other`) already produces.
fn clash(source: &str, path: &str, other: &str) -> Entry {
    Entry::new(
        Level::Error,
        Code::Skipped,
        source,
        format!(
            "Not imported: {other} already becomes {path}. Rename one of them and import again."
        ),
    )
}

/// Report entry for a file of the upload that can't be read.
fn unreadable(e: &ImportError) -> Entry {
    let mut entry = Entry::new(
        Level::Error,
        Code::Skipped,
        e.file(),
        format!("Not imported: {e}"),
    );
    entry.detail = e.detail().map(str::to_owned);
    entry
}

/// Points every `run_pipeline` / `run_workflow` task at the converted file
/// of this upload it means, reporting the ones that name no file in it.
fn resolve(converted: &mut [Converted]) {
    let outputs: BTreeSet<String> = converted.iter().map(|c| c.path.clone()).collect();
    for c in converted.iter_mut() {
        let Definition::Workflow(w) = &mut c.definition else {
            continue;
        };
        let (dir, _) = split(&c.path);
        for t in &mut w.tasks {
            let Some((_, key, ext)) = RUNNERS.iter().find(|(ty, ..)| *ty == t.task_type) else {
                continue;
            };
            let Some(Value::String(target)) = t.config.get_mut(*key) else {
                continue;
            };
            if target.contains("${") {
                continue;
            }
            if paths::join(dir, target).is_some_and(|p| outputs.contains(&p)) {
                continue;
            }
            match by_name(&outputs, target, ext) {
                Some(found) => {
                    let new = paths::relative(dir, &found);
                    c.report.push(
                        Entry::new(
                            Level::Info,
                            Code::ChangedSetting,
                            &c.source,
                            format!("Now runs {new}, the converted file of the same name."),
                        )
                        .id(&t.id)
                        .detail(format!("was {target}")),
                    );
                    *target = new;
                }
                None => c.report.push(
                    Entry::new(
                        Level::Warning,
                        Code::UnresolvedReference,
                        &c.source,
                        format!(
                            "{target} is not part of this import. Import it too, or fix the path."
                        ),
                    )
                    .id(&t.id),
                ),
            }
        }
    }
}

/// The one output ending in `ext` whose file name matches `target`'s,
/// `None` when there is none or several.
fn by_name(outputs: &BTreeSet<String>, target: &str, ext: &str) -> Option<String> {
    let name = target.rsplit('/').next().unwrap_or(target);
    let stem = ids::slug(name.strip_suffix(ext).unwrap_or(name));
    let wanted = format!("{stem}{ext}");
    let mut found = outputs
        .iter()
        .filter(|p| p.rsplit('/').next() == Some(wanted.as_str()));
    let first = found.next()?;
    found.next().is_none().then(|| first.clone())
}

/// Adds every connection file once: the same file from several sources is
/// kept once, and when two sources disagree on it the first one wins.
fn dedupe(connections: Vec<OutputFile>, out: &mut Import) {
    let mut kept: BTreeMap<String, OutputFile> = BTreeMap::new();
    let mut order = Vec::new();
    for f in connections {
        match kept.get(&f.path) {
            None => {
                order.push(f.path.clone());
                kept.insert(f.path.clone(), f);
            }
            Some(first) if first.content == f.content => {}
            Some(first) => out.report.push(
                Entry::new(
                    Level::Warning,
                    Code::Skipped,
                    &f.source,
                    format!(
                        "Its connection {} differs from the one in {}; the first one was kept. Check both.",
                        f.path, first.source
                    ),
                )
                .detail(f.content),
            ),
        }
    }
    for path in order {
        if let Some(f) = kept.remove(&path) {
            out.files.push(f);
        }
    }
}

#[cfg(test)]
#[path = "batch_tests.rs"]
mod tests;
