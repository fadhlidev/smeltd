//! One `.kjb` document to one Smeltd workflow: entries become tasks, hops
//! become edges (`always`, `on_success` or `on_failure`), canvas positions
//! go to `layout`, notes stay notes and parameters stay parameters.

use std::collections::{BTreeMap, BTreeSet};

use roxmltree::{Document, Node as XmlNode};
use smeltd_spec::model::{Edge, EdgeCondition, Note, Task, Workflow};

use crate::convert::Ctx;
use crate::error::ImportError;
use crate::ids::Ids;
use crate::mapping::{self, MappingEntry, Status};
use crate::pipeline::{placeholder_note, position, source_notes};
use crate::report::{Code, Entry, Level, Report};
use crate::{params, xml};

/// Root element of a workflow file.
pub const ROOT: &str = "job";

/// Converts the workflow document `doc` read from `source`. `fallback_name`
/// names the workflow when the file doesn't.
///
/// # Errors
/// [`ImportError::WrongRoot`] when the document is not a workflow.
pub fn convert(
    source: &str,
    doc: &Document<'_>,
    fallback_name: &str,
) -> Result<(Workflow, Report), ImportError> {
    let root = doc.root_element();
    if !root.has_tag_name(ROOT) {
        return Err(ImportError::WrongRoot {
            file: source.to_owned(),
            expected: "workflow",
            found: root.tag_name().name().to_owned(),
        });
    }
    let mut report = Report::default();
    let name = xml::trimmed(root, "name")
        .unwrap_or(fallback_name)
        .to_owned();
    let description = xml::trimmed(root, "description").map(str::to_owned);

    let mut ids = Ids::default();
    let mut tasks = Vec::new();
    let mut layout = BTreeMap::new();
    let mut notes = Vec::new();
    // Source element of each task, to report and keep what gets left out.
    let mut elements = BTreeMap::new();
    let mut start = None;
    for entry in xml::child(root, "entries")
        .into_iter()
        .flat_map(|l| xml::children(l, "entry"))
    {
        let entry_name = xml::trimmed(entry, "name").unwrap_or("task");
        let id = ids.id(&key(entry_name, xml::trimmed(entry, "nr")));
        if let Some(at) = position(entry) {
            layout.insert(id.clone(), at);
        }
        let task = task(
            source,
            doc.input_text(),
            entry,
            entry_name,
            &id,
            &mut report,
            &mut notes,
        );
        if task.task_type == "start" && start.is_none() {
            start = Some(id.clone());
        }
        elements.insert(id, entry);
        tasks.push(task);
    }
    let mut edges = edges(source, root, &ids, &mut report);
    if let Some(start) = &start {
        let reached = reachable(start, &edges);
        tasks.retain(|t| {
            if reached.contains(&t.id) {
                return true;
            }
            let entry_name = elements
                .get(&t.id)
                .and_then(|e| xml::trimmed(*e, "name"))
                .unwrap_or_default();
            report.push(
                Entry::new(
                    Level::Warning,
                    Code::Skipped,
                    source,
                    "Left out: no path leads to it from the start, so it never runs.",
                )
                .step(entry_name)
                .id(&t.id),
            );
            if let Some(e) = elements.get(&t.id) {
                let plugin = xml::trimmed(*e, "type").unwrap_or_default();
                notes.push(placeholder_note(doc.input_text(), *e, entry_name, plugin));
            }
            layout.remove(&t.id);
            false
        });
        edges.retain(|e| reached.contains(&e.from) && reached.contains(&e.to));
        let before = edges.len();
        // The start task runs once; nothing may lead back into it.
        edges.retain(|e| &e.to != start || &e.from == start);
        if edges.len() < before {
            report.push(Entry::new(
                Level::Warning,
                Code::Skipped,
                source,
                format!(
                    "Edges back into the start task \"{start}\" were left out; schedule the workflow to run it again."
                ),
            ));
        }
    } else if !tasks.is_empty() {
        report.push(Entry::new(
            Level::Error,
            Code::Skipped,
            source,
            "The workflow has no start entry; add a start task and connect it to the first task.",
        ));
    }
    fan_out(source, &tasks, &edges, &elements, &mut report);
    notes.extend(source_notes(root));

    let mut used = BTreeSet::new();
    for t in &tasks {
        params::collect(&t.config, &mut used);
    }
    let params = params::merge(params::declared(root), &used);

    let workflow = Workflow {
        api_version: smeltd_spec::API_VERSION.to_owned(),
        name,
        description,
        tags: vec!["imported".to_owned()],
        params,
        timeout: None,
        tasks,
        edges,
        layout,
        notes,
    };
    Ok((workflow, report))
}

/// The name an entry is known by in hops: its name, plus its copy number
/// when the same entry is drawn more than once.
fn key(name: &str, nr: Option<&str>) -> String {
    match nr {
        None | Some("0") => name.to_owned(),
        Some(n) => format!("{name} {n}"),
    }
}

/// Converts one `<entry>` into a task and reports what happened.
fn task(
    source: &str,
    text: &str,
    entry: XmlNode<'_, '_>,
    entry_name: &str,
    id: &str,
    report: &mut Report,
    notes: &mut Vec<Note>,
) -> Task {
    let plugin = xml::trimmed(entry, "type").unwrap_or_default();
    let mut ctx = Ctx::new(entry);
    let found = mapping::task(plugin);
    if let Some(Status::Supported(f)) = found.map(|e| e.status) {
        f(&mut ctx);
    }
    let task_type = match (found, ctx.abandoned.take()) {
        (
            Some(
                e @ MappingEntry {
                    status: Status::Supported(_),
                    ..
                },
            ),
            None,
        ) => {
            report.push(
                Entry::new(Level::Info, Code::Converted, source, "Converted.")
                    .step(entry_name)
                    .id(id)
                    .detail(plugin),
            );
            ctx.retype.unwrap_or(e.smeltd_id)
        }
        (found, abandoned) => {
            let message = match (found.map(|e| e.status), abandoned) {
                (_, Some(why)) => format!("Became a placeholder: {why}"),
                (Some(Status::Planned { phase }), _) => format!(
                    "Became a placeholder: its counterpart \"{}\" arrives in phase {phase}.",
                    found.map_or("dummy", |e| e.smeltd_id)
                ),
                (Some(Status::Skip), _) => {
                    "Became a placeholder: this entry type is retired and has no counterpart."
                        .to_owned()
                }
                _ => format!("Became a placeholder: entry type \"{plugin}\" has no counterpart."),
            };
            report.push(
                Entry::new(Level::Warning, Code::Placeholder, source, message)
                    .step(entry_name)
                    .id(id)
                    .detail(plugin),
            );
            notes.push(placeholder_note(text, entry, entry_name, plugin));
            // The settings are kept in the note; findings about them are moot.
            ctx.findings.clear();
            ctx.each_record = false;
            "dummy"
        }
    };
    for f in ctx.findings.drain(..) {
        let mut e = Entry::new(f.level, f.code, source, f.message)
            .step(entry_name)
            .id(id);
        e.detail = f.detail;
        report.push(e);
    }
    let placeholder = task_type == "dummy";
    Task {
        id: id.to_owned(),
        task_type: task_type.to_owned(),
        for_each_record: ctx.each_record,
        timeout: None,
        retry: None,
        config: if placeholder {
            BTreeMap::new()
        } else {
            ctx.config
        },
    }
}

/// Edges from the `<hops>`. Disabled hops and hops to unknown entries are
/// left out with a report entry.
fn edges(source: &str, root: XmlNode<'_, '_>, ids: &Ids, report: &mut Report) -> Vec<Edge> {
    let mut out = Vec::new();
    for hop in xml::child(root, "hops")
        .into_iter()
        .flat_map(|l| xml::children(l, "hop"))
    {
        let from = key(
            xml::trimmed(hop, "from").unwrap_or_default(),
            xml::trimmed(hop, "from_nr"),
        );
        let to = key(
            xml::trimmed(hop, "to").unwrap_or_default(),
            xml::trimmed(hop, "to_nr"),
        );
        let (Some(from_id), Some(to_id)) = (ids.get(&from), ids.get(&to)) else {
            report.push(Entry::new(
                Level::Warning,
                Code::UnresolvedReference,
                source,
                format!(
                    "An edge from \"{from}\" to \"{to}\" was left out: one of the entries doesn't exist."
                ),
            ));
            continue;
        };
        if !xml::trimmed(hop, "enabled").is_none_or(|e| e.eq_ignore_ascii_case("y")) {
            report.push(Entry::new(
                Level::Warning,
                Code::Skipped,
                source,
                format!("The disabled edge from \"{from}\" to \"{to}\" was left out."),
            ));
            continue;
        }
        let when = if xml::flag(hop, "unconditional") {
            EdgeCondition::Always
        } else if xml::trimmed(hop, "evaluation").is_some_and(|e| e.eq_ignore_ascii_case("n")) {
            EdgeCondition::OnFailure
        } else {
            EdgeCondition::OnSuccess
        };
        out.push(Edge {
            from: from_id.to_owned(),
            to: to_id.to_owned(),
            when,
        });
    }
    out
}

/// Ids of every task reachable from `start` along `edges`.
fn reachable(start: &str, edges: &[Edge]) -> BTreeSet<String> {
    let mut seen = BTreeSet::from([start.to_owned()]);
    let mut todo = vec![start];
    while let Some(at) = todo.pop() {
        for e in edges.iter().filter(|e| e.from == at) {
            if seen.insert(e.to.clone()) {
                todo.push(e.to.as_str());
            }
        }
    }
    seen
}

/// Reports entries that ran the tasks after them one at a time: Smeltd
/// starts every task an edge leads to side by side.
fn fan_out(
    source: &str,
    tasks: &[Task],
    edges: &[Edge],
    elements: &BTreeMap<String, XmlNode<'_, '_>>,
    report: &mut Report,
) {
    for t in tasks {
        let Some(e) = elements.get(&t.id) else {
            continue;
        };
        // Success and failure edges never fire together; count per outcome.
        let fired = |other: EdgeCondition| {
            edges
                .iter()
                .filter(|x| x.from == t.id && x.when != other)
                .count()
        };
        let together = fired(EdgeCondition::OnFailure).max(fired(EdgeCondition::OnSuccess));
        if together > 1 && !xml::flag(*e, "parallel") {
            report.push(
                Entry::new(
                    Level::Warning,
                    Code::ChangedSetting,
                    source,
                    "The tasks after it now run side by side instead of one after another.",
                )
                .step(xml::trimmed(*e, "name").unwrap_or_default())
                .id(&t.id),
            );
        }
    }
}

#[cfg(test)]
mod tests;
