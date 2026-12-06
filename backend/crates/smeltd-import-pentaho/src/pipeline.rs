//! One `.ktr` document to one Smeltd pipeline: steps become nodes, hops
//! become links (error hops `kind: error`), canvas positions go to
//! `layout`, notes stay notes and parameters stay parameters.

use std::collections::{BTreeMap, BTreeSet};

use roxmltree::{Document, Node as XmlNode};
use smeltd_spec::model::{Link, LinkKind, Movement, Node, Note, Pipeline};

use crate::convert::Ctx;
use crate::error::ImportError;
use crate::ids::Ids;
use crate::mapping::{self, MappingEntry, Status};
use crate::report::{Code, Entry, Level, Report};
use crate::{params, xml};

/// Root element of a pipeline file.
pub const ROOT: &str = "transformation";

/// Most source characters kept in a placeholder's note.
pub(crate) const NOTE_LIMIT: usize = 4000;

/// What one step turned into, kept until the links are known.
struct Built {
    /// The node.
    node: Node,
    /// Output port per target step name, set by the converter.
    ports: BTreeMap<String, String>,
    /// Port of links to targets not in `ports`.
    default_port: Option<String>,
    /// Named input per source step name, set by the converter.
    inputs: BTreeMap<String, String>,
    /// The source asked for round-robin output.
    distribute: bool,
}

/// Converts the pipeline document `doc` read from `source`. `fallback_name`
/// names the pipeline when the file doesn't.
///
/// # Errors
/// [`ImportError::WrongRoot`] when the document is not a pipeline.
pub fn convert(
    source: &str,
    doc: &Document<'_>,
    fallback_name: &str,
) -> Result<(Pipeline, Report), ImportError> {
    let root = doc.root_element();
    if !root.has_tag_name(ROOT) {
        return Err(ImportError::WrongRoot {
            file: source.to_owned(),
            expected: "pipeline",
            found: root.tag_name().name().to_owned(),
        });
    }
    let mut report = Report::default();
    let info = xml::child(root, "info");
    let name = info
        .and_then(|i| xml::trimmed(i, "name"))
        .unwrap_or(fallback_name)
        .to_owned();
    let description = info
        .and_then(|i| xml::trimmed(i, "description"))
        .map(str::to_owned);

    let mut ids = Ids::default();
    let mut built: Vec<Built> = Vec::new();
    let mut layout = BTreeMap::new();
    let mut notes = Vec::new();
    for step in xml::children(root, "step") {
        let step_name = xml::trimmed(step, "name").unwrap_or("step").to_owned();
        let id = ids.id(&step_name);
        if let Some(at) = position(step) {
            layout.insert(id.clone(), at);
        }
        let b = node(
            source,
            doc.input_text(),
            step,
            &step_name,
            &id,
            &mut report,
            &mut notes,
        );
        built.push(b);
    }
    let links = links(source, root, &ids, &built, &mut report);
    let mut nodes: Vec<Node> = Vec::with_capacity(built.len());
    for b in built {
        let mut n = b.node;
        // Round-robin only matters where one port feeds several links.
        let mut per_port: BTreeMap<Option<&str>, usize> = BTreeMap::new();
        for l in links
            .iter()
            .filter(|l| l.from == n.id && l.kind == LinkKind::Main)
        {
            *per_port.entry(l.port.as_deref()).or_default() += 1;
        }
        if b.distribute && per_port.values().any(|c| *c > 1) {
            n.movement = Movement::Distribute;
        }
        nodes.push(n);
    }
    notes.extend(source_notes(root));

    let declared = info.map(|i| params::declared(i)).unwrap_or_default();
    let mut used = BTreeSet::new();
    for n in &nodes {
        params::collect(&n.config, &mut used);
    }
    let params = params::merge(declared, &used);

    let pipeline = Pipeline {
        api_version: smeltd_spec::API_VERSION.to_owned(),
        name,
        description,
        tags: vec!["imported".to_owned()],
        params,
        timeout: None,
        execution_mode: Default::default(),
        nodes,
        links,
        layout,
        notes,
    };
    Ok((pipeline, report))
}

/// Converts one `<step>` into a node and reports what happened.
fn node(
    source: &str,
    text: &str,
    step: XmlNode<'_, '_>,
    step_name: &str,
    id: &str,
    report: &mut Report,
    notes: &mut Vec<Note>,
) -> Built {
    let plugin = xml::trimmed(step, "type").unwrap_or_default();
    let mut ctx = Ctx::new(step);
    let entry = mapping::node(plugin);
    if let Some(Status::Supported(f)) = entry.map(|e| e.status) {
        f(&mut ctx);
    }
    let node_type = match (entry, ctx.abandoned.take()) {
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
                    .step(step_name)
                    .id(id)
                    .detail(plugin),
            );
            e.smeltd_id
        }
        (entry, abandoned) => {
            let message = match (entry.map(|e| e.status), abandoned) {
                (_, Some(why)) => format!("Became a placeholder: {why}"),
                (Some(Status::Planned { phase }), _) => format!(
                    "Became a placeholder: its counterpart \"{}\" arrives in phase {phase}.",
                    entry.map_or("dummy", |e| e.smeltd_id)
                ),
                (Some(Status::Skip), _) => {
                    "Became a placeholder: this step type is retired and has no counterpart."
                        .to_owned()
                }
                _ => format!("Became a placeholder: step type \"{plugin}\" has no counterpart."),
            };
            report.push(
                Entry::new(Level::Warning, Code::Placeholder, source, message)
                    .step(step_name)
                    .id(id)
                    .detail(plugin),
            );
            notes.push(placeholder_note(text, step, step_name, plugin));
            // The settings are kept in the note; findings about them are moot.
            ctx.findings.clear();
            ctx.ports.clear();
            ctx.inputs.clear();
            ctx.default_port = None;
            "dummy"
        }
    };
    for f in ctx.findings.drain(..) {
        let mut e = Entry::new(f.level, f.code, source, f.message)
            .step(step_name)
            .id(id);
        e.detail = f.detail;
        report.push(e);
    }
    let copies = copies(&ctx, source, step_name, id, report);
    // The source sends batches round-robin unless told to copy.
    let distribute = ctx
        .trimmed("distribute")
        .is_none_or(|d| d.eq_ignore_ascii_case("y"));
    Built {
        node: Node {
            id: id.to_owned(),
            node_type: node_type.to_owned(),
            copies,
            movement: Movement::Copy,
            partition_by: Vec::new(),
            config: if node_type == "dummy" {
                BTreeMap::new()
            } else {
                ctx.config
            },
        },
        ports: ctx.ports,
        default_port: ctx.default_port,
        inputs: ctx.inputs,
        distribute,
    }
}

/// Number of copies of a step: a whole number ≥ 1, else 1 with a warning.
fn copies(ctx: &Ctx<'_, '_>, source: &str, step_name: &str, id: &str, report: &mut Report) -> u32 {
    match ctx.trimmed("copies") {
        None => 1,
        Some(t) => match t.parse::<u32>() {
            Ok(n) if n >= 1 => n,
            _ => {
                report.push(
                    Entry::new(
                        Level::Warning,
                        Code::ChangedSetting,
                        source,
                        "Setting \"copies\" was changed: it is not a fixed whole number, so 1 copy runs.",
                    )
                    .step(step_name)
                    .id(id)
                    .detail(format!("source value: {t}")),
                );
                1
            }
        },
    }
}

/// A sticky note next to a placeholder holding the source step, so nothing
/// of its settings is lost.
pub(crate) fn placeholder_note(
    text: &str,
    step: XmlNode<'_, '_>,
    step_name: &str,
    plugin: &str,
) -> Note {
    let raw = text.get(step.range()).unwrap_or_default();
    let mut raw: String = raw.chars().take(NOTE_LIMIT).collect();
    if raw.len() < text.get(step.range()).map_or(0, str::len) {
        raw.push_str("\n...");
    }
    let [x, y] = position(step).unwrap_or([0.0, 0.0]);
    Note {
        text: format!(
            "Placeholder \"{step_name}\" (source type {plugin}). Original settings:\n{raw}"
        ),
        at: [x, y + 60.0],
    }
}

/// Canvas position of a step, entry or note from `GUI/xloc`, `GUI/yloc`
/// (or plain `xloc`, `yloc`).
pub fn position(n: XmlNode<'_, '_>) -> Option<[f64; 2]> {
    let read = |k: &str| {
        xml::path_text(n, &["GUI", k])
            .or_else(|| xml::trimmed(n, k))
            .and_then(|t| t.parse::<f64>().ok())
    };
    Some([read("xloc")?, read("yloc")?])
}

/// The source's own notes, as sticky notes.
pub fn source_notes(root: XmlNode<'_, '_>) -> Vec<Note> {
    let Some(list) = xml::child(root, "notepads") else {
        return Vec::new();
    };
    xml::children(list, "notepad")
        .filter_map(|n| {
            let text = xml::text(n, "note")?.to_owned();
            Some(Note {
                text,
                at: position(n).unwrap_or([0.0, 0.0]),
            })
        })
        .collect()
}

/// Links from the `<order>` hops. Disabled hops and hops to unknown steps
/// are left out with a report entry; hops named in the error handling
/// become error links.
fn links(
    source: &str,
    root: XmlNode<'_, '_>,
    ids: &Ids,
    built: &[Built],
    report: &mut Report,
) -> Vec<Link> {
    let errors = error_hops(root);
    let mut out = Vec::new();
    let Some(order) = xml::child(root, "order") else {
        return out;
    };
    for hop in xml::children(order, "hop") {
        let from = xml::trimmed(hop, "from").unwrap_or_default();
        let to = xml::trimmed(hop, "to").unwrap_or_default();
        let (Some(from_id), Some(to_id)) = (ids.get(from), ids.get(to)) else {
            report.push(
                Entry::new(
                    Level::Warning,
                    Code::UnresolvedReference,
                    source,
                    format!("A link from \"{from}\" to \"{to}\" was left out: one of the steps doesn't exist."),
                ),
            );
            continue;
        };
        if xml::trimmed(hop, "enabled").is_some_and(|e| !e.eq_ignore_ascii_case("y")) {
            report.push(Entry::new(
                Level::Warning,
                Code::Skipped,
                source,
                format!("The disabled link from \"{from}\" to \"{to}\" was left out."),
            ));
            continue;
        }
        let is_error = errors.contains(&(from.to_owned(), to.to_owned()));
        let src = built.iter().find(|b| b.node.id == from_id);
        let dst = built.iter().find(|b| b.node.id == to_id);
        out.push(Link {
            from: from_id.to_owned(),
            to: to_id.to_owned(),
            port: (!is_error)
                .then(|| src.and_then(|b| b.ports.get(to).or(b.default_port.as_ref()).cloned()))
                .flatten(),
            input: dst.and_then(|b| b.inputs.get(from).cloned()),
            kind: if is_error {
                LinkKind::Error
            } else {
                LinkKind::Main
            },
        });
    }
    out
}

/// `(source, target)` step names of every enabled error hop.
fn error_hops(root: XmlNode<'_, '_>) -> BTreeSet<(String, String)> {
    let Some(list) = xml::child(root, "step_error_handling") else {
        return BTreeSet::new();
    };
    xml::children(list, "error")
        .filter(|e| xml::flag(*e, "is_enabled"))
        .filter_map(|e| {
            Some((
                xml::trimmed(e, "source_step")?.to_owned(),
                xml::trimmed(e, "target_step")?.to_owned(),
            ))
        })
        .collect()
}

#[cfg(test)]
mod tests;
