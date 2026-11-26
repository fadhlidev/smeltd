//! Converters of the workflow tasks that steer a run: `start`, `success`,
//! `abort`, `wait_for`, `run_pipeline`, `run_workflow`, `set_variables`
//! and `shell`.

use serde_json::{Map, Value};

use super::context::settable;
use super::files::drop_flags;
use crate::convert::Ctx;
use crate::{ids, vars, xml};

/// Longest wait `wait_for` accepts: one week, in seconds.
const MAX_WAIT: f64 = 7.0 * 24.0 * 3600.0;

/// Begin marker or no-op: `start` when it starts the workflow, else
/// `dummy`. Repeating and schedules are set outside the workflow.
pub fn special(c: &mut Ctx<'_, '_>) {
    if !c.flag("start") {
        c.retype = Some("dummy");
        return;
    }
    if c.flag("repeat") {
        c.dropped("repeat", "schedule the workflow to run it again.");
    }
    if c.trimmed("schedulerType").is_some_and(|t| t != "0") {
        c.dropped(
            "schedulerType",
            "schedules are set outside the workflow file.",
        );
    }
}

/// `success`: no settings.
pub fn success(_: &mut Ctx<'_, '_>) {}

/// `abort`: the message shown in the run report.
pub fn abort(c: &mut Ctx<'_, '_>) {
    if c.trimmed("message").is_some() {
        c.copy_text("message", "message");
    }
}

/// `wait_for`: the wait in seconds from the amount and its unit (0 seconds,
/// 1 minutes, else hours).
pub fn delay(c: &mut Ctx<'_, '_>) {
    let Some(raw) = c.trimmed("maximumTimeout") else {
        return c.give_up("it sets no time to wait.");
    };
    let Ok(amount) = raw.parse::<f64>() else {
        return c.give_up(&format!(
            "its wait \"{raw}\" is not a fixed number of seconds."
        ));
    };
    let unit = match c.trimmed("scaletime") {
        None | Some("0") => 1.0,
        Some("1") => 60.0,
        Some(_) => 3600.0,
    };
    let seconds = amount * unit;
    if !(0.0..=MAX_WAIT).contains(&seconds) {
        return c.give_up("it waits less than nothing or longer than a week.");
    }
    c.set("seconds", seconds);
}

/// `run_pipeline`: the pipeline file the source names, as its converted
/// `*.pipeline.yaml` next to this workflow.
pub fn run_pipeline(c: &mut Ctx<'_, '_>) {
    child(c, "pipeline", "transname", "ktr");
}

/// `run_workflow`: the workflow file the source names, as its converted
/// `*.workflow.yaml` next to this workflow.
pub fn run_workflow(c: &mut Ctx<'_, '_>) {
    child(c, "workflow", "jobname", "kjb");
}

/// Shared part of [`run_pipeline`] and [`run_workflow`]: sets `key` to the
/// converted file. `name_tag` holds the name in a repository, `ext` is the
/// source extension.
fn child(c: &mut Ctx<'_, '_>, key: &str, name_tag: &str, ext: &str) {
    let by_name = c
        .trimmed("specification_method")
        .is_some_and(|m| m == "rep_name");
    let path = match (c.trimmed("filename"), c.trimmed(name_tag)) {
        (Some(f), _) if !by_name => f.to_owned(),
        (_, Some(name)) => {
            let dir = c.trimmed("directory").unwrap_or_default();
            let dir = dir.trim_matches('/');
            let path = if dir.is_empty() {
                name.to_owned()
            } else {
                format!("{dir}/{name}")
            };
            c.changed(
                "directory",
                "the repository path is read as a file path next to this workflow",
                Some(&path),
            );
            path
        }
        _ => return c.give_up(&format!("it names no {key} file.")),
    };
    c.set(key, reference(&path, ext, key));
    if c.flag("exec_per_row") {
        c.each_record = true;
    }
    drop_flags(
        c,
        c.node,
        &["arg_from_previous", "params_from_previous", "set_logfile"],
        "the child gets this run's values; set them with set_variables first.",
    );
    let passed = xml::child(c.node, "parameters")
        .is_some_and(|p| xml::children(p, "parameter").any(|p| xml::trimmed(p, "name").is_some()));
    if passed {
        c.dropped(
            "parameters",
            "the child gets this run's values; set them with set_variables first.",
        );
    }
    if has_arguments(c.node) {
        c.dropped("arguments", "the child takes no arguments.");
    }
    if c.trimmed("wait_until_finished").is_some_and(|w| w != "Y") {
        c.dropped(
            "wait_until_finished",
            "the task waits for the child to end.",
        );
    }
}

/// Whether the entry passes any `argumentN` value.
fn has_arguments(n: roxmltree::Node<'_, '_>) -> bool {
    n.children().any(|a| {
        a.tag_name().name().starts_with("argument")
            && a.text().is_some_and(|t| !t.trim().is_empty())
    }) || xml::child(n, "arguments").is_some_and(|a| {
        a.children()
            .any(|x| x.text().is_some_and(|t| !t.trim().is_empty()))
    })
}

/// The converted file of the source path `raw`: same folder, stem made a
/// slug like the importer names it, extension `.<kind>.yaml`. A stem
/// holding a variable is kept as written.
pub fn reference(raw: &str, ext: &str, kind: &str) -> String {
    let path = vars::rewrite(raw).replace('\\', "/");
    let (dir, file) = path
        .rfind('/')
        .map_or(("", path.as_str()), |i| (&path[..=i], &path[i + 1..]));
    let stem = match file.rsplit_once('.') {
        Some((s, e)) if e.eq_ignore_ascii_case(ext) => s,
        _ => file,
    };
    let stem = if stem.contains("${") {
        stem.to_owned()
    } else {
        ids::slug(stem)
    };
    format!("{dir}{stem}.{kind}.yaml")
}

/// `set_variables`: one `{ name, value }` per source line. Values keep
/// their `${...}` references only when the source fills them in.
pub fn set_values(c: &mut Ctx<'_, '_>) {
    let replace = c.flag("replacevars");
    let mut out = Vec::new();
    if let Some(list) = xml::child(c.node, "fields") {
        for f in xml::children(list, "field") {
            let Some(raw) = xml::trimmed(f, "variable_name") else {
                continue;
            };
            let name = vars::clean_name(raw);
            if let Err(why) = settable(&name) {
                return c.give_up(&format!("variable \"{raw}\" {why}"));
            }
            if name != raw {
                c.changed(
                    "variable_name",
                    &format!("\"{raw}\" is set as \"{name}\""),
                    None,
                );
            }
            match xml::trimmed(f, "variable_type") {
                None | Some("JVM" | "ROOT_JOB") => {}
                Some(scope) => c.changed(
                    "variable_type",
                    &format!("\"{name}\" is kept for the rest of the run"),
                    Some(scope),
                ),
            }
            let text = xml::text(f, "variable_value").unwrap_or_default();
            let value = if replace {
                vars::rewrite(text)
            } else {
                // `$${` keeps a `${` as text instead of a variable reference.
                text.replace("${", "$${")
            };
            let mut m = Map::new();
            m.insert("name".into(), name.into());
            m.insert("value".into(), value.into());
            out.push(Value::Object(m));
        }
    }
    let from_file = c.trimmed("filename").is_some();
    if out.is_empty() {
        return c.give_up(if from_file {
            "it reads its variables from a file."
        } else {
            "it sets no variables."
        });
    }
    if from_file {
        c.dropped("filename", "variables are not read from a file.");
    }
    c.set("variables", out);
}

/// `shell`: the inline script or the script file, and its folder.
/// Arguments have no counterpart, so a script that takes them gives up.
pub fn shell(c: &mut Ctx<'_, '_>) {
    if c.flag("arg_from_previous") || has_arguments(c.node) {
        return c.give_up("it passes arguments to the script.");
    }
    if c.flag("insertScript") {
        let Some(script) = c.text("script").filter(|s| !s.trim().is_empty()) else {
            return c.give_up("its script is empty.");
        };
        c.set("script", vars::rewrite(script));
    } else {
        let Some(file) = c.trimmed("filename") else {
            return c.give_up("it names no script.");
        };
        c.set("file", vars::rewrite(file));
    }
    if c.trimmed("work_directory").is_some() {
        c.copy_text("work_directory", "dir");
    }
    if c.flag("exec_per_row") {
        c.each_record = true;
    }
    drop_flags(
        c,
        c.node,
        &["set_logfile"],
        "the script's output goes to the run log.",
    );
}

#[cfg(test)]
#[path = "flow_tests.rs"]
mod tests;
