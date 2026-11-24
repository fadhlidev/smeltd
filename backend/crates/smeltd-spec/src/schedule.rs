//! Schedule files: `schedules/<name>.yaml`, one pipeline or workflow run
//! on a cron pattern.
//!
//! ```yaml
//! path: flows/nightly.workflow.yaml
//! cron: "0 2 * * *"
//! timezone: Asia/Jakarta
//! env: prod
//! params: { DAY: yesterday }
//! timeout: 1h
//! overlap: skip      # or queue
//! misfire: run_once  # or skip
//! ```
//!
//! This module reads the file and checks what needs no clock; the server
//! checks the pattern and time zone when it plans the fires.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use smeltd_core::{Diagnostic, Diagnostics, KeyPath};
use utoipa::ToSchema;

use crate::timing::Span;

/// Folder of schedule files in a project.
pub const DIR: &str = "schedules";

/// What a due fire does while the schedule's previous run still goes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Overlap {
    /// Drop the fire: at most one run of the schedule at a time.
    #[default]
    Skip,
    /// Keep one fire waiting and start it once the previous run ended.
    Queue,
}

/// What fires missed while the server was down (or stalled) do.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Misfire {
    /// Run once for all of them, as soon as possible.
    #[default]
    RunOnce,
    /// Drop them and wait for the next fire.
    Skip,
}

/// One schedule file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct Schedule {
    /// Project path of the pipeline or workflow to run.
    pub path: String,
    /// Cron pattern: `minute hour day-of-month month day-of-week`, an
    /// optional leading seconds field, or a nickname like `@daily`.
    pub cron: String,
    /// IANA time zone the pattern is read in (default `UTC`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    /// Environment the run uses (`env/<name>.yaml`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<String>,
    /// Parameter values of the run.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[schema(value_type = Object)]
    pub params: BTreeMap<String, Value>,
    /// Longest the run may take.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, example = "1h")]
    pub timeout: Option<Span>,
    /// Whether it fires; a disabled schedule is kept but never runs.
    #[serde(default = "yes", skip_serializing_if = "is_true")]
    #[schema(default = true)]
    pub enabled: bool,
    /// Fires while the previous run still goes.
    #[serde(default, skip_serializing_if = "is_default")]
    pub overlap: Overlap,
    /// Fires missed while the server was down.
    #[serde(default, skip_serializing_if = "is_default")]
    pub misfire: Misfire,
}

/// Default of [`Schedule::enabled`].
const fn yes() -> bool {
    true
}

/// Leaves `enabled: true` out of written files.
#[allow(clippy::trivially_copy_pass_by_ref)] // serde passes a reference
const fn is_true(b: &bool) -> bool {
    *b
}

/// Leaves default policies out of written files.
fn is_default<T: Default + PartialEq>(v: &T) -> bool {
    *v == T::default()
}

/// Rules [`parse_schedule_file`] checks beyond the shape: a definition
/// path, an environment name and a timeout longer than 0.
pub fn check_schedule(s: &Schedule) -> Diagnostics {
    let mut out = Diagnostics::new();
    let at = |key: &str| KeyPath::root().key(key);
    let p = s.path.trim();
    if !(p.ends_with(".pipeline.yaml") || p.ends_with(".workflow.yaml")) {
        out.push(
            Diagnostic::error(format!(
                "\"{}\" isn't a pipeline or workflow. Give the project path of a *.pipeline.yaml or *.workflow.yaml file.",
                s.path
            ))
            .at_path(at("path")),
        );
    }
    if s.cron.trim().is_empty() {
        let d = Diagnostic::error("Give a cron pattern, e.g. \"0 2 * * *\" for 02:00 every day.");
        out.push(d.at_path(at("cron")));
    }
    if let Some(env) = s
        .env
        .as_deref()
        .filter(|e| !crate::connection::is_connection_name(e))
    {
        out.push(
            Diagnostic::error(format!(
                "\"{env}\" can't name an environment. Use letters, digits, \"_\" and \"-\", not starting with \"-\"."
            ))
            .at_path(at("env")),
        );
    }
    if s.timeout.is_some_and(|t| t.0.is_zero()) {
        let d = Diagnostic::error("\"timeout\" must be longer than 0.");
        out.push(d.at_path(at("timeout")));
    }
    out
}

/// Reads a schedule file. Every problem is reported with its line.
///
/// # Errors
/// Bad YAML, an empty file, unknown keys, wrong types, or a broken rule
/// (see [`check_schedule`]).
pub fn parse_schedule_file(src: &str) -> Result<Schedule, Diagnostics> {
    let Some(s) = crate::document::read_document::<Schedule>(src)? else {
        let d = Diagnostic::error("A schedule file needs at least \"path\" and \"cron\".");
        return Err(Diagnostics::from(d));
    };
    let mut problems = check_schedule(&s);
    if problems.is_empty() {
        Ok(s)
    } else {
        crate::source::fill_locations(src, &mut problems);
        Err(problems)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// A full file reads with every key; defaults fill the rest.
    #[test]
    fn reads_files() {
        let s = parse_schedule_file(
            "path: a/n.workflow.yaml\ncron: \"0 2 * * *\"\ntimezone: Asia/Jakarta\nenv: prod\nparams: { DAY: 1 }\ntimeout: 1h\nenabled: false\noverlap: queue\nmisfire: skip\n",
        )
        .expect("ok");
        assert_eq!(s.timezone.as_deref(), Some("Asia/Jakarta"));
        assert_eq!(s.params.get("DAY"), Some(&json!(1)));
        assert_eq!(s.timeout.map(|t| t.0.as_secs()), Some(3600));
        assert!(!s.enabled);
        assert_eq!((s.overlap, s.misfire), (Overlap::Queue, Misfire::Skip));
        let s = parse_schedule_file("path: p.pipeline.yaml\ncron: '@daily'\n").expect("short");
        assert!(s.enabled);
        assert_eq!((s.overlap, s.misfire), (Overlap::Skip, Misfire::RunOnce));
        assert_eq!((s.timezone, s.env, s.timeout), (None, None, None));
    }

    /// Writing leaves defaults out and reads back the same.
    #[test]
    fn round_trips() {
        let s = Schedule {
            path: "p.pipeline.yaml".into(),
            cron: "*/5 * * * *".into(),
            timezone: None,
            env: None,
            params: BTreeMap::new(),
            timeout: None,
            enabled: true,
            overlap: Overlap::Skip,
            misfire: Misfire::RunOnce,
        };
        // JSON is YAML too; the server writes files the same way via serde.
        let v = serde_json::to_value(&s).expect("json");
        assert_eq!(
            v,
            json!({ "path": "p.pipeline.yaml", "cron": "*/5 * * * *" })
        );
        let text = v.to_string();
        assert_eq!(parse_schedule_file(&text).expect("back"), s);
        let full = Schedule {
            timezone: Some("UTC".into()),
            env: Some("dev".into()),
            params: BTreeMap::from([("A".into(), json!("x: y"))]),
            timeout: Some(Span(std::time::Duration::from_secs(90))),
            enabled: false,
            overlap: Overlap::Queue,
            misfire: Misfire::Skip,
            ..s
        };
        let text = serde_json::to_string(&full).expect("json");
        assert_eq!(parse_schedule_file(&text).expect("back"), full);
    }

    /// Broken rules are all reported, each at its line.
    #[test]
    fn reports_rules() {
        let ds = parse_schedule_file("path: x.yaml\ncron: ' '\nenv: -bad\ntimeout: 0\n")
            .expect_err("bad");
        let lines: Vec<_> = ds.iter().map(|d| d.location.line).collect();
        assert_eq!(lines, [Some(1), Some(2), Some(3), Some(4)]);
        assert!(ds.iter().all(|d| d.is_error()));
    }

    /// Shape problems and empty files are refused.
    #[test]
    fn refuses_bad_shapes() {
        let ds = parse_schedule_file("path: p.pipeline.yaml\ncron: x\nwhen: now\n")
            .expect_err("unknown key");
        assert_eq!(ds.first_error().expect("e").location.line, Some(3));
        let ds = parse_schedule_file("path: p.pipeline.yaml\ncron: x\noverlap: wait\n")
            .expect_err("bad policy");
        assert_eq!(ds.first_error().expect("e").location.line, Some(3));
        let ds = parse_schedule_file("").expect_err("empty");
        assert!(ds.first_error().expect("e").summary.contains("\"cron\""));
        assert!(parse_schedule_file("cron: x\n").is_err());
    }
}
