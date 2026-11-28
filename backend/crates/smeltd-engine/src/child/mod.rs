//! Definitions run by a step of another one: `run_pipeline`, `run_workflow`,
//! sub-pipelines and executors. They all find the file the same way, check
//! it is the right kind, refuse loops, and hand down values the same way, so
//! that logic lives here once.
//!
//! A child runs under a copy of the parent's [`RunContext`]: same run id,
//! secrets and set values (values set in the child stay set for the rest of
//! the run), its own folder for relative file names, and the parent's
//! `params:` on top of the given values ([`params`]).

pub(crate) mod params;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use serde_json::Value;
use smeltd_core::{Diagnostic, Error};
use smeltd_spec::Definition;

use crate::registry::Registry;
use crate::vars::{Prepared, RunContext};

/// Definitions a run may nest before it is stopped; deeper than this is
/// almost surely a loop through generated file names.
pub(crate) const MAX_DEPTH: usize = 32;

/// Which kind of definition a step runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// A `*.pipeline.yaml`.
    Pipeline,
    /// A `*.workflow.yaml`.
    Workflow,
}

impl Kind {
    /// `"pipeline"` or `"workflow"`, as in messages.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Pipeline => "pipeline",
            Self::Workflow => "workflow",
        }
    }

    /// `"Pipeline"` or `"Workflow"`, to start a sentence.
    pub(crate) fn title(self) -> &'static str {
        match self {
            Self::Pipeline => "Pipeline",
            Self::Workflow => "Workflow",
        }
    }

    /// Kind of `def`.
    fn of(def: &Definition) -> Self {
        match def {
            Definition::Pipeline(_) => Self::Pipeline,
            Definition::Workflow(_) => Self::Workflow,
        }
    }
}

/// A child definition read and checked, not prepared yet. Loading once and
/// preparing per run lets executors run the same file many times without
/// reading it again.
#[derive(Debug, Clone)]
pub(crate) struct Child {
    /// The file name as written in the parent's config, for messages.
    pub file: Arc<str>,
    /// What the child runs under, before its own params are added.
    ctx: RunContext,
    /// The definition as read from the file.
    pub def: Definition,
}

impl Child {
    /// Reads `file` (relative to `run`'s folder) and checks it is a `kind`
    /// definition that doesn't already run in this run. `step` is the parent
    /// step's type, for messages (`run_pipeline only runs pipelines.`).
    ///
    /// # Errors
    /// The file can't be read, is the wrong kind, isn't valid, runs itself,
    /// or nests deeper than [`MAX_DEPTH`].
    pub fn load(
        registry: &Registry,
        run: &RunContext,
        file: &str,
        kind: Kind,
        step: &str,
    ) -> Result<Self, Diagnostic> {
        Self::open(run, file, kind, step, Some(registry))
    }

    /// [`Child::load`] checking structure and links only, not step configs:
    /// for templates whose configs are filled in before they run, which
    /// [`Child::prepare`] then checks in full.
    ///
    /// # Errors
    /// As [`Child::load`], except for config problems.
    pub fn load_template(
        run: &RunContext,
        file: &str,
        kind: Kind,
        step: &str,
    ) -> Result<Self, Diagnostic> {
        Self::open(run, file, kind, step, None)
    }

    /// Shared body of [`Child::load`] and [`Child::load_template`]; step
    /// configs are checked when `registry` is given.
    ///
    /// # Errors
    /// As [`Child::load`].
    fn open(
        run: &RunContext,
        file: &str,
        kind: Kind,
        step: &str,
        registry: Option<&Registry>,
    ) -> Result<Self, Diagnostic> {
        let path = run.locate(file)?;
        let src = std::fs::read_to_string(&path).map_err(|e| {
            Diagnostic::error(format!(
                "Can't read the {} file \"{file}\": {e}",
                kind.name()
            ))
            .with_detail(format!("{}: {e}", path.display()))
        })?;
        // Canonical so `a/../x` and `x` are the same file; read above, so it
        // exists.
        let key = path.canonicalize().unwrap_or_else(|_| path.clone());
        if run.is_running(&key) {
            return Err(Diagnostic::error(format!(
                "\"{file}\" runs itself, directly or through other files. Remove the loop."
            ))
            .with_detail(format!("{} is already running", key.display())));
        }
        if run.depth() >= MAX_DEPTH {
            return Err(Diagnostic::error(format!(
                "\"{file}\" is nested more than {MAX_DEPTH} levels deep. Flatten the chain of files."
            ))
            .with_detail(format!("nesting depth {} reached", run.depth())));
        }
        let def = match registry {
            Some(r) => r.load(&src),
            None => Definition::from_yaml(&src),
        }
        .map_err(|e| cant_run(kind, file, &e))?;
        let found = Kind::of(&def);
        if found != kind {
            return Err(Diagnostic::error(format!(
                "\"{file}\" is a {}; {step} only runs {}s.",
                found.name(),
                kind.name()
            ))
            .with_detail(format!("{step} target is not a {}", kind.name())));
        }
        let dir = path.parent().unwrap_or(Path::new("")).to_path_buf();
        let ctx = run.clone().with_definition_dir(dir).running_file(key);
        Ok(Self {
            file: file.into(),
            ctx,
            def,
        })
    }

    /// Fills in the child's `${...}` references with `params` added to the
    /// values given to the run, and returns the context it runs under with
    /// the expanded definition.
    ///
    /// # Errors
    /// A missing parameter, a reference without a value, or an expanded
    /// config that doesn't fit, worded as "<Kind> "file" can't run: ...".
    pub fn prepare(
        &self,
        registry: &Registry,
        params: BTreeMap<String, Value>,
    ) -> Result<(RunContext, Prepared), Diagnostic> {
        let ctx = if params.is_empty() {
            self.ctx.clone()
        } else {
            self.ctx.clone().with_more_params(params)
        };
        let ready = crate::prepare(registry, &self.def, &ctx)
            .map_err(|e| cant_run(Kind::of(&self.def), &self.file, &e))?;
        Ok((ctx, ready))
    }

    /// Folder relative names in the child start from.
    #[cfg(test)]
    pub fn dir(&self) -> Option<&Path> {
        self.ctx.base_dir()
    }
}

/// "<Kind> "file" can't run: <first problem>", with its detail.
fn cant_run(kind: Kind, file: &str, e: &Error) -> Diagnostic {
    let (summary, detail) = first_problem(e);
    Diagnostic::error(format!("{} \"{file}\" can't run: {summary}", kind.title()))
        .with_detail(detail)
}

/// Summary and detail of the first problem in `e`.
pub(crate) fn first_problem(e: &Error) -> (String, String) {
    match e {
        Error::InvalidDefinition(ds) => ds.first_error().map_or_else(
            || (e.to_string(), e.to_string()),
            |d| (d.summary.clone(), d.detail.clone().unwrap_or_default()),
        ),
        other => (other.to_string(), other.to_string()),
    }
}

#[cfg(test)]
mod tests;
