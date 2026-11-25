//! Body of `POST /api/v1/runs` and how it becomes a checked, ready run.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use smeltd_engine::debug::{Breakpoint, Debugger};
use smeltd_engine::secrets::{Secrets, StoreLocation};
use smeltd_engine::{Ready, Registry, RunContext};
use smeltd_spec::Definition;
use smeltd_spec::timing::Span;

use utoipa::ToSchema;

use crate::error::ApiError;
use crate::files::Files;

/// What to run and with which values.
#[derive(Debug, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct RunRequest {
    /// Project-relative definition file to run (e.g. `flows/a.pipeline.yaml`).
    #[serde(default)]
    pub path: Option<String>,
    /// YAML of a definition that isn't saved, e.g. a Studio draft. Relative
    /// file names in its steps start at the project folder, or at the folder
    /// of `path` when both are given (the draft of that file, which needn't
    /// exist yet; the run is recorded under `path`).
    #[serde(default)]
    pub definition: Option<String>,
    /// Values for `${NAME}`, like `smeltd run --param`; converted to each
    /// parameter's declared type.
    #[serde(default)]
    #[schema(value_type = Object)]
    pub params: BTreeMap<String, Value>,
    /// Environment to use: reads `env/<NAME>.yaml` of the project.
    #[serde(default)]
    pub env: Option<String>,
    /// Longest the run may take (`"30m"`, `"1h 30m"` or seconds), like
    /// `smeltd run --timeout`; wins over the definition's `timeout:`.
    #[serde(default)]
    #[schema(value_type = Option<String>, example = "5m")]
    pub timeout: Option<Span>,
    /// Pause the run when a pipeline node is about to send records matching
    /// a condition, at most one per node: `[{ "step": "adults", "condition":
    /// { "field": "age", "op": "gt", "value": 100 } }]`. The run then shows
    /// as `paused` until `POST /runs/{id}/resume`.
    #[serde(default)]
    #[schema(value_type = Vec<Object>)]
    pub breakpoints: Vec<Breakpoint>,
    /// Run it on a worker that has every one of these labels (see `GET
    /// /workers`) instead of on this server; it waits as `queued` until
    /// one takes it. Can't be combined with `breakpoints`.
    #[serde(default)]
    pub labels: Vec<String>,
}

/// What a run was asked with, kept in its history so it can be read
/// back and started again. The definition text is kept apart.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct RunMeta {
    /// Project file it ran, absent for an inline definition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// Environment it ran with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<String>,
    /// Values given for `${NAME}`, as sent.
    #[serde(default)]
    #[schema(value_type = Object)]
    pub params: BTreeMap<String, Value>,
    /// Run-wide timeout it was given.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, example = "5m")]
    pub timeout: Option<Span>,
    /// Schedule that started it (`schedules/<name>.yaml`); absent for runs
    /// started by hand.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<String>,
    /// Run this one started again (`POST /runs/{id}/rerun`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rerun_of: Option<String>,
    /// Labels a worker needed to take it; empty: it ran on the server.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
}

/// A request turned into everything a run needs.
pub struct Prepared {
    /// Run id (UUID v7), also `${run.id}`.
    pub run_id: String,
    /// Name of the definition.
    pub name: String,
    /// `"pipeline"` or `"workflow"`.
    pub kind: &'static str,
    /// What it was asked with.
    pub meta: RunMeta,
    /// The definition's YAML as it was when the run started.
    pub src: String,
    /// Where it runs.
    pub exec: Exec,
}

/// Where a prepared run goes.
pub enum Exec {
    /// On this process, checked and ready.
    Here(Box<Local>),
    /// On a worker with the run's labels. The definition was only parsed
    /// here: the worker checks it with its own secrets and environment.
    Worker,
}

/// A run checked and ready to go on this process.
pub struct Local {
    /// The checked definition with its references filled in.
    pub ready: Ready,
    /// The values the run sees.
    pub ctx: RunContext,
    /// Step types used to run it.
    pub registry: Registry,
    /// Where the run pauses, when it was given breakpoints.
    pub debug: Option<Arc<Debugger>>,
}

impl Prepared {
    /// The local part, when it runs here.
    pub fn local(&self) -> Option<&Local> {
        match &self.exec {
            Exec::Here(l) => Some(l),
            Exec::Worker => None,
        }
    }
}

/// A request's definition, parsed but not yet checked, with its values.
pub struct Loaded {
    /// The parsed definition.
    pub def: Definition,
    /// The values it runs with.
    pub ctx: RunContext,
    /// Step types to check and run it with.
    pub registry: Registry,
    /// Its YAML, to give problems a line.
    pub src: String,
}

/// Builds an [`ApiError`] without definition issues.
pub(super) fn api_error(status: StatusCode, code: &'static str, message: String) -> ApiError {
    ApiError {
        status,
        code,
        message,
        issues: None,
    }
}

/// Reads the project file `path` as text: 404 when missing, 400 when it
/// isn't UTF-8. Same sandbox as the file API.
async fn read_text(files: &Arc<Files>, path: &str) -> Result<String, ApiError> {
    let Some(bytes) = files.read_opt(path).await? else {
        let msg = format!("\"{path}\" doesn't exist.");
        return Err(api_error(StatusCode::NOT_FOUND, "not_found", msg));
    };
    String::from_utf8(bytes).map_err(|_| {
        let msg = format!("\"{path}\" isn't a text file.");
        api_error(StatusCode::BAD_REQUEST, "invalid_request", msg)
    })
}

/// Adds line and column to definition problems, from the YAML `src`.
pub(super) fn with_lines(e: smeltd_core::Error, src: &str) -> ApiError {
    match e {
        smeltd_core::Error::InvalidDefinition(mut ds) => {
            smeltd_spec::source::fill_locations(src, &mut ds);
            smeltd_core::Error::InvalidDefinition(ds).into()
        }
        other => other.into(),
    }
}

/// The definition text and the folder its relative file names start from
/// (`None`: the project folder).
async fn source(
    req: &RunRequest,
    files: &Arc<Files>,
    project: &Path,
) -> Result<(String, Option<PathBuf>), ApiError> {
    match (&req.path, &req.definition) {
        (Some(path), None) => {
            let src = read_text(files, path).await?;
            let parent = Path::new(path).parent().unwrap_or(Path::new(""));
            Ok((src, Some(project.join(parent))))
        }
        (Some(path), Some(src)) => {
            crate::files::check_path(path)?;
            let parent = Path::new(path).parent().unwrap_or(Path::new(""));
            Ok((src.clone(), Some(project.join(parent))))
        }
        (None, Some(src)) => Ok((src.clone(), None)),
        (None, None) => Err(api_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "Give \"path\" (a project file) or \"definition\" (YAML).".into(),
        )),
    }
}

/// Run values from the request: given params, the environment file, the
/// process environment, secrets (store opened per request so newly stored
/// secrets apply without a restart) and the project folder.
pub(crate) async fn context(
    req: &RunRequest,
    files: &Arc<Files>,
    secrets: &StoreLocation,
    project: &Path,
) -> Result<RunContext, ApiError> {
    let store = Secrets::for_run(std::env::vars(), secrets).map_err(|e| {
        let msg = format!(
            "Can't open the secret store {}: {e}",
            secrets.file.display()
        );
        api_error(StatusCode::INTERNAL_SERVER_ERROR, "secret_store", msg)
    })?;
    if req.timeout.is_some_and(|t| t.0.is_zero()) {
        let msg = "\"timeout\" must be longer than 0.".to_owned();
        return Err(api_error(StatusCode::BAD_REQUEST, "invalid_request", msg));
    }
    let mut ctx = RunContext::new()
        .with_timeout(req.timeout.map(|t| t.0))
        .with_params(req.params.clone())
        .with_project_dir(project)
        .with_secrets(store);
    if let Some(name) = &req.env {
        let path = format!("env/{name}.yaml");
        let src = read_text(files, &path).await?;
        let vars = smeltd_spec::env_file::parse_env_file(&src).map_err(|mut ds| {
            smeltd_spec::source::fill_locations(&src, &mut ds);
            ApiError::from(smeltd_core::Error::InvalidDefinition(ds))
        })?;
        ctx = ctx.with_env(name, vars);
    }
    Ok(ctx)
}

/// Reads and parses the definition `req` names, with its values; the
/// definition isn't checked yet.
///
/// # Errors
/// 400 for a malformed request, 404 for a missing file or environment, 422
/// when the YAML or the environment file is broken, 500 when the secret
/// store can't be opened.
pub async fn load(
    req: &RunRequest,
    files: &Arc<Files>,
    secrets: &StoreLocation,
    project: &Path,
) -> Result<Loaded, ApiError> {
    load_as(req, files, secrets, project, None).await
}

/// [`load`] with run id `run_id` instead of a new one (a run a worker
/// took keeps the id the server gave it).
async fn load_as(
    req: &RunRequest,
    files: &Arc<Files>,
    secrets: &StoreLocation,
    project: &Path,
    run_id: Option<&str>,
) -> Result<Loaded, ApiError> {
    let (src, dir) = source(req, files, project).await?;
    let mut ctx = context(req, files, secrets, project).await?;
    if let Some(id) = run_id {
        id.clone_into(&mut ctx.run_id);
    }
    if let Some(dir) = dir {
        ctx = ctx.with_definition_dir(dir);
    }
    let registry = Registry::builtin();
    let def = registry.load(&src)?;
    Ok(Loaded {
        def,
        ctx,
        registry,
        src,
    })
}

/// 400 when a label of `req` isn't a name, or labels come with
/// breakpoints (a worker can't be paused from here).
fn check_labels(req: &RunRequest) -> Result<(), ApiError> {
    if let Some(bad) = req.labels.iter().find(|l| !crate::names::is_name(l)) {
        let msg = format!(
            "\"{bad}\" can't be a label. Use letters, digits, \"_\" and \"-\", not starting with \"-\"."
        );
        return Err(api_error(StatusCode::BAD_REQUEST, "invalid_request", msg));
    }
    if !req.labels.is_empty() && !req.breakpoints.is_empty() {
        let msg =
            "A run with \"labels\" goes to a worker and can't have \"breakpoints\".".to_owned();
        return Err(api_error(StatusCode::BAD_REQUEST, "invalid_request", msg));
    }
    Ok(())
}

/// Loads and checks what `req` asks to run, like `smeltd run` does before
/// starting.
///
/// # Errors
/// Those of [`load`], plus 422 with every issue (and its line) when the
/// definition, a parameter or a breakpoint is wrong.
pub async fn prepare(
    req: &RunRequest,
    files: &Arc<Files>,
    secrets: &StoreLocation,
    project: &Path,
) -> Result<Prepared, ApiError> {
    prepare_as(req, files, secrets, project, None).await
}

/// What a worker runs for `job`: its YAML and values checked here, with
/// this process's project, environment files and secrets, under the run
/// id the server gave it.
///
/// # Errors
/// As [`prepare`].
pub async fn prepare_job(
    job: &crate::workers::Job,
    files: &Arc<Files>,
    secrets: &StoreLocation,
    project: &Path,
) -> Result<Prepared, ApiError> {
    let req = RunRequest {
        path: job.meta.path.clone(),
        definition: Some(job.src.clone()),
        params: job.meta.params.clone(),
        env: job.meta.env.clone(),
        timeout: job.meta.timeout,
        breakpoints: Vec::new(),
        labels: Vec::new(),
    };
    let mut p = prepare_as(&req, files, secrets, project, Some(&job.run_id)).await?;
    p.meta = job.meta.clone();
    Ok(p)
}

/// [`prepare`] under run id `run_id` (a new one when `None`).
async fn prepare_as(
    req: &RunRequest,
    files: &Arc<Files>,
    secrets: &StoreLocation,
    project: &Path,
    run_id: Option<&str>,
) -> Result<Prepared, ApiError> {
    check_labels(req)?;
    let Loaded {
        def,
        ctx,
        registry,
        src,
    } = load_as(req, files, secrets, project, run_id).await?;
    let meta = RunMeta {
        path: req.path.clone(),
        env: req.env.clone(),
        params: req.params.clone(),
        timeout: req.timeout,
        schedule: None,
        rerun_of: None,
        labels: req.labels.clone(),
    };
    let (run_id, name, kind) = (ctx.run_id.clone(), def.name().to_owned(), def.kind());
    if !req.labels.is_empty() {
        return Ok(Prepared {
            run_id,
            name,
            kind,
            meta,
            src,
            exec: Exec::Worker,
        });
    }
    let ready = Ready::new(&registry, &def, &ctx).map_err(|e| with_lines(e, &src))?;
    let debug = if req.breakpoints.is_empty() {
        None
    } else {
        Some(Arc::new(ready.debugger(&req.breakpoints)?))
    };
    Ok(Prepared {
        run_id,
        name,
        kind,
        meta,
        src,
        exec: Exec::Here(Box::new(Local {
            ready,
            ctx,
            registry,
            debug,
        })),
    })
}
