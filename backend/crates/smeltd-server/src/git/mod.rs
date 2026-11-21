//! Git for the served project: read status, branches, log and diffs; commit,
//! pull, push, create and switch branches.
//!
//! Routes under `/api/v1/git` (paths are project-relative, like the file API):
//! - `GET /status`: branch, upstream, ahead/behind, changed paths
//! - `GET /branches`: local branches
//! - `GET /log[?limit=N]`: newest commits on `HEAD` (default 50, max 500)
//! - `GET /diff/{path}`: unified diff from `HEAD` to the file on disk
//! - `POST /commit` `{ "message", "paths"?, "author"? }`: stages and commits
//!   the given paths, or every changed path in the project
//! - `POST /pull`: fast-forward only, so it never leaves a merge to resolve
//! - `POST /push`: pushes the current branch to its upstream
//! - `POST /branches` `{ "name", "from"?, "switch"? }`: creates a branch
//! - `POST /switch` `{ "branch" }`: checks out another branch
//!
//! Reads use gix (pure Rust). Writes run the `git` binary (`SMELTD_GIT`,
//! default `git` on `PATH`) because gix can't push or check out yet; without
//! git they answer 501 and reads keep working. Writes that rewrite files
//! (pull, switch) hold the file API change lock, so a save can't land halfway
//! through them. Paths under dot folders (`.smeltd/`) never get committed.

mod cli;
mod read;
#[cfg(test)]
mod tests;

use std::path::PathBuf;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::error::ApiError;
use crate::files::{self, Files};
use read::Repo;

/// Default number of commits in `GET /git/log`.
const LOG_DEFAULT: usize = 50;
/// Most commits `GET /git/log` returns.
const LOG_MAX: usize = 500;

/// State of the git routes.
#[derive(Debug, Clone)]
pub struct GitState {
    /// Absolute project folder.
    pub dir: PathBuf,
    /// The git binary used for writes.
    pub bin: PathBuf,
    /// File API state, for its change lock and reads.
    pub files: Arc<Files>,
}

/// Builds an [`ApiError`] without definition issues.
fn api_error(status: StatusCode, code: &'static str, message: String) -> ApiError {
    ApiError {
        status,
        code,
        message,
        issues: None,
    }
}

/// 400 `invalid_request` with `message`.
fn bad_request(message: String) -> ApiError {
    api_error(StatusCode::BAD_REQUEST, "invalid_request", message)
}

/// Runs a gix read on a blocking thread against the project repository.
async fn with_repo<T: Send + 'static>(
    st: &GitState,
    f: impl FnOnce(&Repo) -> Result<T, ApiError> + Send + 'static,
) -> Result<T, ApiError> {
    let dir = st.dir.clone();
    tokio::task::spawn_blocking(move || f(&Repo::open(&dir)?))
        .await
        .map_err(|e| api_error(StatusCode::INTERNAL_SERVER_ERROR, "internal", e.to_string()))?
}

/// Runs `git args...` in the project folder.
async fn git(st: &GitState, args: &[&str], env: &[(&str, &str)]) -> Result<String, ApiError> {
    cli::run(&st.bin, &st.dir, args, env).await
}

/// `GET /git/status`.
async fn status(State(st): State<GitState>) -> Result<Json<read::Status>, ApiError> {
    Ok(Json(with_repo(&st, |r| r.status()).await?))
}

/// `GET /git/branches`.
async fn branches(State(st): State<GitState>) -> Result<Json<Value>, ApiError> {
    let list = with_repo(&st, |r| r.branches()).await?;
    Ok(Json(json!({ "branches": list })))
}

/// Query of `GET /git/log`.
#[derive(Debug, Deserialize)]
struct LogQuery {
    /// How many commits, newest first.
    limit: Option<usize>,
}

/// `GET /git/log`.
async fn log(
    State(st): State<GitState>,
    Query(q): Query<LogQuery>,
) -> Result<Json<Value>, ApiError> {
    let limit = q.limit.unwrap_or(LOG_DEFAULT).clamp(1, LOG_MAX);
    let commits = with_repo(&st, move |r| r.log(limit)).await?;
    Ok(Json(json!({ "commits": commits })))
}

/// `GET /git/diff/{path}`: `HEAD` to working file; an added or deleted file
/// diffs against empty.
async fn diff(
    State(st): State<GitState>,
    Path(raw): Path<String>,
) -> Result<Json<Value>, ApiError> {
    files::check_path(&raw)?;
    let p = raw.clone();
    let old = with_repo(&st, move |r| r.at_head(&p)).await?;
    let new = st.files.read_opt(&raw).await?;
    if old.is_none() && new.is_none() {
        return Err(api_error(
            StatusCode::NOT_FOUND,
            "not_found",
            format!("\"{raw}\" is neither in HEAD nor on disk."),
        ));
    }
    let text = files::unified_diff(&raw, &old.unwrap_or_default(), &new.unwrap_or_default())?;
    Ok(Json(json!({ "path": raw, "diff": text })))
}

/// Commit author given in `POST /git/commit`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Author {
    /// Name.
    name: String,
    /// Email.
    email: String,
}

/// Body of `POST /git/commit`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CommitBody {
    /// Commit message.
    message: String,
    /// Project-relative paths to commit; every changed path when absent.
    paths: Option<Vec<String>>,
    /// Author and committer; the repository's git config when absent.
    author: Option<Author>,
}

/// `POST /git/commit`: stages the paths (adds, edits and deletions) and
/// commits only them; 201 with the new commit id.
async fn commit(
    State(st): State<GitState>,
    Json(body): Json<CommitBody>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if body.message.trim().is_empty() {
        return Err(bad_request("The commit message is empty.".into()));
    }
    let mut env = Vec::new();
    if let Some(a) = &body.author {
        if a.name.trim().is_empty() || a.email.trim().is_empty() {
            return Err(bad_request("The author needs a name and an email.".into()));
        }
        for k in ["GIT_AUTHOR_NAME", "GIT_COMMITTER_NAME"] {
            env.push((k, a.name.as_str()));
        }
        for k in ["GIT_AUTHOR_EMAIL", "GIT_COMMITTER_EMAIL"] {
            env.push((k, a.email.as_str()));
        }
    }
    let paths = match body.paths {
        Some(p) => {
            for raw in &p {
                files::check_path(raw)?;
            }
            p
        }
        None => with_repo(&st, |r| Ok(r.status()?.changes))
            .await?
            .into_iter()
            .map(|c| c.path)
            .collect(),
    };
    if paths.is_empty() {
        return Err(api_error(
            StatusCode::CONFLICT,
            "nothing_to_commit",
            "There are no changes in the project to commit.".into(),
        ));
    }
    let _guard = st.files.exclusive().await;
    let mut add = vec!["add", "-A", "--"];
    add.extend(paths.iter().map(String::as_str));
    git(&st, &add, &[]).await?;
    let mut args = vec!["commit", "-m", body.message.as_str(), "--"];
    args.extend(paths.iter().map(String::as_str));
    git(&st, &args, &env).await?;
    let id = git(&st, &["rev-parse", "HEAD"], &[]).await?;
    Ok((
        StatusCode::CREATED,
        Json(json!({ "commit": id.trim(), "paths": paths })),
    ))
}

/// `POST /git/pull`: fast-forward from the upstream; the new status.
async fn pull(State(st): State<GitState>) -> Result<Json<read::Status>, ApiError> {
    let _guard = st.files.exclusive().await;
    git(&st, &["pull", "--ff-only", "--no-rebase"], &[]).await?;
    Ok(Json(with_repo(&st, |r| r.status()).await?))
}

/// `POST /git/push`: the current branch to its upstream; the new status.
async fn push(State(st): State<GitState>) -> Result<Json<read::Status>, ApiError> {
    git(&st, &["push"], &[]).await?;
    Ok(Json(with_repo(&st, |r| r.status()).await?))
}

/// Checks a branch or start-point name: a valid git branch name that can't
/// be read as an option.
fn check_branch(name: &str) -> Result<(), ApiError> {
    let full = format!("refs/heads/{name}");
    let bad = gix::validate::reference::branch_name(full.as_bytes().into()).is_err();
    if bad || name.is_empty() || name.starts_with('-') {
        return Err(bad_request(format!(
            "\"{name}\" isn't a valid branch name."
        )));
    }
    Ok(())
}

/// Body of `POST /git/branches`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct NewBranch {
    /// Branch name.
    name: String,
    /// Branch or commit to start from; `HEAD` when absent.
    from: Option<String>,
    /// Switch to it afterwards.
    #[serde(default)]
    switch: bool,
}

/// `POST /git/branches`: 201 with the branch list.
async fn create_branch(
    State(st): State<GitState>,
    Json(b): Json<NewBranch>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    check_branch(&b.name)?;
    let mut args = vec!["branch", "--no-track", b.name.as_str()];
    if let Some(from) = &b.from {
        check_branch(from)?;
        args.push(from);
    }
    git(&st, &args, &[]).await?;
    if b.switch {
        let _guard = st.files.exclusive().await;
        git(&st, &["switch", b.name.as_str()], &[]).await?;
    }
    let list = with_repo(&st, |r| r.branches()).await?;
    Ok((StatusCode::CREATED, Json(json!({ "branches": list }))))
}

/// Body of `POST /git/switch`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Switch {
    /// Local branch to check out.
    branch: String,
}

/// `POST /git/switch`: git refuses when local changes would be lost (409);
/// the new status.
async fn switch(
    State(st): State<GitState>,
    Json(s): Json<Switch>,
) -> Result<Json<read::Status>, ApiError> {
    check_branch(&s.branch)?;
    let _guard = st.files.exclusive().await;
    git(&st, &["switch", "--no-guess", s.branch.as_str()], &[]).await?;
    Ok(Json(with_repo(&st, |r| r.status()).await?))
}

/// Routes mounted under `/api/v1`.
pub fn routes(state: GitState) -> Router {
    Router::new()
        .route("/git/status", get(status))
        .route("/git/branches", get(branches).post(create_branch))
        .route("/git/log", get(log))
        .route("/git/diff/{*path}", get(diff))
        .route("/git/commit", post(commit))
        .route("/git/pull", post(pull))
        .route("/git/push", post(push))
        .route("/git/switch", post(switch))
        .with_state(state)
}
