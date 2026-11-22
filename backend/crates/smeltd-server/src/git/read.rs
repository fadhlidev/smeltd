//! Git reads through gix: status, branches, log and file content at `HEAD`.
//!
//! The project folder may sit anywhere inside a repository; every path sent
//! to or from the client is project-relative, and changes outside the
//! project or under a dot folder (`.smeltd/`, `.github/`) are left out, the
//! same view the file API gives.

use std::path::{Path, PathBuf};

use axum::http::StatusCode;
use gix::bstr::ByteSlice;
use serde::Serialize;

use super::api_error;
use crate::error::ApiError;

/// A repository opened for one request, with the project's place in it.
pub struct Repo {
    /// The gix repository.
    repo: gix::Repository,
    /// Project folder relative to the working tree root, `/`-separated,
    /// empty when the project is the root.
    prefix: String,
}

/// One changed path, as `git status` shows it.
#[derive(Debug, Serialize, utoipa::ToSchema, PartialEq, Eq)]
pub struct Change {
    /// Project-relative path.
    pub path: String,
    /// Change staged in the index against `HEAD`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub staged: Option<&'static str>,
    /// Change in the working tree against the index (`added` = untracked).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unstaged: Option<&'static str>,
}

/// Branch, position against upstream, and changed paths.
#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct Status {
    /// Current branch; `None` when `HEAD` is detached.
    pub branch: Option<String>,
    /// Commit at `HEAD`; `None` before the first commit.
    pub head: Option<String>,
    /// Upstream branch (`origin/main`), when set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream: Option<String>,
    /// Commits on `HEAD` the upstream doesn't have.
    pub ahead: usize,
    /// Commits on the upstream `HEAD` doesn't have.
    pub behind: usize,
    /// Changed paths, sorted.
    pub changes: Vec<Change>,
}

/// One local branch.
#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct Branch {
    /// Short name (`main`).
    pub name: String,
    /// Commit it points at.
    pub head: String,
    /// Upstream branch, when set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream: Option<String>,
    /// Checked out right now.
    pub current: bool,
}

/// One commit of the log.
#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct Commit {
    /// Full commit id.
    pub id: String,
    /// First line of the message.
    pub summary: String,
    /// Author name.
    pub author: String,
    /// Author email.
    pub email: String,
    /// Author time, RFC 3339 UTC.
    pub time: String,
}

/// 500 for a gix failure, with its message.
fn internal(e: impl std::fmt::Display) -> ApiError {
    api_error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "internal",
        format!("Reading the git repository failed: {e}"),
    )
}

impl Repo {
    /// Finds the repository holding the project folder `dir`.
    ///
    /// # Errors
    /// 404 `not_a_repository` when no repository holds `dir`, or it is bare.
    pub fn open(dir: &Path) -> Result<Self, ApiError> {
        let not_repo = || {
            api_error(
                StatusCode::NOT_FOUND,
                "not_a_repository",
                format!(
                    "The project folder {} isn't in a git repository.",
                    dir.display()
                ),
            )
        };
        let repo = gix::discover(dir).map_err(|_| not_repo())?;
        let root = repo.workdir().ok_or_else(not_repo)?;
        let prefix = relative(root, dir).ok_or_else(not_repo)?;
        Ok(Self { repo, prefix })
    }

    /// Repository path of the project-relative `path`.
    fn repo_path(&self, path: &str) -> String {
        if self.prefix.is_empty() {
            path.to_owned()
        } else {
            format!("{}/{path}", self.prefix)
        }
    }

    /// Project-relative form of a repository path; `None` when it is
    /// outside the project or under a dot folder.
    fn project_path(&self, repo_path: &[u8]) -> Option<String> {
        let p = repo_path.to_str().ok()?;
        let rel = if self.prefix.is_empty() {
            p
        } else {
            p.strip_prefix(&self.prefix)?.strip_prefix('/')?
        };
        (!rel.is_empty() && !rel.split('/').any(|part| part.starts_with('.')))
            .then(|| rel.to_owned())
    }

    /// Full name of the upstream of the local branch `name`, if set.
    fn upstream(&self, name: &gix::refs::FullNameRef) -> Option<gix::refs::FullName> {
        self.repo
            .branch_remote_tracking_ref_name(name, gix::remote::Direction::Fetch)?
            .ok()
    }

    /// Commit a reference points at, if it exists.
    fn ref_id(&self, name: &gix::refs::FullName) -> Option<gix::ObjectId> {
        let mut r = self.repo.try_find_reference(name.as_ref()).ok()??;
        r.peel_to_id().ok().map(gix::Id::detach)
    }

    /// Commits reachable from `from` but not from `hidden`.
    fn count(&self, from: gix::ObjectId, hidden: gix::ObjectId) -> Result<usize, ApiError> {
        let walk = self.repo.rev_walk([from]).with_hidden([hidden]).all();
        Ok(walk.map_err(internal)?.count())
    }

    /// `git status` for the project.
    ///
    /// # Errors
    /// 500 when the repository can't be read.
    pub fn status(&self) -> Result<Status, ApiError> {
        let head = self.repo.head().map_err(internal)?;
        let branch_ref = head.referent_name().map(ToOwned::to_owned);
        let head_id = head.id().map(gix::Id::detach);
        let upstream = branch_ref.as_ref().and_then(|b| self.upstream(b.as_ref()));
        let (mut ahead, mut behind) = (0, 0);
        if let (Some(up), Some(local)) = (&upstream, head_id)
            && let Some(remote) = self.ref_id(up)
        {
            ahead = self.count(local, remote)?;
            behind = self.count(remote, local)?;
        }
        Ok(Status {
            branch: branch_ref.map(|b| b.shorten().to_string()),
            head: head_id.map(|i| i.to_string()),
            upstream: upstream.map(|u| u.shorten().to_string()),
            ahead,
            behind,
            changes: self.changes()?,
        })
    }

    /// Staged and unstaged changes inside the project, one entry per path.
    fn changes(&self) -> Result<Vec<Change>, ApiError> {
        use gix::status::Item;
        let iter = self
            .repo
            .status(gix::progress::Discard)
            .map_err(internal)?
            .untracked_files(gix::status::UntrackedFiles::Files)
            .into_iter(None)
            .map_err(internal)?;
        let mut out = std::collections::BTreeMap::<String, Change>::new();
        for item in iter {
            let item = item.map_err(internal)?;
            let (kind, staged) = match &item {
                Item::IndexWorktree(i) => match i.summary() {
                    Some(s) => (worktree_kind(s), false),
                    None => continue,
                },
                Item::TreeIndex(c) => (index_kind(c), true),
            };
            let Some(path) = self.project_path(item.location()) else {
                continue;
            };
            let entry = out.entry(path.clone()).or_insert(Change {
                path,
                staged: None,
                unstaged: None,
            });
            *(if staged {
                &mut entry.staged
            } else {
                &mut entry.unstaged
            }) = Some(kind);
        }
        Ok(out.into_values().collect())
    }

    /// Local branches, sorted by name.
    ///
    /// # Errors
    /// 500 when the references can't be read.
    pub fn branches(&self) -> Result<Vec<Branch>, ApiError> {
        let current = self.repo.head_name().map_err(internal)?;
        let refs = self.repo.references().map_err(internal)?;
        let mut out = Vec::new();
        for r in refs.local_branches().map_err(internal)? {
            let mut r = r.map_err(internal)?;
            let name = r.name().to_owned();
            let Ok(id) = r.peel_to_id() else { continue };
            out.push(Branch {
                name: name.shorten().to_string(),
                head: id.to_string(),
                upstream: self
                    .upstream(name.as_ref())
                    .map(|u| u.shorten().to_string()),
                current: current.as_ref() == Some(&name),
            });
        }
        out.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(out)
    }

    /// Newest `limit` commits reachable from `HEAD` (none before the first
    /// commit).
    ///
    /// # Errors
    /// 500 when the history can't be read.
    pub fn log(&self, limit: usize) -> Result<Vec<Commit>, ApiError> {
        let Some(head) = self.repo.head().map_err(internal)?.id() else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for info in head.ancestors().all().map_err(internal)?.take(limit) {
            let info = info.map_err(internal)?;
            let c = info.object().map_err(internal)?;
            let author = c.author().map_err(internal)?;
            let secs = author.time().map_err(internal)?.seconds;
            out.push(Commit {
                id: info.id.to_string(),
                summary: c.message().map_err(internal)?.summary().to_string(),
                author: author.name.to_string(),
                email: author.email.to_string(),
                time: chrono::DateTime::from_timestamp(secs, 0)
                    .unwrap_or_default()
                    .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            });
        }
        Ok(out)
    }

    /// Content of the project file `path` in the `HEAD` commit; `None` when
    /// it isn't there (new file, or no commit yet).
    ///
    /// # Errors
    /// 500 when the commit can't be read.
    pub fn at_head(&self, path: &str) -> Result<Option<Vec<u8>>, ApiError> {
        let Ok(tree) = self.repo.head_tree() else {
            return Ok(None);
        };
        let entry = tree
            .lookup_entry_by_path(self.repo_path(path))
            .map_err(internal)?;
        match entry {
            Some(e) if e.mode().is_blob() => Ok(Some(e.object().map_err(internal)?.detach().data)),
            _ => Ok(None),
        }
    }
}

/// `dir` relative to `root` as a `/`-separated string (empty when equal),
/// comparing canonical forms so symlinked temp folders still match.
fn relative(root: &Path, dir: &Path) -> Option<String> {
    let canon = |p: &Path| std::fs::canonicalize(p).unwrap_or_else(|_| PathBuf::from(p));
    let rel = canon(dir).strip_prefix(canon(root)).ok()?.to_path_buf();
    let parts: Option<Vec<&str>> = rel.components().map(|c| c.as_os_str().to_str()).collect();
    Some(parts?.join("/"))
}

/// Word for a working tree change.
fn worktree_kind(s: gix::status::index_worktree::iter::Summary) -> &'static str {
    use gix::status::index_worktree::iter::Summary as S;
    match s {
        S::Removed => "deleted",
        S::Added | S::IntentToAdd => "added",
        S::Modified => "modified",
        S::TypeChange => "typechange",
        S::Renamed => "renamed",
        S::Copied => "copied",
        S::Conflict => "conflict",
    }
}

/// Word for a staged change.
fn index_kind(c: &gix::diff::index::Change) -> &'static str {
    use gix::diff::index::ChangeRef as C;
    match c {
        C::Addition { .. } => "added",
        C::Deletion { .. } => "deleted",
        C::Modification { .. } => "modified",
        C::Rewrite { copy: true, .. } => "copied",
        C::Rewrite { .. } => "renamed",
    }
}
