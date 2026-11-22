//! Request and answer bodies of the git routes.

use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

use super::read::{Branch, Commit};

/// Query of `GET /git/log`.
#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct LogQuery {
    /// How many commits, newest first.
    pub limit: Option<usize>,
}

/// Commit author given in `POST /git/commit`.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct Author {
    /// Name.
    pub name: String,
    /// Email.
    pub email: String,
}

/// Body of `POST /git/commit`.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CommitBody {
    /// Commit message.
    pub message: String,
    /// Project-relative paths to commit; every changed path when absent.
    pub paths: Option<Vec<String>>,
    /// Author and committer; the repository's git config when absent.
    pub author: Option<Author>,
}

/// Body of `POST /git/branches`.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct NewBranch {
    /// Branch name.
    pub name: String,
    /// Branch or commit to start from; `HEAD` when absent.
    pub from: Option<String>,
    /// Switch to it afterwards.
    #[serde(default)]
    pub switch: bool,
}

/// Body of `POST /git/switch`.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct Switch {
    /// Local branch to check out.
    pub branch: String,
}

/// Answer of `GET /git/branches` and `POST /git/branches`.
#[derive(Debug, Serialize, ToSchema)]
pub struct BranchList {
    /// Local branches, sorted by name.
    pub branches: Vec<Branch>,
}

/// Answer of `GET /git/log`.
#[derive(Debug, Serialize, ToSchema)]
pub struct CommitLog {
    /// Commits on `HEAD`, newest first.
    pub commits: Vec<Commit>,
}

/// Answer of `POST /git/commit`.
#[derive(Debug, Serialize, ToSchema)]
pub struct Committed {
    /// Id of the new commit.
    pub commit: String,
    /// Project-relative paths it holds.
    pub paths: Vec<String>,
}
