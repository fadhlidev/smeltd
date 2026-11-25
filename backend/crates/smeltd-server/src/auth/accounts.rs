//! Users and API tokens of a server, kept in one JSON file outside the
//! project (the project is usually in git; passwords must never be):
//!
//! `{ "version": 1, "users": [ ... ], "tokens": [ ... ] }`
//!
//! Passwords are stored as argon2id PHC strings, API tokens as the SHA-256
//! of the token: neither can be read back. The file is written owner-only
//! (Unix) and through a temporary file, so a crash never leaves half of it.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use argon2::{Argon2, PasswordHasher, PasswordVerifier};
use base64::prelude::{BASE64_URL_SAFE_NO_PAD, Engine as _};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Format version written to the file.
const VERSION: u32 = 1;
/// Shortest password accepted.
pub const MIN_PASSWORD: usize = 8;
/// Longest user name accepted.
const MAX_NAME: usize = 64;
/// Start of every API token, so a leaked one is easy to search for.
pub const TOKEN_PREFIX: &str = "smeltd_";

/// Why the accounts file or a change to it can't be used. Messages name
/// users, tokens and the file, never a password or token.
#[derive(Debug, thiserror::Error)]
pub enum AccountsError {
    /// Reading or writing the file failed.
    #[error("{0}: {1}")]
    Io(PathBuf, #[source] std::io::Error),
    /// The file isn't an accounts file this version understands.
    #[error("{0} is not a users file: {1}")]
    BadFile(PathBuf, String),
    /// Not a valid user name.
    #[error(
        "\"{0}\" can't name a user. Use 1 to 64 letters, digits, \"_\", \"-\", \".\" or \"@\", not starting with \"-\"."
    )]
    BadName(String),
    /// The password is too short.
    #[error("The password must have at least {MIN_PASSWORD} characters.")]
    ShortPassword,
    /// A user with this name already exists.
    #[error("There is already a user \"{0}\".")]
    UserExists(String),
    /// No user with this name.
    #[error("There is no user \"{0}\".")]
    NoUser(String),
    /// The change would leave no admin to manage users.
    #[error("\"{0}\" is the last admin; make another user admin first.")]
    LastAdmin(String),
    /// No API token with this id.
    #[error("There is no API token \"{0}\".")]
    NoToken(String),
    /// The token name is empty.
    #[error("Give the API token a name, e.g. where it is used.")]
    NoTokenName,
    /// Hashing failed (no randomness, out of memory).
    #[error("The password can't be hashed: {0}")]
    Hash(String),
}

/// What a user may do. Each role may do everything the one before it may.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Default,
    Serialize,
    Deserialize,
    utoipa::ToSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// Reads everything except secret values; changes nothing.
    #[default]
    Viewer,
    /// Also edits project files, starts and stops runs, sets schedules.
    Editor,
    /// Also sets secrets and manages users and their API tokens.
    Admin,
}

impl Role {
    /// The role's name as in the file and the API.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Viewer => "viewer",
            Self::Editor => "editor",
            Self::Admin => "admin",
        }
    }
}

impl std::fmt::Display for Role {
    /// Writes [`Role::as_str`].
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for Role {
    type Err = String;

    /// Parses `viewer`, `editor` or `admin`.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "viewer" => Ok(Self::Viewer),
            "editor" => Ok(Self::Editor),
            "admin" => Ok(Self::Admin),
            other => Err(format!(
                "\"{other}\" is not a role; use viewer, editor or admin"
            )),
        }
    }
}

/// A user who can sign in.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct User {
    /// Name used to sign in.
    pub name: String,
    /// What they may do.
    #[serde(default)]
    pub role: Role,
    /// Argon2id PHC string of the password.
    pub password: String,
    /// When the user was added (RFC 3339).
    pub created: String,
}

impl std::fmt::Debug for User {
    /// Leaves the password hash out of logs.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("User")
            .field("name", &self.name)
            .field("role", &self.role)
            .field("created", &self.created)
            .finish_non_exhaustive()
    }
}

/// An API token for scripts and CI; it acts as its user.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiToken {
    /// Id used to list and remove it (not secret).
    pub id: String,
    /// What it is for, e.g. `ci-nightly`.
    pub name: String,
    /// User it acts as.
    pub user: String,
    /// SHA-256 (hex) of the token itself.
    pub hash: String,
    /// When it was made (RFC 3339).
    pub created: String,
}

/// Everything the file holds.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Accounts {
    /// Format version, [`VERSION`].
    #[serde(default)]
    version: u32,
    /// Users, in the order they were added.
    #[serde(default)]
    users: Vec<User>,
    /// API tokens, in the order they were made.
    #[serde(default)]
    tokens: Vec<ApiToken>,
}

/// Default location: `<config dir>/smeltd/users.json`.
pub fn default_file() -> PathBuf {
    dirs::config_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join("smeltd")
        .join("users.json")
}

/// True when `name` can name a user: 1 to 64 ASCII letters, digits, `_`,
/// `-`, `.` or `@` (so e-mail addresses fit), not starting with `-`.
pub fn is_user_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME
        && !name.starts_with('-')
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | '@'))
}

/// SHA-256 of `text` as lowercase hex: how tokens are stored and found.
pub fn digest(text: &str) -> String {
    Sha256::digest(text.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// A new random token: `prefix` then 32 random bytes in URL-safe base64.
///
/// # Errors
/// The system has no randomness to give.
pub fn new_secret(prefix: &str) -> Result<String, AccountsError> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|e| AccountsError::Hash(e.to_string()))?;
    Ok(format!("{prefix}{}", BASE64_URL_SAFE_NO_PAD.encode(bytes)))
}

/// The time now as RFC 3339 (seconds, UTC).
fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// Argon2id PHC string of `password` with a fresh salt.
fn hash_password(password: &str) -> Result<String, AccountsError> {
    Argon2::default()
        .hash_password(password.as_bytes())
        .map(|h| h.to_string())
        .map_err(|e| AccountsError::Hash(e.to_string()))
}

/// True when `password` matches the PHC string `hash`; an unreadable hash
/// matches nothing.
fn verify(password: &str, hash: &str) -> bool {
    Argon2::default()
        .verify_password(password.as_bytes(), hash)
        .is_ok()
}

/// A hash to check against when the user doesn't exist, so a wrong name
/// takes as long as a wrong password and names can't be probed by timing.
fn decoy() -> &'static str {
    static DECOY: OnceLock<String> = OnceLock::new();
    DECOY.get_or_init(|| hash_password("decoy password").unwrap_or_default())
}

impl Accounts {
    /// Reads the file at `path`; a missing file holds no one.
    ///
    /// # Errors
    /// The file can't be read or isn't an accounts file.
    pub fn open(path: &Path) -> Result<Self, AccountsError> {
        let text = match std::fs::read_to_string(path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(e) => return Err(AccountsError::Io(path.to_owned(), e)),
        };
        let read: Self = serde_json::from_str(&text)
            .map_err(|e| AccountsError::BadFile(path.to_owned(), e.to_string()))?;
        if read.version > VERSION {
            let msg = format!("version {} is newer than this build reads", read.version);
            return Err(AccountsError::BadFile(path.to_owned(), msg));
        }
        Ok(read)
    }

    /// Writes everything to `path` (folders made as needed), owner-only on
    /// Unix, through a temporary file.
    ///
    /// # Errors
    /// The file or its folder can't be written.
    pub fn save(&self, path: &Path) -> Result<(), AccountsError> {
        let io = |e| AccountsError::Io(path.to_owned(), e);
        if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir).map_err(io)?;
        }
        let file = Self {
            version: VERSION,
            ..self.clone()
        };
        let mut text = serde_json::to_string_pretty(&file).map_err(|e| io(e.into()))?;
        text.push('\n');
        let tmp = path.with_extension("json.tmp");
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        std::io::Write::write_all(&mut options.open(&tmp).map_err(io)?, text.as_bytes())
            .map_err(io)?;
        std::fs::rename(&tmp, path).map_err(io)
    }

    /// True when no user exists (sign-in is then off).
    pub fn is_empty(&self) -> bool {
        self.users.is_empty()
    }

    /// Users, in the order they were added.
    pub fn users(&self) -> &[User] {
        &self.users
    }

    /// The user named `name`.
    pub fn user(&self, name: &str) -> Option<&User> {
        self.users.iter().find(|u| u.name == name)
    }

    /// Adds user `name` with `password` and `role`. The first user is
    /// always an admin, so someone can manage the others.
    ///
    /// # Errors
    /// Bad name, short password, the name is taken, or hashing failed.
    pub fn add_user(
        &mut self,
        name: &str,
        password: &str,
        role: Role,
    ) -> Result<(), AccountsError> {
        if !is_user_name(name) {
            return Err(AccountsError::BadName(name.to_owned()));
        }
        if self.user(name).is_some() {
            return Err(AccountsError::UserExists(name.to_owned()));
        }
        let password = checked_hash(password)?;
        let role = if self.users.is_empty() {
            Role::Admin
        } else {
            role
        };
        self.users.push(User {
            name: name.to_owned(),
            role,
            password,
            created: now(),
        });
        Ok(())
    }

    /// Gives user `name` a new password; its sessions stop working.
    ///
    /// # Errors
    /// Unknown user, short password, or hashing failed.
    pub fn set_password(&mut self, name: &str, password: &str) -> Result<(), AccountsError> {
        let hash = checked_hash(password)?;
        let user = self
            .users
            .iter_mut()
            .find(|u| u.name == name)
            .ok_or_else(|| AccountsError::NoUser(name.to_owned()))?;
        user.password = hash;
        Ok(())
    }

    /// Gives user `name` the role `role`.
    ///
    /// # Errors
    /// Unknown user, or it would leave no admin.
    pub fn set_role(&mut self, name: &str, role: Role) -> Result<(), AccountsError> {
        if role != Role::Admin {
            self.not_last_admin(name)?;
        }
        let user = self
            .users
            .iter_mut()
            .find(|u| u.name == name)
            .ok_or_else(|| AccountsError::NoUser(name.to_owned()))?;
        user.role = role;
        Ok(())
    }

    /// Fails when `name` is the only admin (unknown names pass).
    fn not_last_admin(&self, name: &str) -> Result<(), AccountsError> {
        let mut admins = self.users.iter().filter(|u| u.role == Role::Admin);
        let alone = admins.clone().count() == 1 && admins.any(|u| u.name == name);
        if alone && self.users.len() > 1 {
            return Err(AccountsError::LastAdmin(name.to_owned()));
        }
        Ok(())
    }

    /// Removes user `name` and its API tokens. The last admin can only go
    /// when it is the last user (which turns sign-in off again).
    ///
    /// # Errors
    /// Unknown user, or it would leave users but no admin.
    pub fn remove_user(&mut self, name: &str) -> Result<(), AccountsError> {
        self.not_last_admin(name)?;
        let before = self.users.len();
        self.users.retain(|u| u.name != name);
        if self.users.len() == before {
            return Err(AccountsError::NoUser(name.to_owned()));
        }
        self.tokens.retain(|t| t.user != name);
        Ok(())
    }

    /// The user named `name` when `password` is theirs. Takes about as long
    /// for an unknown name as for a wrong password.
    pub fn check_password(&self, name: &str, password: &str) -> Option<&User> {
        match self.user(name) {
            Some(user) => verify(password, &user.password).then_some(user),
            None => {
                verify(password, decoy());
                None
            }
        }
    }

    /// API tokens of `user` (all users when `None`), oldest first.
    pub fn tokens(&self, user: Option<&str>) -> Vec<&ApiToken> {
        self.tokens
            .iter()
            .filter(|t| user.is_none_or(|u| t.user == u))
            .collect()
    }

    /// Makes an API token `name` acting as `user`. The token itself is only
    /// returned here; the file keeps its hash.
    ///
    /// # Errors
    /// Unknown user, empty name, or no randomness.
    pub fn add_token(
        &mut self,
        user: &str,
        name: &str,
    ) -> Result<(ApiToken, String), AccountsError> {
        if self.user(user).is_none() {
            return Err(AccountsError::NoUser(user.to_owned()));
        }
        let name = name.trim();
        if name.is_empty() {
            return Err(AccountsError::NoTokenName);
        }
        let secret = new_secret(TOKEN_PREFIX)?;
        let token = ApiToken {
            id: uuid::Uuid::now_v7().simple().to_string(),
            name: name.to_owned(),
            user: user.to_owned(),
            hash: digest(&secret),
            created: now(),
        };
        self.tokens.push(token.clone());
        Ok((token, secret))
    }

    /// Removes API token `id`, if `user` (any user when `None`) owns it.
    ///
    /// # Errors
    /// No such token (or not that user's).
    pub fn remove_token(&mut self, id: &str, user: Option<&str>) -> Result<(), AccountsError> {
        let at = self
            .tokens
            .iter()
            .position(|t| t.id == id && user.is_none_or(|u| t.user == u))
            .ok_or_else(|| AccountsError::NoToken(id.to_owned()))?;
        self.tokens.remove(at);
        Ok(())
    }

    /// The API token whose secret is `secret`, if its user still exists.
    pub fn token(&self, secret: &str) -> Option<&ApiToken> {
        let hash = digest(secret);
        self.tokens
            .iter()
            .find(|t| t.hash == hash)
            .filter(|t| self.user(&t.user).is_some())
    }
}

/// Hash of `password` once it is long enough.
fn checked_hash(password: &str) -> Result<String, AccountsError> {
    if password.chars().count() < MIN_PASSWORD {
        return Err(AccountsError::ShortPassword);
    }
    hash_password(password)
}

#[cfg(test)]
mod tests;
