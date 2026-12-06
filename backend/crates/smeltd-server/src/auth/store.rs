//! The server's view of the users file and its sign-in sessions.
//!
//! The file is read again whenever it changed on disk, so `smeltd user`
//! run beside a server takes effect at once, without a restart. Sessions
//! live in memory only: a restart signs everyone out, and a session ends
//! as soon as its user is removed or gets a new password.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use super::accounts::{Accounts, AccountsError, Role, digest, new_secret};

/// How long a session lasts after signing in.
pub const SESSION_TTL: Duration = Duration::from_secs(12 * 60 * 60);
/// Start of every session token (API tokens start with `smeltd_`).
const SESSION_PREFIX: &str = "smeltd-session_";
/// Most password checks going at once.
const CHECKS: usize = 4;
/// How long a WebSocket ticket can be used.
pub const TICKET_TTL: Duration = Duration::from_secs(60);
/// Start of every WebSocket ticket.
const TICKET_PREFIX: &str = "smeltd-ticket_";

/// Who a request comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Caller {
    /// User name.
    pub user: String,
    /// Their role as the users file says now.
    pub role: Role,
    /// How they proved it.
    pub via: Via,
    /// Group names attached to this caller (from OIDC/LDAP claims).
    pub groups: Vec<String>,
}

/// What a caller sent to prove who they are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Via {
    /// Nothing: no user exists, so sign-in is off and everyone is admin.
    Open,
    /// A session from signing in with a local password.
    Session,
    /// An API token.
    Token,
    /// A session from OpenID Connect (OIDC) SSO.
    Oidc,
    /// A session from LDAP / Active Directory sign-in.
    Ldap,
}

/// A signed-in session (local password, OIDC, or LDAP).
#[derive(Debug, Clone)]
struct Session {
    /// User it belongs to.
    user: String,
    /// Local password hash when it began (`None` for external OIDC/LDAP sessions).
    password: Option<String>,
    /// Mapped role for external sessions (`None` for local sessions, which read live role).
    role: Option<Role>,
    /// External group memberships (OIDC/LDAP claims).
    groups: Vec<String>,
    /// Authentication method that minted this session.
    via: Via,
    /// When it stops working.
    expires: Instant,
}

/// The users file as last read, with the modification time it had.
#[derive(Debug, Default)]
struct Cached {
    /// Modification time of the file read (`None`: there was no file).
    modified: Option<SystemTime>,
    /// What it held.
    accounts: Arc<Accounts>,
}

/// Users, API tokens and sessions of one server.
#[derive(Debug)]
pub struct Auth {
    /// The users file.
    path: PathBuf,
    /// Its content, read again when its modification time changes.
    cache: Mutex<Cached>,
    /// Sessions by the SHA-256 of their token.
    sessions: Mutex<HashMap<String, Session>>,
    /// One-use WebSocket tickets by the SHA-256 of their text: user name
    /// and when it stops working.
    tickets: Mutex<HashMap<String, (String, Instant)>>,
    /// Serialises changes made through the API (read, change, write).
    changes: tokio::sync::Mutex<()>,
    /// Password checks going at once: each takes ~19 MiB and tens of ms,
    /// so a flood of sign-ins can't take all memory and CPU.
    checks: tokio::sync::Semaphore,
    /// Granular RBAC policy store (optional YAML file or in-memory).
    rbac: Arc<super::rbac::RbacStore>,
    /// Optional OIDC SSO provider.
    oidc: Option<Arc<super::oidc::OidcProvider>>,
    /// Optional LDAP / Active Directory provider.
    ldap: Option<Arc<super::ldap::LdapProvider>>,
}

/// Modification time of `path`, `None` when it doesn't exist.
fn modified(path: &Path) -> Result<Option<SystemTime>, AccountsError> {
    match std::fs::metadata(path) {
        Ok(m) => m
            .modified()
            .map(Some)
            .map_err(|e| AccountsError::Io(path.to_owned(), e)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(AccountsError::Io(path.to_owned(), e)),
    }
}

impl Auth {
    /// Users from the file at `path` (which need not exist yet).
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            cache: Mutex::default(),
            sessions: Mutex::default(),
            tickets: Mutex::default(),
            changes: tokio::sync::Mutex::new(()),
            checks: tokio::sync::Semaphore::new(CHECKS),
            rbac: Arc::new(super::rbac::RbacStore::from_env()),
            oidc: super::oidc::OidcConfig::from_env()
                .map(|c| Arc::new(super::oidc::OidcProvider::new(c))),
            ldap: super::ldap::LdapConfig::from_env()
                .map(|c| Arc::new(super::ldap::LdapProvider::new(c))),
        }
    }

    /// Replaces the RBAC policy store (useful for tests or explicit wiring).
    #[must_use]
    pub fn with_rbac(mut self, rbac: Arc<super::rbac::RbacStore>) -> Self {
        self.rbac = rbac;
        self
    }

    /// Configures an explicit OIDC provider (useful for tests or explicit wiring).
    #[must_use]
    pub fn with_oidc(mut self, oidc: Option<Arc<super::oidc::OidcProvider>>) -> Self {
        self.oidc = oidc;
        self
    }

    /// Configures an explicit LDAP provider (useful for tests or explicit wiring).
    #[must_use]
    pub fn with_ldap(mut self, ldap: Option<Arc<super::ldap::LdapProvider>>) -> Self {
        self.ldap = ldap;
        self
    }

    /// Active granular RBAC policy store.
    pub fn rbac(&self) -> &Arc<super::rbac::RbacStore> {
        &self.rbac
    }

    /// Configured OIDC provider, if enabled.
    pub fn oidc(&self) -> Option<&Arc<super::oidc::OidcProvider>> {
        self.oidc.as_ref()
    }

    /// Configured LDAP provider, if enabled.
    pub fn ldap(&self) -> Option<&Arc<super::ldap::LdapProvider>> {
        self.ldap.as_ref()
    }

    /// True when at least one local user exists in the users file.
    ///
    /// # Errors
    /// See [`Auth::accounts`].
    pub fn has_local_users(&self) -> Result<bool, AccountsError> {
        Ok(!self.accounts()?.is_empty())
    }

    /// The users file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The file's content now, read again only if it changed on disk.
    ///
    /// # Errors
    /// The file can't be read or isn't a users file.
    pub fn accounts(&self) -> Result<Arc<Accounts>, AccountsError> {
        let now = modified(&self.path)?;
        let mut cache = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
        if now.is_none() {
            *cache = Cached::default();
        } else if cache.modified != now {
            *cache = Cached {
                modified: now,
                accounts: Arc::new(Accounts::open(&self.path)?),
            };
        }
        Ok(Arc::clone(&cache.accounts))
    }

    /// Applies `change` to the file and writes it, one change at a time.
    ///
    /// # Errors
    /// The file can't be read or written, or `change` fails.
    pub async fn change<T: Send + 'static>(
        &self,
        change: impl FnOnce(&mut Accounts) -> Result<T, AccountsError> + Send + 'static,
    ) -> Result<T, AccountsError> {
        let _one = self.changes.lock().await;
        let path = self.path.clone();
        let done = tokio::task::spawn_blocking(move || {
            let mut accounts = Accounts::open(&path)?;
            let out = change(&mut accounts)?;
            accounts.save(&path)?;
            Ok(out)
        })
        .await
        .map_err(|e| AccountsError::Hash(e.to_string()))?;
        // Seen at the next read even when the clock didn't tick.
        *self.cache.lock().unwrap_or_else(PoisonError::into_inner) = Cached::default();
        done
    }

    /// True when sign-in is active (local users exist, or OIDC/LDAP is configured).
    ///
    /// # Errors
    /// See [`Auth::accounts`].
    pub fn enabled(&self) -> Result<bool, AccountsError> {
        Ok(!self.accounts()?.is_empty() || self.oidc.is_some() || self.ldap.is_some())
    }

    /// Mints a Smeltd bearer session for an externally authenticated identity
    /// (OIDC or LDAP) carrying its mapped `role` and `groups`.
    ///
    /// # Errors
    /// System randomness unavailable.
    pub fn issue_external_session(
        &self,
        user: String,
        role: Role,
        groups: Vec<String>,
        via: Via,
    ) -> Result<(String, SystemTime), AccountsError> {
        let token = new_secret(SESSION_PREFIX)?;
        let now = Instant::now();
        let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        sessions.retain(|_, s| s.expires > now);
        sessions.insert(
            digest(&token),
            Session {
                user,
                password: None,
                role: Some(role),
                groups,
                via,
                expires: now + SESSION_TTL,
            },
        );
        Ok((token, SystemTime::now() + SESSION_TTL))
    }

    /// Checks `password` for `user` off the async threads (argon2 is slow
    /// on purpose) and starts a session; `None` when they don't match.
    ///
    /// # Errors
    /// The file can't be read, or no randomness for the token.
    pub async fn sign_in(
        &self,
        user: String,
        password: String,
    ) -> Result<Option<(String, SystemTime)>, AccountsError> {
        let accounts = self.accounts()?;
        // Never closed, so this only waits.
        let _turn = self.checks.acquire().await.ok();
        let found = tokio::task::spawn_blocking(move || {
            accounts
                .check_password(&user, &password)
                .map(|u| (u.name.clone(), u.password.clone()))
        })
        .await
        .map_err(|e| AccountsError::Hash(e.to_string()))?;
        let Some((user, password)) = found else {
            return Ok(None);
        };
        let token = new_secret(SESSION_PREFIX)?;
        let now = Instant::now();
        let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        sessions.retain(|_, s| s.expires > now);
        sessions.insert(
            digest(&token),
            Session {
                user,
                password: Some(password),
                role: None,
                groups: Vec::new(),
                via: Via::Session,
                expires: now + SESSION_TTL,
            },
        );
        Ok(Some((token, SystemTime::now() + SESSION_TTL)))
    }

    /// Ends the session of `token`; true if there was one.
    pub fn sign_out(&self, token: &str) -> bool {
        self.sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&digest(token))
            .is_some()
    }

    /// Who sent `token` (a session or an API token), if anyone.
    ///
    /// # Errors
    /// See [`Auth::accounts`].
    pub fn caller(&self, token: &str) -> Result<Option<Caller>, AccountsError> {
        let accounts = self.accounts()?;
        let hash = digest(token);
        let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(s) = sessions.get(&hash) {
            if s.expires <= Instant::now() {
                sessions.remove(&hash);
                return Ok(None);
            }
            if let Some(pw) = &s.password {
                let current = accounts.user(&s.user).filter(|u| &u.password == pw);
                if let Some(user) = current {
                    return Ok(Some(Caller {
                        user: user.name.clone(),
                        role: user.role,
                        via: Via::Session,
                        groups: Vec::new(),
                    }));
                }
                sessions.remove(&hash);
                return Ok(None);
            }
            return Ok(Some(Caller {
                user: s.user.clone(),
                role: s.role.unwrap_or(Role::Viewer),
                via: s.via,
                groups: s.groups.clone(),
            }));
        }
        drop(sessions);
        Ok(accounts.token(token).and_then(|t| {
            accounts.user(&t.user).map(|u| Caller {
                user: u.name.clone(),
                role: u.role,
                via: Via::Token,
                groups: Vec::new(),
            })
        }))
    }

    /// A one-use ticket for `user`, good for [`TICKET_TTL`]: browsers can't
    /// send headers with a WebSocket, so they ask for one over HTTP first
    /// and put it in the socket's URL. It is useless once used.
    ///
    /// # Errors
    /// No randomness for the ticket.
    pub fn ticket(&self, user: &str) -> Result<String, AccountsError> {
        let ticket = new_secret(TICKET_PREFIX)?;
        let now = Instant::now();
        let mut tickets = self.tickets.lock().unwrap_or_else(PoisonError::into_inner);
        tickets.retain(|_, (_, expires)| *expires > now);
        tickets.insert(digest(&ticket), (user.to_owned(), now + TICKET_TTL));
        Ok(ticket)
    }

    /// Who the ticket `ticket` was made for, using it up; `None` when it
    /// is unknown, used, expired, or its user is gone.
    ///
    /// # Errors
    /// See [`Auth::accounts`].
    pub fn redeem(&self, ticket: &str) -> Result<Option<Caller>, AccountsError> {
        let taken = self
            .tickets
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&digest(ticket));
        let Some((user, _)) = taken.filter(|(_, e)| *e > Instant::now()) else {
            return Ok(None);
        };
        Ok(self.accounts()?.user(&user).map(|u| Caller {
            user: u.name.clone(),
            role: u.role,
            via: Via::Session,
            groups: Vec::new(),
        }))
    }
}

#[cfg(test)]
mod tests;
