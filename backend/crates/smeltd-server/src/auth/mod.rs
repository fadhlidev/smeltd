//! Sign-in: users with a password, API tokens for scripts and CI, and
//! three roles (viewer, editor, admin).
//!
//! Users live in a JSON file outside the project ([`accounts`], managed
//! with `smeltd user` and `smeltd token`). While it holds no user, sign-in
//! is off and every request may do everything, as before any user exists.
//! Once there is one, every `/api/v1` route needs `Authorization: Bearer
//! <token>` with a session token (from `POST /auth/login`) or an API token;
//! see [`guard`] for what each role may do and which routes stay open.
//!
//! Routes under `/api/v1`:
//! - `GET /auth/me`: who is asking, with their role
//! - `POST /auth/login` `{ "user", "password" }`: a session token
//! - `POST /auth/logout`: ends the session sent
//! - `POST /auth/ticket`: a one-use ticket for a run's events socket
//!   (`?ticket=`), since browsers can't set headers on a WebSocket
//! - `GET /auth/tokens`, `POST /auth/tokens` `{ "name" }`,
//!   `DELETE /auth/tokens/{id}`: the caller's own API tokens

pub mod accounts;
pub mod guard;
pub mod ldap;
pub mod oidc;
pub mod rbac;
mod routes;
#[cfg(test)]
mod sso_tests;
pub mod store;

pub use accounts::{Accounts, AccountsError, Role, default_file};
pub use guard::guard;
pub use ldap::{LdapConfig, LdapProvider};
pub use oidc::{ExternalIdentity, OidcConfig, OidcProvider};
pub use rbac::{AccessTarget, Effect, Permission, PolicyRule, RbacPolicy, RbacStore};
pub use routes::routes;
pub use store::{Auth, Caller, Via};
