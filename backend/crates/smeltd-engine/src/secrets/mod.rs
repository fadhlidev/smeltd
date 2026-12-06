//! Secrets for `${secret:NAME}` references.
//!
//! A secret's value comes from the first provider that has it:
//! 1. the process environment variable `SMELTD_SECRET_<NAME>` (handy in
//!    containers and CI),
//! 2. the local encrypted store ([`SecretStore`], `smeltd secret set`).
//!
//! Values never live in definition files and never reach `${NAME}`: plain
//! variables can't read `SMELTD_*` process variables.
//!
//! Where the store lives ([`StoreLocation`]):
//! - `SMELTD_SECRETS_FILE`, default `<config dir>/smeltd/secrets.json`;
//! - master key from `SMELTD_MASTER_KEY` (base64), else the file
//!   `SMELTD_MASTER_KEY_FILE`, default `<config dir>/smeltd/master.key`.
//!
//! `<config dir>` is the per-user config folder (`~/.config` on Linux).

pub mod aws;
pub mod azure;
pub mod backend;
#[cfg(test)]
mod backend_tests;
pub mod gcp;
mod store;
pub mod vault;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

pub use backend::{BACKEND_ENV, SecretBackend};
pub use store::{MasterKey, SecretStore};

/// Prefix of process variables that hold secrets.
pub const ENV_PREFIX: &str = "SMELTD_SECRET_";

/// Why a secret or the store can't be used. Messages name the secret or file
/// but never a value or key.
#[derive(Debug, thiserror::Error)]
pub enum SecretError {
    /// No key file at this path.
    #[error("no master key at {0}")]
    NoKey(PathBuf),
    /// The store has values but no key was given to read them.
    #[error("no master key given to read the secret store")]
    NoKeyGiven,
    /// The key text isn't base64 of 32 bytes.
    #[error("master key is not valid: {0}")]
    BadKey(String),
    /// The store file isn't a store this version understands.
    #[error("{0} is not a secret store: {1}")]
    BadFile(PathBuf, String),
    /// Reading or writing a file failed.
    #[error("{0}: {1}")]
    Io(PathBuf, #[source] std::io::Error),
    /// Not a valid secret name.
    #[error("`{0}` is not a valid secret name")]
    BadName(String),
    /// The stored value doesn't decrypt with this key (other key, or altered).
    #[error("secret `{0}` can't be decrypted with this master key")]
    Undecryptable(String),
    /// The value is longer than the cipher allows.
    #[error("secret `{0}` is too long to encrypt")]
    TooLong(String),
    /// An external secret backend could not be configured or queried.
    #[error("external secret backend error: {0}")]
    Backend(String),
}

/// Where the local store and its master key are.
#[derive(Clone, PartialEq, Eq)]
pub struct StoreLocation {
    /// Store file.
    pub file: PathBuf,
    /// Key file, used when [`StoreLocation::key`] is not set.
    pub key_file: PathBuf,
    /// Key text (base64) given directly, e.g. from `SMELTD_MASTER_KEY`.
    pub key: Option<String>,
}

impl std::fmt::Debug for StoreLocation {
    /// Shows the paths, and only whether a key text is set.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoreLocation")
            .field("file", &self.file)
            .field("key_file", &self.key_file)
            .field("key", &self.key.as_ref().map(|_| "***"))
            .finish()
    }
}

impl StoreLocation {
    /// The location from the process environment (see the module docs).
    pub fn from_env() -> Self {
        Self::from_vars(|k| std::env::var(k).ok())
    }

    /// The location from variables read through `var`.
    pub fn from_vars(var: impl Fn(&str) -> Option<String>) -> Self {
        let base = dirs::config_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join("smeltd");
        Self {
            file: var("SMELTD_SECRETS_FILE")
                .map_or_else(|| base.join("secrets.json"), PathBuf::from),
            key_file: var("SMELTD_MASTER_KEY_FILE")
                .map_or_else(|| base.join("master.key"), PathBuf::from),
            key: var("SMELTD_MASTER_KEY").filter(|k| !k.trim().is_empty()),
        }
    }

    /// Opens the store with its key. With `for_writing`, a missing key file
    /// is created with a new key; otherwise a missing key only matters when
    /// a value is read ([`SecretError::NoKeyGiven`]).
    ///
    /// # Errors
    /// The store or key can't be read, or the key isn't valid.
    pub fn open(&self, for_writing: bool) -> Result<SecretStore, SecretError> {
        let store = SecretStore::open(&self.file)?;
        let key = match (&self.key, for_writing) {
            (Some(text), _) => MasterKey::from_base64(text)?,
            (None, true) => MasterKey::load_or_create(&self.key_file)?,
            (None, false) => match MasterKey::load(&self.key_file) {
                Ok(k) => k,
                Err(SecretError::NoKey(_)) => return Ok(store),
                Err(e) => return Err(e),
            },
        };
        Ok(store.with_key(key))
    }
}

/// Every provider of one run, in lookup order:
/// 1. `SMELTD_SECRET_<NAME>` environment variables,
/// 2. optional external secret backend (`SMELTD_SECRET_BACKEND`: Vault, AWS, Azure, GCP),
/// 3. local encrypted store (`secrets.json`).
#[derive(Debug, Clone, Default)]
pub struct Secrets {
    /// `SMELTD_SECRET_<NAME>` process variables, by `NAME`.
    env: BTreeMap<String, String>,
    /// Optional external secret backend (Vault, AWS, Azure, GCP).
    backend: Option<Arc<dyn SecretBackend>>,
    /// The local store, if one is used.
    store: Option<Arc<SecretStore>>,
}

impl Secrets {
    /// Providers from `vars` (process variables; only `SMELTD_SECRET_*` are
    /// kept) and an optional store.
    pub fn new(
        vars: impl IntoIterator<Item = (String, String)>,
        store: Option<Arc<SecretStore>>,
    ) -> Self {
        let env = vars
            .into_iter()
            .filter_map(|(k, v)| Some((k.strip_prefix(ENV_PREFIX)?.to_owned(), v)))
            .filter(|(k, _)| !k.is_empty())
            .collect();
        Self {
            env,
            backend: None,
            store,
        }
    }

    /// Providers for a run: `SMELTD_SECRET_*` among `vars`, any configured
    /// external backend (`SMELTD_SECRET_BACKEND`), then the store at `at`
    /// (read only; a missing store is empty).
    ///
    /// # Errors
    /// The external backend configuration is invalid, or the store/key can't be read.
    pub fn for_run(
        vars: impl IntoIterator<Item = (String, String)>,
        at: &StoreLocation,
    ) -> Result<Self, SecretError> {
        let all: Vec<(String, String)> = vars.into_iter().collect();
        let lookup: BTreeMap<&str, &str> =
            all.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        let backend = backend::from_vars(|k| lookup.get(k).map(|v| (*v).to_owned()))?;
        Ok(Self::new(all, Some(Arc::new(at.open(false)?))).with_backend(backend))
    }

    /// Same providers with `backend` as the external secret backend.
    #[must_use]
    pub fn with_backend(mut self, backend: Option<Arc<dyn SecretBackend>>) -> Self {
        self.backend = backend;
        self
    }

    /// Same providers with `store` as the local store.
    #[must_use]
    pub fn with_store(mut self, store: Option<Arc<SecretStore>>) -> Self {
        self.store = store;
        self
    }

    /// The value of secret `name`, or `None` if no provider has it.
    ///
    /// # Errors
    /// The external backend fails or the store has it but can't decrypt it
    /// (see [`SecretStore::get`]).
    pub fn get(&self, name: &str) -> Result<Option<String>, SecretError> {
        if let Some(v) = self.env.get(name) {
            return Ok(Some(v.clone()));
        }
        if let Some(b) = &self.backend
            && let Some(v) = b.get(name)?
        {
            return Ok(Some(v));
        }
        match &self.store {
            Some(s) => s.get(name),
            None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A store in a fresh folder holding `A=from-store` and `B=store-b`.
    fn store() -> Arc<SecretStore> {
        let path = std::env::temp_dir().join(format!(
            "smeltd-secrets-{}-providers.json",
            std::process::id()
        ));
        let mut s = SecretStore::open(path)
            .expect("open")
            .with_key(MasterKey::generate());
        s.set("A", "from-store").expect("set");
        s.set("B", "store-b").expect("set");
        Arc::new(s)
    }

    /// The environment wins over the store; other variables are ignored.
    #[test]
    fn env_then_store() {
        let s = Secrets::new(
            [
                ("SMELTD_SECRET_A".to_owned(), "from-env".to_owned()),
                ("SMELTD_SECRET_".to_owned(), "x".to_owned()),
                ("C".to_owned(), "plain".to_owned()),
            ],
            Some(store()),
        );
        assert_eq!(s.get("A").expect("a").as_deref(), Some("from-env"));
        assert_eq!(s.get("B").expect("b").as_deref(), Some("store-b"));
        assert_eq!(s.get("C").expect("c"), None);
        assert_eq!(s.get("").expect("empty"), None);
        let none = Secrets::default();
        assert_eq!(none.get("A").expect("none"), None);
        let only_store = none.with_store(Some(store()));
        assert_eq!(
            only_store.get("A").expect("a").as_deref(),
            Some("from-store")
        );
    }

    /// Lookup over a fixed set of variables.
    fn vars(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let m: BTreeMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |k| m.get(k).cloned()
    }

    /// Paths come from `SMELTD_SECRETS_FILE` / `SMELTD_MASTER_KEY_FILE`,
    /// else the per-user config folder.
    #[test]
    fn locations() {
        let l = StoreLocation::from_vars(vars(&[
            ("SMELTD_SECRETS_FILE", "/x/s.json"),
            ("SMELTD_MASTER_KEY_FILE", "/x/k"),
        ]));
        assert_eq!(l.file, PathBuf::from("/x/s.json"));
        assert_eq!(l.key_file, PathBuf::from("/x/k"));
        assert_eq!(l.key, None);
        let d = StoreLocation::from_vars(vars(&[("SMELTD_MASTER_KEY", "abc")]));
        assert!(
            d.file.ends_with("smeltd/secrets.json"),
            "{}",
            d.file.display()
        );
        assert!(d.key_file.ends_with("smeltd/master.key"));
        assert_eq!(d.key.as_deref(), Some("abc"));
        assert!(!format!("{d:?}").contains("abc"));
    }

    /// Opening for writing creates the key; opening for reading never does,
    /// and a store without values needs no key.
    #[test]
    fn open_store() {
        let dir = std::env::temp_dir().join(format!("smeltd-secrets-{}-loc", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let at = |key: Option<&str>| StoreLocation {
            file: dir.join("s.json"),
            key_file: dir.join("k"),
            key: key.map(str::to_owned),
        };
        let empty = at(None).open(false).expect("read empty");
        assert_eq!(empty.names().count(), 0);
        assert!(!dir.join("k").exists());
        let mut w = at(None).open(true).expect("write");
        assert!(dir.join("k").exists());
        w.set("A", "v").expect("set");
        w.save().expect("save");
        let r = at(None).open(false).expect("read");
        assert_eq!(r.get("A").expect("get").as_deref(), Some("v"));
        let key = std::fs::read_to_string(dir.join("k")).expect("key");
        std::fs::remove_file(dir.join("k")).expect("rm");
        let r = at(None).open(false).expect("names only");
        assert!(matches!(r.get("A"), Err(SecretError::NoKeyGiven)));
        let r = at(Some(&key)).open(false).expect("key from text");
        assert_eq!(r.get("A").expect("get").as_deref(), Some("v"));
        assert!(matches!(
            at(Some("bad")).open(false),
            Err(SecretError::BadKey(_))
        ));
        let s = Secrets::for_run(std::iter::empty(), &at(Some(&key))).expect("run");
        assert_eq!(s.get("A").expect("get").as_deref(), Some("v"));
    }

    /// Error messages name things, never values.
    #[test]
    fn messages() {
        assert_eq!(
            SecretError::Undecryptable("DB".into()).to_string(),
            "secret `DB` can't be decrypted with this master key"
        );
        assert_eq!(
            SecretError::NoKeyGiven.to_string(),
            "no master key given to read the secret store"
        );
    }
}
