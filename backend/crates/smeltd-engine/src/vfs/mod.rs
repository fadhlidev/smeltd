//! Where a file node's or task's file is: on this machine, or remote
//! (`s3://`, `gs://`, `azblob://`, `ftp(s)://`, `http(s)://`).
//!
//! ```yaml
//! - id: orders
//!   type: csv_file_input
//!   file: s3://lake/raw/orders-*.csv
//!   storage: lake          # storages/lake.yaml: type, region, keys
//! ```
//!
//! A remote name logs in with the storage file named by `storage`, read
//! by the run like a connection file; without one, the environment's
//! default login (AWS or Google variables and instance roles) is used.
//! Local names keep their plain-file fast path.

mod remote;
pub mod storage;
pub mod url;

use std::path::{Path, PathBuf};

use serde_json::Value;
use smeltd_core::{Diagnostic, KeyPath};
use smeltd_spec::storage::{DIR, is_storage_name, parse_storage_file};

pub(crate) use remote::operator;
pub use storage::{Storage, StorageRef};
pub use url::{RemoteUrl, Scheme, is_remote};

use crate::connections::resolve::Kind;
use crate::vars::RunVars;

/// The config key naming a storage.
pub(crate) const KEY: &str = "storage";

/// Storage files: `storage: <name>` from `storages/`.
pub(crate) const STORAGE: Kind = Kind {
    key: KEY,
    dir: DIR,
    is_name: is_storage_name,
    parse: parse_storage_file,
    finish: credential_path,
};

/// Makes a relative `credential_path` absolute from `project`, so it means
/// the same file whichever folder the run starts in.
fn credential_path(m: &mut serde_json::Map<String, Value>, project: &Path) {
    if let Some(Value::String(p)) = m.get_mut("credential_path")
        && !p.trim().is_empty()
        && Path::new(p.as_str()).is_relative()
    {
        *p = project.join(p.as_str()).to_string_lossy().into_owned();
    }
}

/// A file to read or write.
#[derive(Debug, Clone)]
pub(crate) enum Place {
    /// A file on this machine.
    Local(PathBuf),
    /// A remote file and the storage to log in with.
    Remote {
        /// The file's name, split.
        url: RemoteUrl,
        /// Login; `None` for the environment's default.
        storage: Option<Box<Storage>>,
    },
}

impl Place {
    /// The full name, for messages and the file name field.
    pub(crate) fn shown(&self) -> String {
        match self {
            Self::Local(p) => p.display().to_string(),
            Self::Remote { url, .. } => url.to_string(),
        }
    }

    /// The file name, without its folder.
    pub(crate) fn name(&self) -> Option<&str> {
        match self {
            Self::Local(p) => p.file_name().and_then(|n| n.to_str()),
            Self::Remote { url, .. } => Some(&url.name),
        }
    }

    /// The file `name` in the same folder.
    #[must_use]
    pub(crate) fn with_name(&self, name: &str) -> Self {
        match self {
            Self::Local(p) => Self::Local(p.parent().unwrap_or(Path::new("/")).join(name)),
            Self::Remote { url, storage } => Self::Remote {
                url: url.with_name(name),
                storage: storage.clone(),
            },
        }
    }

    /// The place `shown` names: a remote name as it is (default login),
    /// anything else as a local path. For file lists handed between tasks.
    pub(crate) fn from_shown(shown: &str) -> Self {
        match url::parse(shown) {
            Ok(Some(url)) => Self::Remote { url, storage: None },
            _ => Self::Local(PathBuf::from(shown)),
        }
    }
}

/// Checks a `file` key that may hold a remote name: a remote name must be
/// well formed. Names with `${...}` references are checked once filled in.
///
/// # Errors
/// A badly formed remote name, at `at`.
pub(crate) fn check_name(file: &str, at: KeyPath) -> Result<(), Diagnostic> {
    url::parse(file).map(drop).map_err(|d| d.at_path(at))
}

impl RunVars {
    /// Where `file` (with the step's `storage`) is: a remote name with its
    /// login, else a local path found like [`RunVars::locate`].
    ///
    /// # Errors
    /// A bad remote name, a storage that wasn't read (no project), a
    /// storage given for a local name, or a relative local name without a
    /// base folder.
    pub(crate) fn place(
        &self,
        file: &str,
        storage: Option<&StorageRef>,
    ) -> Result<Place, Diagnostic> {
        let at = KeyPath::root().key(KEY);
        match url::parse(file)? {
            Some(url) => {
                let storage = match storage {
                    None => None,
                    Some(StorageRef::Named(name)) => {
                        return Err(Diagnostic::error(format!(
                            "storage \"{name}\" wasn't read: run the definition from its project."
                        ))
                        .at_path(at));
                    }
                    Some(StorageRef::Resolved(s)) => Some(s.clone()),
                };
                Ok(Place::Remote { url, storage })
            }
            None if storage.is_some() => Err(Diagnostic::error(format!(
                "\"storage\" is for remote files (s3://, gs://, azblob://, ftp://, http://), but \"{file}\" is on this machine. Remove \"storage\" or use a remote name."
            ))
            .at_path(at)),
            None => Ok(Place::Local(self.locate(file)?)),
        }
    }
}

#[cfg(test)]
mod e2e_tests;
#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::RunContext;

    /// Variables of a run started in `/w`.
    fn vars() -> RunVars {
        RunVars::new(
            RunContext::new()
                .with_process_env(std::iter::empty::<(String, String)>())
                .with_project_dir("/w"),
            Default::default(),
            String::new(),
        )
    }

    /// A read storage of `v`.
    fn resolved(v: serde_json::Value) -> StorageRef {
        serde_json::from_value(v).expect("storage")
    }

    /// The local path of `p`, if it has one.
    fn local(p: &Place) -> Option<&Path> {
        match p {
            Place::Local(p) => Some(p),
            Place::Remote { .. } => None,
        }
    }

    /// Local and remote names become places; storages go with remote ones.
    #[test]
    fn places_files() {
        let v = vars();
        let p = v.place("in/a.csv", None).expect("local");
        assert_eq!(local(&p), Some(Path::new("/w/in/a.csv")));
        assert_eq!(
            (p.shown(), p.name()),
            ("/w/in/a.csv".to_owned(), Some("a.csv"))
        );
        assert_eq!(local(&p.with_name("b.csv")), Some(Path::new("/w/in/b.csv")));
        let s = resolved(json!({"type": "s3", "name": "lake", "region": "eu"}));
        let p = v.place("s3://b/raw/*.csv", Some(&s)).expect("remote");
        assert_eq!(local(&p), None);
        assert_eq!(
            (p.shown(), p.name()),
            ("s3://b/raw/*.csv".to_owned(), Some("*.csv"))
        );
        let q = p.with_name("x.csv");
        assert_eq!(q.shown(), "s3://b/raw/x.csv");
        assert!(matches!(
            &q,
            Place::Remote {
                storage: Some(_),
                ..
            }
        ));
        assert!(matches!(
            Place::from_shown("gs://b/x"),
            Place::Remote { storage: None, .. }
        ));
        assert!(matches!(Place::from_shown("/a/b"), Place::Local(_)));
    }

    /// Unread storages, storages for local names and bad names are refused.
    #[test]
    fn refuses_bad_places() {
        let v = vars();
        let named = StorageRef::Named("lake".into());
        let d = v.place("s3://b/x", Some(&named)).expect_err("unread");
        assert!(d.summary.contains("wasn't read"), "{}", d.summary);
        let s = resolved(json!({"type": "s3"}));
        let d = v.place("a.csv", Some(&s)).expect_err("local");
        assert!(d.summary.contains("is for remote files"), "{}", d.summary);
        assert_eq!(d.location.path, Some(KeyPath::root().key("storage")));
        assert!(v.place("foo://x/y", None).is_err());
        assert!(check_name("s3://", KeyPath::root().key("file")).is_err());
        assert!(check_name("${D}/a.csv", KeyPath::root().key("file")).is_ok());
    }

    /// Relative key files are anchored at the project.
    #[test]
    fn anchors_credential_files() {
        let mut m = serde_json::Map::new();
        m.insert("credential_path".into(), json!("keys/sa.json"));
        credential_path(&mut m, Path::new("/p"));
        assert_eq!(m["credential_path"], json!("/p/keys/sa.json"));
        m.insert("credential_path".into(), json!("/abs.json"));
        credential_path(&mut m, Path::new("/p"));
        assert_eq!(m["credential_path"], json!("/abs.json"));
    }
}
