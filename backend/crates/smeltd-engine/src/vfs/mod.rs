//! Where a file node's or task's file is: on this machine, or remote
//! (`s3://`, `gs://`, `azblob://`, `ftp(s)://`, `sftp://`, `http(s)://`).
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
//!
//! Compressed files read transparently: a name ending in `.gz` is
//! decompressed as it is read, a `.zip` archive stands for the files in
//! it, and `orders.zip!2026/jan.csv` (or `orders.zip!*.csv`) picks files
//! inside one. Files inside archives can only be read.

mod remote;
mod sftp;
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

/// What separates a zip archive from the file inside it:
/// `orders.zip!jan.csv`.
const ENTRY_MARK: &str = ".zip!";

/// `file` split into the archive and the file inside it, when it names one
/// (`a.zip!b.csv` gives `a.zip` and `b.csv`); else `file` and `None`. The
/// mark is found whatever the case of `.zip`.
pub(crate) fn split_entry(file: &str) -> (&str, Option<&str>) {
    // Lowercasing ASCII keeps byte offsets, so `i` indexes `file` too.
    match file.to_ascii_lowercase().find(ENTRY_MARK) {
        Some(i) => {
            let cut = i + ENTRY_MARK.len() - 1;
            (&file[..cut], Some(&file[cut + 1..]))
        }
        None => (file, None),
    }
}

/// Checks the part of `file` after `!`: a relative name inside the archive.
///
/// # Errors
/// An empty name, a leading `/`, or `.`/`..` parts.
fn check_entry(file: &str, entry: &str) -> Result<(), Diagnostic> {
    let bad = |why: &str| {
        Err(
            Diagnostic::error(format!("\"{file}\" isn't a usable file name: {why}"))
                .with_detail(format!("zip entry \"{entry}\"")),
        )
    };
    if entry.is_empty() {
        return bad("give the file inside the archive after \"!\".");
    }
    if entry.starts_with('/') {
        return bad("names inside an archive don't start with \"/\".");
    }
    if entry.split('/').any(|p| p == "." || p == "..") {
        return bad("\".\" and \"..\" can't be used inside an archive.");
    }
    Ok(())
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
    /// A file inside a zip archive. Read only.
    Entry {
        /// The archive (never itself an `Entry`).
        archive: Box<Place>,
        /// Name inside the archive, `/`-separated; may be a pattern.
        entry: String,
    },
}

impl Place {
    /// The full name, for messages and the file name field.
    pub(crate) fn shown(&self) -> String {
        match self {
            Self::Local(p) => p.display().to_string(),
            Self::Remote { url, .. } => url.to_string(),
            Self::Entry { archive, entry } => format!("{}!{entry}", archive.shown()),
        }
    }

    /// The file name, without its folder.
    pub(crate) fn name(&self) -> Option<&str> {
        match self {
            Self::Local(p) => p.file_name().and_then(|n| n.to_str()),
            Self::Remote { url, .. } => Some(&url.name),
            Self::Entry { entry, .. } => entry.rsplit('/').next(),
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
            Self::Entry { archive, entry } => Self::Entry {
                archive: archive.clone(),
                entry: match entry.rsplit_once('/') {
                    Some((dir, _)) => format!("{dir}/{name}"),
                    None => name.to_owned(),
                },
            },
        }
    }

    /// The place `shown` names: a remote name as it is (default login),
    /// anything else as a local path; `a.zip!b` as a file inside an
    /// archive. For file lists handed between tasks.
    pub(crate) fn from_shown(shown: &str) -> Self {
        let (outer, entry) = split_entry(shown);
        let place = match url::parse(outer) {
            Ok(Some(url)) => Self::Remote { url, storage: None },
            _ => Self::Local(PathBuf::from(outer)),
        };
        match entry {
            Some(entry) => Self::Entry {
                archive: Box::new(place),
                entry: entry.to_owned(),
            },
            None => place,
        }
    }
}

/// Checks a `file` key that may hold a remote name: a remote name must be
/// well formed. Names with `${...}` references are checked once filled in.
///
/// # Errors
/// A badly formed remote name, at `at`.
pub(crate) fn check_name(file: &str, at: KeyPath) -> Result<(), Diagnostic> {
    let (outer, entry) = split_entry(file);
    if let Some(entry) = entry {
        check_entry(file, entry).map_err(|d| d.at_path(at.clone()))?;
    }
    url::parse(outer).map(drop).map_err(|d| d.at_path(at))
}

impl RunVars {
    /// Where `file` (with the step's `storage`) is: a remote name with its
    /// login, else a local path found like [`RunVars::locate`]; with
    /// `.zip!`, a file inside that archive.
    ///
    /// # Errors
    /// A bad remote or entry name, a storage that wasn't read (no
    /// project), a storage given for a local name, or a relative local
    /// name without a base folder.
    pub(crate) fn place(
        &self,
        file: &str,
        storage: Option<&StorageRef>,
    ) -> Result<Place, Diagnostic> {
        let (outer, entry) = split_entry(file);
        let place = self.plain_place(outer, storage)?;
        match entry {
            None => Ok(place),
            Some(entry) => {
                check_entry(file, entry)?;
                Ok(Place::Entry {
                    archive: Box::new(place),
                    entry: entry.to_owned(),
                })
            }
        }
    }

    /// [`RunVars::place`] for a name without an archive entry.
    ///
    /// # Errors
    /// As [`RunVars::place`].
    fn plain_place(&self, file: &str, storage: Option<&StorageRef>) -> Result<Place, Diagnostic> {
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
                "\"storage\" is for remote files (s3://, gs://, azblob://, ftp://, sftp://, http://), but \"{file}\" is on this machine. Remove \"storage\" or use a remote name."
            ))
            .at_path(at)),
            None => Ok(Place::Local(self.locate(file)?)),
        }
    }
}

#[cfg(test)]
mod e2e_tests;
#[cfg(test)]
mod sftp_e2e_tests;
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
            Place::Remote { .. } | Place::Entry { .. } => None,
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

    /// Archive entries split off at `.zip!`, whatever the case.
    #[test]
    fn splits_entries() {
        assert_eq!(split_entry("a.zip!b/c.csv"), ("a.zip", Some("b/c.csv")));
        assert_eq!(split_entry("A.ZIP!x"), ("A.ZIP", Some("x")));
        assert_eq!(split_entry("a.zip!"), ("a.zip", Some("")));
        assert_eq!(split_entry("a.zip"), ("a.zip", None));
        assert_eq!(split_entry("a!b.csv"), ("a!b.csv", None));
    }

    /// Entries become places inside their archive, local or remote.
    #[test]
    fn places_entries() {
        let v = vars();
        let p = v.place("in/a.zip!d/*.csv", None).expect("entry");
        assert_eq!(p.shown(), "/w/in/a.zip!d/*.csv");
        assert_eq!(p.name(), Some("*.csv"));
        assert_eq!(local(outer(&p)), Some(Path::new("/w/in/a.zip")));
        assert_eq!(p.with_name("x.csv").shown(), "/w/in/a.zip!d/x.csv");
        let flat = v.place("a.zip!x", None).expect("entry");
        assert_eq!(flat.with_name("y").shown(), "/w/a.zip!y");
        let s = resolved(json!({"type": "s3"}));
        let r = v.place("s3://b/a.zip!x.csv", Some(&s)).expect("remote");
        assert!(matches!(
            outer(&r),
            Place::Remote {
                storage: Some(_),
                ..
            }
        ));
        assert_eq!(outer(outer(&r)).shown(), "s3://b/a.zip");
        let back = Place::from_shown("s3://b/a.zip!x.csv");
        assert_eq!(back.shown(), "s3://b/a.zip!x.csv");
        assert!(matches!(back, Place::Entry { .. }));
    }

    /// Entry names must be relative and plain.
    #[test]
    fn refuses_bad_entries() {
        let v = vars();
        for (f, why) in [
            ("a.zip!", "after \"!\""),
            ("a.zip!/x", "don't start"),
            ("a.zip!d/../x", "can't be used inside"),
        ] {
            let d = v.place(f, None).expect_err(f);
            assert!(d.summary.contains(why), "{f}: {}", d.summary);
            let d = check_name(f, KeyPath::root().key("file")).expect_err(f);
            assert_eq!(d.location.path, Some(KeyPath::root().key("file")));
        }
        assert!(check_name("s3://b/a.zip!x.csv", KeyPath::root()).is_ok());
        assert!(check_name("s3://a.zip!x.csv", KeyPath::root()).is_err());
    }

    /// The archive of `p`, or `p` when it is no entry.
    fn outer(p: &Place) -> &Place {
        match p {
            Place::Entry { archive, .. } => archive,
            other => other,
        }
    }
}
