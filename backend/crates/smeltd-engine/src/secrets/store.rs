//! Local secret store: one JSON file whose values are each encrypted with
//! AES-256-GCM under a master key kept outside the project.
//!
//! File layout (safe to commit; useless without the key):
//! `{ "version": 1, "cipher": "aes-256-gcm", "secrets": { "NAME": "<base64>" } }`
//! where each value is base64 of `nonce (12 bytes) || ciphertext || tag`. The
//! secret's name is the associated data, so a value moved to another name
//! no longer decrypts.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};

use aes_gcm::aead::{Aead, Generate, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Key, Nonce};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use serde::{Deserialize, Serialize};

use super::SecretError;

/// Bytes of nonce in front of every stored value.
const NONCE_LEN: usize = 12;
/// File format version written by this code.
const VERSION: u32 = 1;
/// Cipher name written to the file, checked on read.
const CIPHER: &str = "aes-256-gcm";

/// The 256-bit master key. `Debug` never prints the bytes.
#[derive(Clone)]
pub struct MasterKey(Key<Aes256Gcm>);

impl std::fmt::Debug for MasterKey {
    /// Prints a placeholder: the key must never reach logs.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MasterKey(***)")
    }
}

impl MasterKey {
    /// A fresh random key from the OS random source.
    pub fn generate() -> Self {
        Self(Key::<Aes256Gcm>::generate())
    }

    /// Reads a key written as base64 (surrounding whitespace ignored).
    ///
    /// # Errors
    /// [`SecretError::BadKey`] if it isn't base64 of exactly 32 bytes.
    pub fn from_base64(text: &str) -> Result<Self, SecretError> {
        let bytes = BASE64_STANDARD
            .decode(text.trim())
            .map_err(|e| SecretError::BadKey(e.to_string()))?;
        Key::<Aes256Gcm>::try_from(bytes.as_slice())
            .map(Self)
            .map_err(|_| SecretError::BadKey(format!("{} bytes, expected 32", bytes.len())))
    }

    /// The key as base64, the form [`MasterKey::from_base64`] reads.
    pub fn to_base64(&self) -> String {
        BASE64_STANDARD.encode(self.0.as_slice())
    }

    /// Reads the key file at `path`.
    ///
    /// # Errors
    /// [`SecretError::NoKey`] if the file doesn't exist, [`SecretError::Io`]
    /// if it can't be read, [`SecretError::BadKey`] if its content isn't a key.
    pub fn load(path: &Path) -> Result<Self, SecretError> {
        match std::fs::read_to_string(path) {
            Ok(text) => Self::from_base64(&text),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                Err(SecretError::NoKey(path.to_owned()))
            }
            Err(e) => Err(SecretError::Io(path.to_owned(), e)),
        }
    }

    /// Reads the key file at `path`, or creates it with a new key (folders
    /// included; owner-only permissions on Unix) when it doesn't exist.
    ///
    /// # Errors
    /// As [`MasterKey::load`], plus [`SecretError::Io`] if it can't be created.
    pub fn load_or_create(path: &Path) -> Result<Self, SecretError> {
        match Self::load(path) {
            Err(SecretError::NoKey(_)) => {
                let key = Self::generate();
                let io = |e| SecretError::Io(path.to_owned(), e);
                if let Some(dir) = path.parent() {
                    std::fs::create_dir_all(dir).map_err(io)?;
                }
                let mut file = owner_only().create_new(true).open(path).map_err(io)?;
                writeln!(file, "{}", key.to_base64()).map_err(io)?;
                Ok(key)
            }
            other => other,
        }
    }

    /// The cipher for this key.
    fn cipher(&self) -> Aes256Gcm {
        Aes256Gcm::new(&self.0)
    }
}

/// Open options for a new file only the owner can read (Unix), for the key.
fn owner_only() -> std::fs::OpenOptions {
    let mut o = std::fs::OpenOptions::new();
    o.write(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut o, 0o600);
    o
}

/// On-disk shape of the store.
#[derive(Debug, Default, Serialize, Deserialize)]
struct StoreFile {
    /// Format version, [`VERSION`].
    version: u32,
    /// Cipher name, [`CIPHER`].
    cipher: String,
    /// Encrypted values by secret name.
    secrets: BTreeMap<String, String>,
}

/// Secrets of one store file. Values stay encrypted in memory and are
/// decrypted one at a time by [`SecretStore::get`].
#[derive(Debug, Clone)]
pub struct SecretStore {
    /// The store file.
    path: PathBuf,
    /// Master key; without it names can be listed but values not read or set.
    key: Option<MasterKey>,
    /// Encrypted values by name.
    entries: BTreeMap<String, String>,
}

impl SecretStore {
    /// Reads the store at `path`; a missing file is an empty store.
    ///
    /// # Errors
    /// [`SecretError::Io`] if it can't be read, [`SecretError::BadFile`] if
    /// it isn't a store this version understands.
    pub fn open(path: impl Into<PathBuf>) -> Result<Self, SecretError> {
        let path = path.into();
        let entries = match std::fs::read(&path) {
            Ok(bytes) => {
                let bad = |why: String| SecretError::BadFile(path.clone(), why);
                let file: StoreFile =
                    serde_json::from_slice(&bytes).map_err(|e| bad(e.to_string()))?;
                if file.version != VERSION || file.cipher != CIPHER {
                    return Err(bad(format!(
                        "version {} / cipher `{}`, expected {VERSION} / `{CIPHER}`",
                        file.version, file.cipher
                    )));
                }
                file.secrets
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
            Err(e) => return Err(SecretError::Io(path, e)),
        };
        Ok(Self {
            path,
            key: None,
            entries,
        })
    }

    /// Uses `key` to read and write values.
    #[must_use]
    pub fn with_key(mut self, key: MasterKey) -> Self {
        self.key = Some(key);
        self
    }

    /// The store file's path.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Names of every stored secret, sorted.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.entries.keys().map(String::as_str)
    }

    /// The decrypted value of `name`, or `None` if it isn't stored.
    ///
    /// # Errors
    /// [`SecretError::NoKeyGiven`] without a key, [`SecretError::Undecryptable`]
    /// if the value was stored with another key or was altered.
    pub fn get(&self, name: &str) -> Result<Option<String>, SecretError> {
        let Some(stored) = self.entries.get(name) else {
            return Ok(None);
        };
        let key = self.key.as_ref().ok_or(SecretError::NoKeyGiven)?;
        let fail = || SecretError::Undecryptable(name.to_owned());
        let bytes = BASE64_STANDARD.decode(stored).map_err(|_| fail())?;
        if bytes.len() < NONCE_LEN {
            return Err(fail());
        }
        let (nonce, sealed) = bytes.split_at(NONCE_LEN);
        let nonce = Nonce::try_from(nonce).map_err(|_| fail())?;
        let plain = key
            .cipher()
            .decrypt(
                &nonce,
                Payload {
                    msg: sealed,
                    aad: name.as_bytes(),
                },
            )
            .map_err(|_| fail())?;
        String::from_utf8(plain).map(Some).map_err(|_| fail())
    }

    /// Stores `value` under `name` (in memory; call [`SecretStore::save`]).
    ///
    /// # Errors
    /// [`SecretError::BadName`] if `name` isn't a valid name,
    /// [`SecretError::NoKeyGiven`] without a key.
    pub fn set(&mut self, name: &str, value: &str) -> Result<(), SecretError> {
        if !smeltd_spec::vars::is_identifier(name) {
            return Err(SecretError::BadName(name.to_owned()));
        }
        let key = self.key.as_ref().ok_or(SecretError::NoKeyGiven)?;
        // A fresh random nonce per value; never reused with the same key.
        let nonce = Nonce::generate();
        let sealed = key
            .cipher()
            .encrypt(
                &nonce,
                Payload {
                    msg: value.as_bytes(),
                    aad: name.as_bytes(),
                },
            )
            .map_err(|_| SecretError::TooLong(name.to_owned()))?;
        let mut bytes = Vec::with_capacity(NONCE_LEN + sealed.len());
        bytes.extend_from_slice(nonce.as_slice());
        bytes.extend_from_slice(&sealed);
        self.entries
            .insert(name.to_owned(), BASE64_STANDARD.encode(bytes));
        Ok(())
    }

    /// Forgets `name` (in memory). True if it was stored.
    pub fn remove(&mut self, name: &str) -> bool {
        self.entries.remove(name).is_some()
    }

    /// Writes the store file, creating its folder. The file is replaced in
    /// one rename, so a crash never leaves it half written.
    ///
    /// # Errors
    /// [`SecretError::Io`] if it can't be written.
    pub fn save(&self) -> Result<(), SecretError> {
        let io = |e| SecretError::Io(self.path.clone(), e);
        if let Some(dir) = self.path.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir).map_err(io)?;
        }
        let file = StoreFile {
            version: VERSION,
            cipher: CIPHER.to_owned(),
            secrets: self.entries.clone(),
        };
        let mut text = serde_json::to_string_pretty(&file).map_err(|e| io(e.into()))?;
        text.push('\n');
        let tmp = self.path.with_extension("json.tmp");
        std::fs::write(&tmp, text).map_err(io)?;
        std::fs::rename(&tmp, &self.path).map_err(io)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fresh empty folder for one test.
    fn dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("smeltd-secrets-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).expect("dir");
        d
    }

    /// Values round-trip through the file; the file never holds plaintext.
    #[test]
    fn set_save_open_get() {
        let d = dir("roundtrip");
        let key = MasterKey::generate();
        let mut s = SecretStore::open(d.join("s/secrets.json"))
            .expect("open")
            .with_key(key.clone());
        s.set("DB_PASSWORD", "hunter2-ü").expect("set");
        s.set("TOKEN", "").expect("set empty");
        s.save().expect("save");
        let text = std::fs::read_to_string(d.join("s/secrets.json")).expect("read");
        assert!(!text.contains("hunter2"), "{text}");
        assert!(text.contains("\"cipher\": \"aes-256-gcm\""), "{text}");
        let s = SecretStore::open(d.join("s/secrets.json"))
            .expect("open")
            .with_key(key);
        assert_eq!(s.names().collect::<Vec<_>>(), ["DB_PASSWORD", "TOKEN"]);
        assert_eq!(
            s.get("DB_PASSWORD").expect("get").as_deref(),
            Some("hunter2-ü")
        );
        assert_eq!(s.get("TOKEN").expect("get").as_deref(), Some(""));
        assert_eq!(s.get("NOPE").expect("get"), None);
    }

    /// Same value twice gives different ciphertext (random nonce).
    #[test]
    fn nonces_differ() {
        let mut s = SecretStore::open(dir("nonce").join("x.json"))
            .expect("open")
            .with_key(MasterKey::generate());
        s.set("A", "same").expect("set");
        s.set("B", "same").expect("set");
        assert_ne!(s.entries["A"], s.entries["B"]);
    }

    /// Another key, a value moved to another name, or a damaged value can't
    /// be read.
    #[test]
    fn rejects_wrong_key_and_tampering() {
        let mut s = SecretStore::open(dir("tamper").join("x.json"))
            .expect("open")
            .with_key(MasterKey::generate());
        s.set("A", "one").expect("set");
        let other = s.clone().with_key(MasterKey::generate());
        assert!(matches!(other.get("A"), Err(SecretError::Undecryptable(n)) if n == "A"));
        let a = s.entries["A"].clone();
        s.entries.insert("B".into(), a);
        assert!(matches!(s.get("B"), Err(SecretError::Undecryptable(_))));
        for bad in ["!!", "AAAA"] {
            s.entries.insert("C".into(), bad.into());
            assert!(matches!(s.get("C"), Err(SecretError::Undecryptable(_))));
        }
    }

    /// Without a key, names are readable but values can't be read or set.
    #[test]
    fn needs_a_key_for_values() {
        let d = dir("nokey");
        let mut s = SecretStore::open(d.join("x.json"))
            .expect("open")
            .with_key(MasterKey::generate());
        s.set("A", "v").expect("set");
        s.save().expect("save");
        let mut s = SecretStore::open(d.join("x.json")).expect("open");
        assert_eq!(s.names().count(), 1);
        assert!(matches!(s.get("A"), Err(SecretError::NoKeyGiven)));
        assert_eq!(s.get("Z").expect("absent"), None);
        assert!(matches!(s.set("B", "v"), Err(SecretError::NoKeyGiven)));
    }

    /// Names follow the `${secret:NAME}` rules; remove forgets a name.
    #[test]
    fn names_and_remove() {
        let mut s = SecretStore::open(dir("names").join("x.json"))
            .expect("open")
            .with_key(MasterKey::generate());
        for bad in ["", "1A", "a-b", "a.b"] {
            assert!(
                matches!(s.set(bad, "v"), Err(SecretError::BadName(_))),
                "{bad}"
            );
        }
        s.set("A", "v").expect("set");
        assert!(s.remove("A"));
        assert!(!s.remove("A"));
        assert_eq!(s.names().count(), 0);
    }

    /// Damaged or foreign store files are reported, not treated as empty.
    #[test]
    fn rejects_bad_files() {
        let d = dir("badfile");
        std::fs::write(d.join("a.json"), "nope").expect("write");
        std::fs::write(
            d.join("b.json"),
            r#"{"version":9,"cipher":"aes-256-gcm","secrets":{}}"#,
        )
        .expect("write");
        assert!(matches!(
            SecretStore::open(d.join("a.json")),
            Err(SecretError::BadFile(..))
        ));
        assert!(matches!(
            SecretStore::open(d.join("b.json")),
            Err(SecretError::BadFile(..))
        ));
        assert!(matches!(SecretStore::open(&d), Err(SecretError::Io(..))));
    }

    /// Keys: base64 of 32 bytes; the file is created once, owner-only.
    #[test]
    fn master_key_files() {
        let d = dir("key");
        let path = d.join("conf/master.key");
        assert!(matches!(MasterKey::load(&path), Err(SecretError::NoKey(_))));
        let k = MasterKey::load_or_create(&path).expect("create");
        let again = MasterKey::load_or_create(&path).expect("load");
        assert_eq!(k.to_base64(), again.to_base64());
        assert_eq!(
            MasterKey::from_base64(&format!(" {}\n", k.to_base64()))
                .expect("b64")
                .to_base64(),
            k.to_base64()
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).expect("meta").permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        assert!(matches!(
            MasterKey::from_base64("AAAA"),
            Err(SecretError::BadKey(_))
        ));
        assert!(matches!(
            MasterKey::from_base64("%%"),
            Err(SecretError::BadKey(_))
        ));
        assert_eq!(format!("{k:?}"), "MasterKey(***)");
        assert!(matches!(MasterKey::load(&d), Err(SecretError::Io(..))));
    }
}
