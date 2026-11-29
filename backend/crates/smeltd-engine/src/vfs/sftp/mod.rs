//! `sftp://` files: a storage service for opendal built on russh, so SFTP
//! works in pure Rust without a system `ssh` (opendal's own SFTP service
//! drives the `ssh` program). Callers get a plain [`Operator`] like for
//! every other remote file.
//!
//! One SSH connection per operator, opened on first use and opened again
//! when it drops.

mod conn;
mod io;

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use opendal::raw::{
    OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename, OpStat, OpWrite, RpCreateDir,
    RpPresign, RpRename, RpStat, Service, ServiceInfo, oio,
};
use opendal::{Builder, Capability, Error, ErrorKind, OperationContext, Operator};
use russh::keys::{PrivateKey, PublicKey};
use russh_sftp::client::SftpSession;
use tokio::sync::Mutex;

use self::conn::{Live, Login, Target, Trust};
use self::io::{SftpDeleter, SftpLister, SftpReader, SftpWriter, absolute, make_dirs, replace};
use super::storage::SftpStorage;

/// Scheme name the service reports.
pub(crate) const SCHEME: &str = "sftp";

/// Port of SSH servers.
const DEFAULT_PORT: u16 = 22;

/// Shared state of one operator: the server and its open connection.
pub(crate) struct Core {
    /// Server, login and trust.
    target: Target,
    /// Folder every path is under (`/a/b/`).
    root: String,
    /// The connection, once opened.
    live: Mutex<Option<Live>>,
}

impl fmt::Debug for Core {
    /// Server and root only.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Core")
            .field("target", &self.target)
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl Core {
    /// The SFTP session, connecting when there is none or it dropped.
    ///
    /// # Errors
    /// Connecting fails.
    async fn sftp(&self) -> opendal::Result<Arc<SftpSession>> {
        let mut live = self.live.lock().await;
        if let Some(l) = live.as_ref()
            && !l.ssh.is_closed()
        {
            return Ok(l.sftp.clone());
        }
        let l = self.target.connect().await?;
        let sftp = l.sftp.clone();
        *live = Some(l);
        Ok(sftp)
    }

    /// A core for a server that is never reached.
    #[cfg(test)]
    pub(crate) fn for_tests() -> Self {
        Self {
            target: Target {
                host: "h".into(),
                port: DEFAULT_PORT,
                user: "u".into(),
                login: Login::default(),
                trust: Trust::Fingerprint(String::new()),
            },
            root: "/".into(),
            live: Mutex::new(None),
        }
    }
}

/// Builder of the service; the run fills it from the file name and the
/// storage file.
#[derive(Default)]
pub(crate) struct SftpBuilder {
    /// Server, login and trust; `None` fails the build.
    target: Option<Target>,
    /// Folder of the operator (`/a/b/`).
    root: String,
}

impl fmt::Debug for SftpBuilder {
    /// Without the login.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SftpBuilder")
            .field("target", &self.target)
            .field("root", &self.root)
            .finish()
    }
}

impl Builder for SftpBuilder {
    /// Keys and passwords can't be written in a config map, so the service
    /// is only built in code.
    type Config = ();

    /// The service; nothing connects yet.
    fn build(self) -> opendal::Result<impl Service> {
        let target = self
            .target
            .ok_or_else(|| Error::new(ErrorKind::ConfigInvalid, "no SFTP server given"))?;
        Ok(SftpService {
            core: Arc::new(Core {
                target,
                root: self.root,
                live: Mutex::new(None),
            }),
        })
    }
}

/// The SFTP storage service.
#[derive(Debug, Clone)]
pub(crate) struct SftpService {
    /// Shared state.
    core: Arc<Core>,
}

impl Service for SftpService {
    type Reader = oio::StreamReader<SftpReader>;
    type Writer = SftpWriter;
    type Lister = SftpLister;
    type Deleter = oio::OneShotDeleter<SftpDeleter>;
    type Copier = ();
    type Composer = ();

    /// Scheme `sftp`, the root, and the server as name.
    fn info(&self) -> ServiceInfo {
        ServiceInfo::new(SCHEME, &self.core.root, &self.core.target.host)
    }

    /// Files can be read, written (also appended), listed, renamed and
    /// removed.
    fn capability(&self) -> Capability {
        Capability {
            stat: true,
            read: true,
            write: true,
            write_can_empty: true,
            write_can_append: true,
            create_dir: true,
            delete: true,
            rename: true,
            list: true,
            shared: true,
            ..Capability::default()
        }
    }

    /// Creates the folder and those above it.
    async fn create_dir(
        &self,
        _: &OperationContext,
        path: &str,
        _: OpCreateDir,
    ) -> opendal::Result<RpCreateDir> {
        let sftp = self.core.sftp().await?;
        make_dirs(&sftp, &absolute(&self.core.root, path)).await?;
        Ok(RpCreateDir::default())
    }

    /// Size, kind and time of `path`.
    async fn stat(&self, _: &OperationContext, path: &str, _: OpStat) -> opendal::Result<RpStat> {
        let sftp = self.core.sftp().await?;
        let attrs = sftp
            .metadata(absolute(&self.core.root, path))
            .await
            .map_err(io::sftp_error)?;
        Ok(RpStat::new(io::metadata(&attrs)))
    }

    /// Reads `path`, opened per range.
    fn read(&self, _: &OperationContext, path: &str, _: OpRead) -> opendal::Result<Self::Reader> {
        Ok(oio::StreamReader::new(SftpReader {
            core: self.core.clone(),
            path: absolute(&self.core.root, path),
        }))
    }

    /// Writes `path`, replacing it on close or adding to it.
    fn write(
        &self,
        _: &OperationContext,
        path: &str,
        args: OpWrite,
    ) -> opendal::Result<Self::Writer> {
        Ok(SftpWriter::new(
            self.core.clone(),
            absolute(&self.core.root, path),
            args.append(),
        ))
    }

    /// Removes files and empty folders.
    fn delete(&self, _: &OperationContext) -> opendal::Result<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(SftpDeleter {
            core: self.core.clone(),
        }))
    }

    /// Lists one folder.
    fn list(&self, _: &OperationContext, path: &str, _: OpList) -> opendal::Result<Self::Lister> {
        Ok(SftpLister {
            core: self.core.clone(),
            path: path.to_owned(),
            entries: None,
        })
    }

    /// Not offered: SFTP has no server-side copy.
    fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> opendal::Result<()> {
        Err(Error::new(ErrorKind::Unsupported, "SFTP can't copy files"))
    }

    /// Moves `from` to `to`, replacing `to`.
    async fn rename(
        &self,
        _: &OperationContext,
        from: &str,
        to: &str,
        _: OpRename,
    ) -> opendal::Result<RpRename> {
        let sftp = self.core.sftp().await?;
        let to = absolute(&self.core.root, to);
        if let Some((dir, _)) = to.rsplit_once('/') {
            make_dirs(&sftp, dir).await?;
        }
        replace(&sftp, &absolute(&self.core.root, from), &to).await?;
        Ok(RpRename::default())
    }

    /// Not offered.
    async fn presign(
        &self,
        _: &OperationContext,
        _: &str,
        _: OpPresign,
    ) -> opendal::Result<RpPresign> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "SFTP has no links to share",
        ))
    }
}

/// `host[:port]` (IPv6 in brackets) split in two.
///
/// # Errors
/// A port that isn't a number.
fn host_port(authority: &str) -> Result<(String, u16), String> {
    let (host, port) = match authority.strip_prefix('[') {
        Some(rest) => {
            let (host, after) = rest
                .split_once(']')
                .ok_or_else(|| format!("\"{authority}\" lacks the closing \"]\""))?;
            (host, after.strip_prefix(':'))
        }
        None => match authority.rsplit_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (authority, None),
        },
    };
    let port = match port {
        None => DEFAULT_PORT,
        Some(p) => p
            .parse()
            .map_err(|_| format!("\"{p}\" isn't a port number"))?,
    };
    Ok((host.to_owned(), port))
}

/// How the server's key is checked: `host_key` (a key or a `SHA256:`
/// fingerprint), else `known_hosts`, else the user's `~/.ssh/known_hosts`.
///
/// # Errors
/// A `host_key` that is neither, or no home folder to look in.
fn trust(s: &SftpStorage) -> Result<Trust, String> {
    if let Some(k) = s.host_key.as_deref().map(str::trim) {
        if k.starts_with("SHA256:") {
            return Ok(Trust::Fingerprint(k.to_owned()));
        }
        // Lines copied from a known_hosts file start with the host.
        let key = PublicKey::from_openssh(k)
            .or_else(|e| {
                k.split_once(char::is_whitespace)
                    .map_or(Err(e), |(_, rest)| PublicKey::from_openssh(rest.trim()))
            })
            .map_err(|e| format!("\"host_key\" is neither a key nor a SHA256 fingerprint: {e}"))?;
        return Ok(Trust::Key(Box::new(key)));
    }
    let path = match &s.known_hosts {
        Some(p) => PathBuf::from(p),
        None => dirs::home_dir()
            .ok_or("there is no home folder to find .ssh/known_hosts in; set \"host_key\"")?
            .join(".ssh")
            .join("known_hosts"),
    };
    Ok(Trust::KnownHosts(path))
}

/// The private key of `s`, from its text or its file.
///
/// # Errors
/// The key can't be read or decrypted.
fn private_key(s: &SftpStorage) -> Result<Option<Arc<PrivateKey>>, String> {
    let pass = s.passphrase.as_ref().map(|p| p.0.as_str());
    let key = match (&s.private_key, &s.private_key_path) {
        (Some(k), _) => russh::keys::decode_secret_key(&k.0, pass)
            .map_err(|e| format!("\"private_key\" can't be read: {e}"))?,
        (None, Some(p)) => russh::keys::load_secret_key(p, pass)
            .map_err(|e| format!("\"private_key_path\" {p} can't be read: {e}"))?,
        (None, None) => return Ok(None),
    };
    Ok(Some(Arc::new(key)))
}

/// An operator for folder `root` (`/a/b/`) on server `authority`, logged
/// in with `s`. Nothing connects until the first file operation.
///
/// # Errors
/// A bad port, key or host key, or a storage without a login.
pub(crate) fn operator(authority: &str, root: &str, s: &SftpStorage) -> Result<Operator, String> {
    let (host, port) = host_port(authority)?;
    let key = private_key(s)?;
    let password = s.password.as_ref().map(|p| p.0.clone());
    if key.is_none() && password.is_none() {
        return Err(
            "give \"password\", \"private_key\" or \"private_key_path\" in the storage".to_owned(),
        );
    }
    let target = Target {
        host,
        port,
        user: s.user.clone(),
        login: Login { key, password },
        trust: trust(s)?,
    };
    Operator::new(SftpBuilder {
        target: Some(target),
        root: root.to_owned(),
    })
    .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use serde_json::json;

    use super::*;

    /// `v` as an SFTP storage.
    fn storage(v: serde_json::Value) -> SftpStorage {
        serde_json::from_value(v).expect("storage")
    }

    /// Hosts, ports and IPv6 brackets split; bad ports are refused.
    #[test]
    fn splits_hosts() {
        assert_eq!(host_port("h").expect("h"), ("h".into(), 22));
        assert_eq!(host_port("h:2222").expect("port"), ("h".into(), 2222));
        assert_eq!(host_port("[::1]:23").expect("v6"), ("::1".into(), 23));
        assert_eq!(host_port("[::1]").expect("v6"), ("::1".into(), 22));
        assert!(host_port("h:x").expect_err("bad").contains("port number"));
        assert!(host_port("[::1").expect_err("bad").contains("\"]\""));
    }

    /// Host keys are keys, known_hosts lines or fingerprints; else a file.
    #[test]
    fn picks_trust() {
        let line = include_str!("../testdata/sftp_host_key.pub").trim();
        let t = trust(&storage(json!({"user": "u", "host_key": line}))).expect("key");
        assert!(matches!(t, Trust::Key(_)));
        let t = trust(&storage(
            json!({"user": "u", "host_key": format!("h {line}")}),
        ))
        .expect("known_hosts line");
        assert!(matches!(t, Trust::Key(_)));
        let t = trust(&storage(json!({"user": "u", "host_key": "SHA256:abc"}))).expect("print");
        assert!(matches!(t, Trust::Fingerprint(p) if p == "SHA256:abc"));
        let e = trust(&storage(json!({"user": "u", "host_key": "junk"}))).err();
        assert!(e.expect("junk").contains("neither"));
        let t = trust(&storage(json!({"user": "u", "known_hosts": "/k"}))).expect("file");
        assert!(matches!(t, Trust::KnownHosts(p) if p == Path::new("/k")));
        let t = trust(&storage(json!({"user": "u"}))).expect("home");
        assert!(matches!(t, Trust::KnownHosts(p) if p.ends_with(".ssh/known_hosts")));
    }

    /// Keys load from text or file; a login is required.
    #[test]
    fn reads_logins() {
        let key = include_str!("../testdata/sftp_user_key");
        let s = storage(json!({"user": "u", "private_key": key, "host_key": "SHA256:x"}));
        assert!(private_key(&s).expect("text").is_some());
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/vfs/testdata/sftp_user_key"
        );
        let s = storage(json!({"user": "u", "private_key_path": path}));
        assert!(private_key(&s).expect("file").is_some());
        let s = storage(json!({"user": "u", "private_key": "nope"}));
        assert!(private_key(&s).expect_err("bad").contains("can't be read"));
        let s = storage(json!({"user": "u", "private_key_path": "/nope"}));
        assert!(private_key(&s).expect_err("missing").contains("/nope"));
        let s = storage(json!({"user": "u", "host_key": "SHA256:x"}));
        assert!(
            operator("h", "/", &s)
                .expect_err("no login")
                .contains("password")
        );
        let s = storage(json!({"user": "u", "password": "p", "host_key": "SHA256:x"}));
        let op = operator("h:2222", "/in/", &s).expect("op");
        assert_eq!(
            (op.info().scheme(), op.info().root(), op.info().name()),
            ("sftp", "/in/".to_owned(), "h".to_owned())
        );
        let cap = op.info().capability();
        assert!(cap.write_can_append && cap.list && cap.rename && !cap.copy);
        assert!(operator("h:x", "/", &s).is_err());
    }

    /// Without a server the builder fails; its debug output has no login.
    #[test]
    fn builder_needs_a_server() {
        let e = Operator::new(SftpBuilder::default()).expect_err("no target");
        assert_eq!(e.kind(), ErrorKind::ConfigInvalid);
        assert!(format!("{:?}", Core::for_tests()).contains("\"h\""));
    }
}
