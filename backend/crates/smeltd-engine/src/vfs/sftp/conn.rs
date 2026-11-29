//! SSH side of the SFTP service: where the server is, how smeltd logs in,
//! how the server's key is trusted, and opening one SFTP session over it.

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use opendal::{Error, ErrorKind};
use russh::client::{self, Handle};
use russh::keys::{HashAlg, PrivateKey, PrivateKeyWithHashAlg, PublicKey, PublicKeyOrCertificate};
use russh_sftp::client::SftpSession;

/// Longest wait for the server to answer the connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// Pause between keep-alive messages on an idle connection.
const KEEPALIVE: Duration = Duration::from_secs(30);

/// How the server's key is trusted. A server whose key doesn't pass is
/// refused before any login is sent.
#[derive(Clone)]
pub(crate) enum Trust {
    /// Exactly this key.
    Key(Box<PublicKey>),
    /// A key with this fingerprint (`SHA256:...`).
    Fingerprint(String),
    /// A key listed for the server in this `known_hosts` file.
    KnownHosts(PathBuf),
}

/// Login of the SFTP user. Both may be given; the key is tried first.
#[derive(Clone, Default)]
pub(crate) struct Login {
    /// Private key.
    pub key: Option<Arc<PrivateKey>>,
    /// Password.
    pub password: Option<String>,
}

/// Where the SFTP server is and how to log in to it.
#[derive(Clone)]
pub(crate) struct Target {
    /// Host name or address (without brackets for IPv6).
    pub host: String,
    /// Port, 22 unless the name says otherwise.
    pub port: u16,
    /// User to log in as.
    pub user: String,
    /// Key and/or password.
    pub login: Login,
    /// How the server's key is checked.
    pub trust: Trust,
}

impl fmt::Debug for Target {
    /// Server and user only: the login stays out of logs.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Target")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .finish_non_exhaustive()
    }
}

/// An open SSH connection with its SFTP session.
pub(crate) struct Live {
    /// The SSH connection; dropping it closes the session.
    pub ssh: Handle<Checker>,
    /// The SFTP session on it, shared by every operation of the service.
    pub sftp: Arc<SftpSession>,
}

/// Why the SSH side failed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum SshError {
    /// The library failed (network, protocol, login).
    #[error(transparent)]
    Ssh(#[from] russh::Error),
    /// The server's key isn't trusted.
    #[error("{0}")]
    HostKey(String),
}

/// SSH client callbacks: checks the server's key against [`Trust`].
pub(crate) struct Checker {
    /// Host as written, for `known_hosts` lookups and messages.
    host: String,
    /// Port, for `known_hosts` lookups.
    port: u16,
    /// What the key must match.
    trust: Trust,
}

impl Checker {
    /// Whether `key` passes the trust rule; `Err` says why it doesn't.
    fn check(&self, key: &PublicKey) -> Result<(), String> {
        let print = key.fingerprint(HashAlg::Sha256).to_string();
        match &self.trust {
            Trust::Key(want) if want.key_data() == key.key_data() => Ok(()),
            Trust::Fingerprint(want) if *want == print => Ok(()),
            Trust::Key(_) | Trust::Fingerprint(_) => Err(format!(
                "the server {} showed key {print}, not the one in \"host_key\"",
                self.host
            )),
            Trust::KnownHosts(path) => {
                // The file's keys carry no comment and russh compares whole keys.
                let mut bare = key.clone();
                bare.set_comment("");
                match russh::keys::check_known_hosts_path(&self.host, self.port, &bare, path) {
                    Ok(true) => Ok(()),
                    Ok(false) => Err(format!(
                        "the server {} (key {print}) isn't in {}; add it there or set \"host_key\"",
                        self.host,
                        path.display()
                    )),
                    Err(russh::keys::Error::KeyChanged { line }) => Err(format!(
                        "the key of the server {} changed (now {print}); {} line {line} lists another",
                        self.host,
                        path.display()
                    )),
                    Err(e) => Err(format!("can't check {}: {e}", path.display())),
                }
            }
        }
    }
}

impl client::Handler for Checker {
    type Error = SshError;

    /// Accepts the server only when its key passes; certificates aren't
    /// trusted.
    async fn check_server_key(&mut self, key: &PublicKeyOrCertificate) -> Result<bool, SshError> {
        match key {
            PublicKeyOrCertificate::PublicKey { key, .. } => {
                self.check(key).map(|()| true).map_err(SshError::HostKey)
            }
            PublicKeyOrCertificate::Certificate(_) => Err(SshError::HostKey(format!(
                "the server {} showed a certificate; set its plain key in \"host_key\"",
                self.host
            ))),
        }
    }
}

impl Target {
    /// Connects, checks the server, logs in and starts SFTP.
    ///
    /// # Errors
    /// The server can't be reached or isn't trusted (`PermissionDenied`),
    /// the login is refused, or SFTP isn't offered.
    pub(crate) async fn connect(&self) -> opendal::Result<Live> {
        let config = Arc::new(client::Config {
            keepalive_interval: Some(KEEPALIVE),
            inactivity_timeout: None,
            ..Default::default()
        });
        let checker = Checker {
            host: self.host.clone(),
            port: self.port,
            trust: self.trust.clone(),
        };
        let addr = (self.host.as_str(), self.port);
        let mut ssh = tokio::time::timeout(CONNECT_TIMEOUT, client::connect(config, addr, checker))
            .await
            .map_err(|_| {
                Error::new(
                    ErrorKind::Unexpected,
                    "the SFTP server didn't answer in time",
                )
                .set_temporary()
            })?
            .map_err(|e| self.ssh_error(e))?;
        if !self.log_in(&mut ssh).await? {
            return Err(Error::new(
                ErrorKind::PermissionDenied,
                format!("the server refused the login of user \"{}\"", self.user),
            ));
        }
        let channel = ssh
            .channel_open_session()
            .await
            .map_err(|e| self.ssh_error(e.into()))?;
        channel
            .request_subsystem(true, "sftp")
            .await
            .map_err(|e| self.ssh_error(e.into()))?;
        let sftp = SftpSession::new(channel.into_stream())
            .await
            .map_err(super::io::sftp_error)?;
        Ok(Live {
            ssh,
            sftp: Arc::new(sftp),
        })
    }

    /// Tries the key, then the password; whether one was accepted.
    ///
    /// # Errors
    /// The connection fails while logging in.
    async fn log_in(&self, ssh: &mut Handle<Checker>) -> opendal::Result<bool> {
        if let Some(key) = &self.login.key {
            let hash = ssh
                .best_supported_rsa_hash()
                .await
                .map_err(|e| self.ssh_error(e.into()))?
                .flatten();
            let r = ssh
                .authenticate_publickey(&self.user, PrivateKeyWithHashAlg::new(key.clone(), hash))
                .await
                .map_err(|e| self.ssh_error(e.into()))?;
            if r.success() {
                return Ok(true);
            }
        }
        if let Some(password) = &self.login.password {
            let r = ssh
                .authenticate_password(&self.user, password)
                .await
                .map_err(|e| self.ssh_error(e.into()))?;
            return Ok(r.success());
        }
        Ok(false)
    }

    /// `e` as a storage error: untrusted keys are refused for good,
    /// network trouble may be retried.
    fn ssh_error(&self, e: SshError) -> Error {
        match e {
            SshError::HostKey(why) => Error::new(ErrorKind::PermissionDenied, why),
            SshError::Ssh(russh::Error::IO(io)) => Error::new(
                ErrorKind::Unexpected,
                format!("can't reach the SFTP server {}:{}", self.host, self.port),
            )
            .set_source(io)
            .set_temporary(),
            SshError::Ssh(e) => Error::new(ErrorKind::Unexpected, "SSH failed").set_source(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The test server's key, as in `testdata/sftp_host_key.pub`.
    fn host_key() -> PublicKey {
        PublicKey::from_openssh(include_str!("../testdata/sftp_host_key.pub")).expect("key")
    }

    /// A checker for `trust` on `h:22`.
    fn checker(trust: Trust) -> Checker {
        Checker {
            host: "h".into(),
            port: 22,
            trust,
        }
    }

    /// Keys and fingerprints pass only when they match.
    #[test]
    fn checks_keys_and_fingerprints() {
        let key = host_key();
        let print = key.fingerprint(HashAlg::Sha256).to_string();
        assert!(print.starts_with("SHA256:"), "{print}");
        assert!(
            checker(Trust::Key(Box::new(key.clone())))
                .check(&key)
                .is_ok()
        );
        assert!(checker(Trust::Fingerprint(print)).check(&key).is_ok());
        let e = checker(Trust::Fingerprint("SHA256:nope".into()))
            .check(&key)
            .expect_err("other");
        assert!(e.contains("not the one in \"host_key\""), "{e}");
        let other =
            PublicKey::from_openssh(include_str!("../testdata/sftp_user_key.pub")).expect("key");
        assert!(checker(Trust::Key(Box::new(other))).check(&key).is_err());
    }

    /// A `known_hosts` file trusts listed keys, flags changed ones and
    /// refuses unknown servers.
    #[test]
    fn checks_known_hosts() {
        let key = host_key();
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("known_hosts");
        let line = key.to_openssh().expect("text");
        std::fs::write(&path, format!("h {line}\n")).expect("write");
        let ok = checker(Trust::KnownHosts(path.clone())).check(&key);
        assert!(ok.is_ok(), "{ok:?}");
        let other =
            PublicKey::from_openssh(include_str!("../testdata/sftp_user_key.pub")).expect("key");
        let e = checker(Trust::KnownHosts(path.clone()))
            .check(&other)
            .expect_err("changed");
        assert!(e.contains("changed"), "{e}");
        let mut c = checker(Trust::KnownHosts(path));
        c.host = "elsewhere".into();
        let e = c.check(&key).expect_err("unknown");
        assert!(e.contains("isn't in"), "{e}");
        let e = checker(Trust::KnownHosts(dir.path().join("missing")))
            .check(&key)
            .expect_err("no file");
        assert!(e.contains("isn't in"), "{e}");
    }

    /// Untrusted keys are refused for good; network trouble is retried.
    #[test]
    fn maps_errors() {
        let t = Target {
            host: "h".into(),
            port: 22,
            user: "u".into(),
            login: Login::default(),
            trust: Trust::Fingerprint(String::new()),
        };
        let e = t.ssh_error(SshError::HostKey("no".into()));
        assert_eq!(e.kind(), ErrorKind::PermissionDenied);
        assert!(!e.is_temporary());
        let e = t.ssh_error(SshError::Ssh(russh::Error::IO(std::io::Error::other("x"))));
        assert!(e.is_temporary());
        assert!(e.to_string().contains("h:22"), "{e}");
        let e = t.ssh_error(SshError::Ssh(russh::Error::Disconnect));
        assert!(!e.is_temporary());
        assert!(!format!("{t:?}").contains("password"), "{t:?}");
    }
}
