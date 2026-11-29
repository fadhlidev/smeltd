//! Storage operators for remote file names: one per folder, built from the
//! name and its storage file (or the default login of the environment),
//! with retries and timeouts.

use std::sync::Once;
use std::time::Duration;

use opendal::layers::{RetryLayer, TimeoutLayer};
use opendal::{Operator, services};
use smeltd_core::Diagnostic;

use super::storage::{Hidden, Storage};
use super::url::{RemoteUrl, Scheme};

/// Tries of a failing request before giving up (transient errors only).
const RETRIES: usize = 4;
/// Longest wait for a request that isn't reading or writing bytes.
const CONTROL_TIMEOUT: Duration = Duration::from_secs(60);
/// Longest wait for one read or write of bytes.
const IO_TIMEOUT: Duration = Duration::from_secs(120);

/// Region S3-compatible servers get when none is given.
const DEFAULT_REGION: &str = "us-east-1";

/// Installs opendal's HTTP client once: builds of opendal without its
/// start-up hook leave none, and every remote service needs one.
fn install_http() {
    /// Guard of the one install.
    static ONCE: Once = Once::new();
    ONCE.call_once(opendal::install_default);
}

/// The text of a hidden value.
fn text(h: Option<&Hidden>) -> Option<&str> {
    h.map(|h| h.0.as_str())
}

/// An operator rooted at the folder of `url`, logged in with `storage`
/// (else the environment's default login). `file` is the name as written,
/// for messages.
///
/// # Errors
/// A storage of another type than the name, or keys the service refuses.
pub(crate) fn operator(
    file: &str,
    url: &RemoteUrl,
    storage: Option<&Storage>,
) -> Result<Operator, Diagnostic> {
    install_http();
    if let Some(s) = storage
        && s.type_name() != url.scheme.storage_type()
    {
        return Err(Diagnostic::error(format!(
            "\"{file}\" is a {}:// name, but {} is of type \"{}\". Use a storage of type \"{}\".",
            url.scheme.prefix(),
            s.label(),
            s.type_name(),
            url.scheme.storage_type()
        ))
        .with_detail("storage type doesn't match the file name"));
    }
    let root = url.root();
    let built = match (url.scheme, storage) {
        (Scheme::S3, s) => {
            let s = match s {
                Some(Storage::S3(s)) => s.clone(),
                _ => Default::default(),
            };
            let mut b = services::S3::default().root(&root).bucket(&url.authority);
            if let Some(e) = &s.endpoint {
                b = b.endpoint(e);
            }
            let region = s
                .region
                .as_deref()
                .or(s.endpoint.as_ref().map(|_| DEFAULT_REGION));
            if let Some(r) = region {
                b = b.region(r);
            }
            if let Some(k) = &s.access_key_id {
                b = b.access_key_id(k);
            }
            if let Some(k) = text(s.secret_access_key.as_ref()) {
                b = b.secret_access_key(k);
            }
            if let Some(t) = text(s.session_token.as_ref()) {
                b = b.session_token(t);
            }
            if let Some(r) = &s.role_arn {
                b = b.role_arn(r);
            }
            if s.anonymous {
                b = b.skip_signature();
            }
            if s.virtual_host_style {
                b = b.enable_virtual_host_style();
            }
            Operator::new(b)
        }
        (Scheme::Gcs, s) => {
            let s = match s {
                Some(Storage::Gcs(s)) => s.clone(),
                _ => Default::default(),
            };
            let mut b = services::Gcs::default().root(&root).bucket(&url.authority);
            if let Some(c) = text(s.credential.as_ref()) {
                b = b.credential(c);
            }
            if let Some(p) = &s.credential_path {
                b = b.credential_path(p);
            }
            if let Some(t) = text(s.token.as_ref()) {
                b = b.token(t.to_owned());
            }
            if let Some(e) = &s.endpoint {
                b = b.endpoint(e);
            }
            if s.anonymous {
                b = b.skip_signature();
            }
            Operator::new(b)
        }
        (Scheme::Azblob, Some(Storage::Azblob(s))) => {
            let endpoint = s
                .endpoint
                .clone()
                .unwrap_or_else(|| format!("https://{}.blob.core.windows.net", s.account_name));
            let mut b = services::Azblob::default()
                .root(&root)
                .container(&url.authority)
                .endpoint(&endpoint)
                .account_name(&s.account_name);
            if let Some(k) = text(s.account_key.as_ref()) {
                b = b.account_key(k);
            }
            if let Some(t) = text(s.sas_token.as_ref()) {
                b = b.sas_token(t);
            }
            Operator::new(b)
        }
        (Scheme::Azblob, _) => {
            return Err(Diagnostic::error(format!(
                "\"{file}\" needs a storage: say which Azure account it is in with \"storage\" (a file of type \"azblob\" with \"account_name\")."
            ))
            .with_detail("azblob without a storage"));
        }
        (Scheme::Ftp { secure }, s) => {
            let s = match s {
                Some(Storage::Ftp(s)) => s.clone(),
                _ => Default::default(),
            };
            let endpoint = format!(
                "{}://{}",
                if secure { "ftps" } else { "ftp" },
                url.authority
            );
            let mut b = services::Ftp::default().endpoint(&endpoint).root(&root);
            if let Some(u) = &s.user {
                b = b.user(u);
            }
            if let Some(p) = text(s.password.as_ref()) {
                b = b.password(p);
            }
            Operator::new(b)
        }
        (Scheme::Sftp, Some(Storage::Sftp(s))) => {
            return super::sftp::operator(&url.authority, &root, s)
                .map(layered)
                .map_err(|why| {
                    Diagnostic::error(format!(
                        "Can't reach \"{file}\": the storage settings don't work."
                    ))
                    .with_detail(why)
                });
        }
        (Scheme::Sftp, _) => {
            return Err(Diagnostic::error(format!(
                "\"{file}\" needs a storage: say how to log in to the server with \"storage\" (a file of type \"sftp\" with \"user\" and a password or key)."
            ))
            .with_detail("sftp without a storage"));
        }
        (Scheme::Http { secure }, s) => {
            let s = match s {
                Some(Storage::Http(s)) => s.clone(),
                _ => Default::default(),
            };
            let endpoint = format!(
                "{}://{}",
                if secure { "https" } else { "http" },
                url.authority
            );
            let mut b = services::Http::default().endpoint(&endpoint).root(&root);
            if let Some(u) = &s.user {
                b = b.username(u);
            }
            if let Some(p) = text(s.password.as_ref()) {
                b = b.password(p);
            }
            if let Some(t) = text(s.token.as_ref()) {
                b = b.token(t);
            }
            Operator::new(b)
        }
    };
    let op = built.map_err(|e| {
        Diagnostic::error(format!(
            "Can't reach \"{file}\": the storage settings don't work."
        ))
        .with_detail(e.to_string())
    })?;
    Ok(layered(op))
}

/// `op` with timeouts and retries of transient failures.
fn layered(op: Operator) -> Operator {
    op.layer(
        TimeoutLayer::new()
            .with_timeout(CONTROL_TIMEOUT)
            .with_io_timeout(IO_TIMEOUT),
    )
    .layer(RetryLayer::new().with_jitter().with_max_times(RETRIES))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::vfs::url::parse;

    /// `file` parsed.
    fn url(file: &str) -> RemoteUrl {
        parse(file).expect("parses").expect("remote")
    }

    /// `v` as a storage.
    fn storage(v: serde_json::Value) -> Storage {
        serde_json::from_value(v).expect("storage")
    }

    /// Each scheme builds its service, rooted at the folder.
    #[test]
    fn builds_every_service() {
        let s3 = storage(
            json!({"type": "s3", "endpoint": "http://127.0.0.1:9", "access_key_id": "a", "secret_access_key": "b", "session_token": "t", "role_arn": "r", "virtual_host_style": true}),
        );
        let op = operator("f", &url("s3://b/raw/x.csv"), Some(&s3)).expect("s3");
        assert_eq!(
            (op.info().scheme(), op.info().root()),
            ("s3", "/raw/".to_owned())
        );
        let anon = storage(json!({"type": "s3", "region": "eu", "anonymous": true}));
        operator("f", &url("s3://b/x.csv"), Some(&anon)).expect("anonymous s3");
        let gcs = storage(
            json!({"type": "gcs", "token": "t", "endpoint": "http://127.0.0.1:9", "anonymous": true, "credential_path": "/nope"}),
        );
        let op = operator("f", &url("gs://b/x.csv"), Some(&gcs)).expect("gcs");
        assert_eq!(op.info().scheme(), "gcs");
        let az = storage(
            json!({"type": "azblob", "account_name": "acct", "account_key": "a2V5", "sas_token": "s"}),
        );
        let op = operator("f", &url("azblob://c/d/x.csv"), Some(&az)).expect("azblob");
        assert_eq!(
            (op.info().scheme(), op.info().root()),
            ("azblob", "/d/".to_owned())
        );
        let ftp = storage(json!({"type": "ftp", "user": "u", "password": "p"}));
        let op = operator("f", &url("ftps://h:2121/x.csv"), Some(&ftp)).expect("ftp");
        assert_eq!(op.info().scheme(), "ftp");
        operator("f", &url("ftp://h/x.csv"), None).expect("anonymous ftp");
        let http = storage(json!({"type": "http", "user": "u", "password": "p", "token": "t"}));
        let op = operator("f", &url("https://h/a/x.csv"), Some(&http)).expect("http");
        assert_eq!(
            (op.info().scheme(), op.info().root()),
            ("http", "/a/".to_owned())
        );
        operator("f", &url("http://h/x.csv"), None).expect("plain http");
        let sftp =
            storage(json!({"type": "sftp", "user": "u", "password": "p", "host_key": "SHA256:x"}));
        let op = operator("f", &url("sftp://h:2222/in/x.csv"), Some(&sftp)).expect("sftp");
        assert_eq!(
            (op.info().scheme(), op.info().root()),
            ("sftp", "/in/".to_owned())
        );
        let no_login = storage(json!({"type": "sftp", "user": "u"}));
        let d = operator("f", &url("sftp://h/x.csv"), Some(&no_login)).expect_err("no login");
        assert!(d.summary.contains("settings don't work"), "{}", d.summary);
    }

    /// Mismatched types and an azblob name without a storage are refused.
    #[test]
    fn refuses_mismatches() {
        let ftp = storage(json!({"type": "ftp"}));
        let d = operator("s3://b/x", &url("s3://b/x"), Some(&ftp)).expect_err("mismatch");
        assert!(d.summary.contains("of type \"ftp\""), "{}", d.summary);
        let d = operator("azblob://c/x", &url("azblob://c/x"), None).expect_err("no storage");
        assert!(d.summary.contains("needs a storage"), "{}", d.summary);
        let d = operator("sftp://h/x", &url("sftp://h/x"), None).expect_err("no storage");
        assert!(d.summary.contains("type \"sftp\""), "{}", d.summary);
    }

    /// Hidden values print as stars.
    #[test]
    fn hides_secrets() {
        assert_eq!(format!("{:?}", Hidden("k".into())), "***");
        assert_eq!(text(Some(&Hidden("k".into()))), Some("k"));
        assert_eq!(text(None), None);
    }
}
