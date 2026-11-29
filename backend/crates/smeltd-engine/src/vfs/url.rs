//! Remote file names: `s3://bucket/key`, `gs://bucket/key`,
//! `azblob://container/key`, `ftp(s)://host[:port]/path`,
//! `sftp://host[:port]/path` and
//! `http(s)://host[:port]/path`.
//!
//! Names are split by hand rather than by a URL parser: `?`, `[` and `{`
//! are file name pattern characters here, not a query, and keys are taken
//! as written (no percent-decoding), so `s3://b/a b.csv` names the key
//! `a b.csv`.

use std::fmt;

use smeltd_core::Diagnostic;

/// Kind of remote storage a file name points into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scheme {
    /// Amazon S3 or an S3-compatible store (`s3://`).
    S3,
    /// Google Cloud Storage (`gs://`).
    Gcs,
    /// Azure Blob Storage (`azblob://`).
    Azblob,
    /// FTP, plain (`ftp://`) or over TLS (`ftps://`).
    Ftp {
        /// TLS on.
        secure: bool,
    },
    /// SFTP over SSH (`sftp://`).
    Sftp,
    /// HTTP, plain (`http://`) or over TLS (`https://`). Read only.
    Http {
        /// TLS on.
        secure: bool,
    },
}

impl Scheme {
    /// The scheme as written before `://`.
    pub fn prefix(self) -> &'static str {
        match self {
            Self::S3 => "s3",
            Self::Gcs => "gs",
            Self::Azblob => "azblob",
            Self::Ftp { secure: false } => "ftp",
            Self::Ftp { secure: true } => "ftps",
            Self::Sftp => "sftp",
            Self::Http { secure: false } => "http",
            Self::Http { secure: true } => "https",
        }
    }

    /// The `type` of storage file that fits: `s3`, `gcs`, `azblob`, `ftp`,
    /// `sftp` or `http`.
    pub fn storage_type(self) -> &'static str {
        match self {
            Self::S3 => "s3",
            Self::Gcs => "gcs",
            Self::Azblob => "azblob",
            Self::Ftp { .. } => "ftp",
            Self::Sftp => "sftp",
            Self::Http { .. } => "http",
        }
    }

    /// The scheme written as `prefix`, if smeltd knows it.
    fn parse(prefix: &str) -> Option<Self> {
        Some(match prefix.to_ascii_lowercase().as_str() {
            "s3" => Self::S3,
            "gs" => Self::Gcs,
            "azblob" => Self::Azblob,
            "ftp" => Self::Ftp { secure: false },
            "ftps" => Self::Ftp { secure: true },
            "sftp" => Self::Sftp,
            "http" => Self::Http { secure: false },
            "https" => Self::Http { secure: true },
            _ => return None,
        })
    }

    /// Whether the part before the first `/` is a server (`host[:port]`)
    /// rather than a bucket or container.
    fn has_server(self) -> bool {
        matches!(self, Self::Ftp { .. } | Self::Sftp | Self::Http { .. })
    }
}

/// Schemes listed in messages.
const KNOWN: &str = "s3, gs, azblob, ftp, ftps, sftp, http, https";

/// A remote file name split in parts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteUrl {
    /// Storage kind.
    pub scheme: Scheme,
    /// Bucket or container (`s3`, `gs`, `azblob`), else `host[:port]`.
    pub authority: String,
    /// Folder of the file inside the bucket or server, `/`-separated,
    /// without leading or trailing `/` (empty for the top).
    pub dir: String,
    /// File name (may be a pattern such as `*.csv`).
    pub name: String,
}

impl RemoteUrl {
    /// The same folder with file name `name`.
    #[must_use]
    pub fn with_name(&self, name: &str) -> Self {
        Self {
            name: name.to_owned(),
            ..self.clone()
        }
    }

    /// The folder as an absolute root (`/a/b/`), as storage backends
    /// take it.
    pub fn root(&self) -> String {
        if self.dir.is_empty() {
            "/".to_owned()
        } else {
            format!("/{}/", self.dir)
        }
    }
}

impl fmt::Display for RemoteUrl {
    /// Writes the name back as `scheme://authority/dir/name`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}://{}/", self.scheme.prefix(), self.authority)?;
        if !self.dir.is_empty() {
            write!(f, "{}/", self.dir)?;
        }
        f.write_str(&self.name)
    }
}

/// The scheme part of `file` when it looks like `word://...`; `None` for
/// local names (including Windows-style `C:\...`, which lack `//`).
fn scheme_of(file: &str) -> Option<&str> {
    let (prefix, _) = file.split_once("://")?;
    (!prefix.is_empty()
        && prefix
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')))
    .then_some(prefix)
}

/// Whether `file` names a remote file (`scheme://...`), known or not.
pub fn is_remote(file: &str) -> bool {
    scheme_of(file).is_some()
}

/// `file` split in parts when it is remote; `Ok(None)` for local names.
///
/// # Errors
/// An unknown scheme, a missing bucket, server or file name, a login
/// written in the name, or `..` in the path.
pub fn parse(file: &str) -> Result<Option<RemoteUrl>, Diagnostic> {
    let Some(prefix) = scheme_of(file) else {
        return Ok(None);
    };
    let bad = |why: String, detail: &str| {
        Err(
            Diagnostic::error(format!("\"{file}\" isn't a usable file name: {why}"))
                .with_detail(detail.to_owned()),
        )
    };
    let Some(scheme) = Scheme::parse(prefix) else {
        return bad(
            format!("smeltd doesn't know \"{prefix}://\". Use one of {KNOWN}."),
            "unknown scheme",
        );
    };
    let rest = &file[prefix.len() + 3..];
    let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
    let what = if scheme.has_server() {
        "server"
    } else if scheme == Scheme::Azblob {
        "container"
    } else {
        "bucket"
    };
    if authority.is_empty() {
        return bad(
            format!("give the {what} after \"{prefix}://\"."),
            "empty authority",
        );
    }
    if authority.contains('@') {
        return bad(
            "put the login in a storage file (`storage:`), not in the name.".to_owned(),
            "user info in URL",
        );
    }
    let mut parts: Vec<&str> = path.split('/').filter(|p| !p.is_empty()).collect();
    if parts.iter().any(|p| *p == "." || *p == "..") {
        return bad(
            "\".\" and \"..\" can't be used in remote names.".to_owned(),
            "dot segment in URL path",
        );
    }
    let Some(name) = parts.pop().filter(|_| !path.ends_with('/')) else {
        return bad(
            "it names a folder; add the file name.".to_owned(),
            "no file name",
        );
    };
    Ok(Some(RemoteUrl {
        scheme,
        authority: authority.to_owned(),
        dir: parts.join("/"),
        name: name.to_owned(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Shorthand: the parsed parts of `file`.
    fn ok(file: &str) -> RemoteUrl {
        parse(file).expect("parses").expect("remote")
    }

    /// Summary of the problem with `file`.
    fn err(file: &str) -> String {
        parse(file).expect_err("bad").summary
    }

    /// Every scheme splits into authority, folder and name, and prints back.
    #[test]
    fn splits_names() {
        let u = ok("s3://lake/raw/2024/orders-*.csv");
        assert_eq!(u.scheme, Scheme::S3);
        assert_eq!(u.authority, "lake");
        assert_eq!(u.dir, "raw/2024");
        assert_eq!(u.name, "orders-*.csv");
        assert_eq!(u.root(), "/raw/2024/");
        assert_eq!(u.to_string(), "s3://lake/raw/2024/orders-*.csv");
        let u = ok("gs://b/top.csv");
        assert_eq!(
            (u.scheme, u.dir.as_str(), u.root()),
            (Scheme::Gcs, "", "/".to_owned())
        );
        assert_eq!(u.to_string(), "gs://b/top.csv");
        assert_eq!(ok("azblob://c/x/y.json").scheme, Scheme::Azblob);
        let u = ok("FTPS://files.example:2121/out/a.txt");
        assert_eq!(u.scheme, Scheme::Ftp { secure: true });
        assert_eq!(u.authority, "files.example:2121");
        assert_eq!(u.to_string(), "ftps://files.example:2121/out/a.txt");
        assert_eq!(ok("ftp://h/a").scheme, Scheme::Ftp { secure: false });
        let u = ok("sftp://[::1]:2222/in/a.csv");
        assert_eq!(
            (u.scheme, u.authority.as_str()),
            (Scheme::Sftp, "[::1]:2222")
        );
        assert_eq!(u.to_string(), "sftp://[::1]:2222/in/a.csv");
        assert_eq!(ok("http://h/a").scheme, Scheme::Http { secure: false });
        assert_eq!(ok("https://h/a?b").name, "a?b");
        assert_eq!(ok("s3://b//a//c.csv").dir, "a");
        assert_eq!(ok("s3://b/a b/ü.csv").name, "ü.csv");
    }

    /// Local names are not remote, whatever they hold.
    #[test]
    fn local_names_are_not_remote() {
        for f in [
            "data/a.csv",
            "/abs/a.csv",
            "C:\\x\\a.csv",
            "a:b.csv",
            "://x",
            "a b://x",
        ] {
            assert!(!is_remote(f), "{f}");
            assert_eq!(parse(f).expect("ok"), None, "{f}");
        }
        assert!(is_remote("foo://x"));
    }

    /// Unknown schemes, missing parts, logins and dot segments are refused.
    #[test]
    fn refuses_bad_names() {
        assert!(err("foo://x/y").contains("doesn't know \"foo://\""));
        assert!(err("s3:///key").contains("give the bucket"));
        assert!(err("azblob:///key").contains("give the container"));
        assert!(err("ftp:///a").contains("give the server"));
        assert!(err("s3://b").contains("names a folder"));
        assert!(err("s3://b/dir/").contains("names a folder"));
        assert!(err("ftp://u:p@h/a").contains("storage file"));
        assert!(err("sftp://u@h/a").contains("storage file"));
        assert!(err("sftp:///a").contains("give the server"));
        assert!(err("s3://b/../a").contains("\"..\""));
        assert!(err("s3://b/./a").contains("\"..\""));
    }

    /// Names keep their scheme's storage type and prefix.
    #[test]
    fn schemes_name_their_storage() {
        let all = [
            (Scheme::S3, "s3", "s3"),
            (Scheme::Gcs, "gs", "gcs"),
            (Scheme::Azblob, "azblob", "azblob"),
            (Scheme::Ftp { secure: false }, "ftp", "ftp"),
            (Scheme::Ftp { secure: true }, "ftps", "ftp"),
            (Scheme::Sftp, "sftp", "sftp"),
            (Scheme::Http { secure: false }, "http", "http"),
            (Scheme::Http { secure: true }, "https", "http"),
        ];
        for (s, prefix, ty) in all {
            assert_eq!(s.prefix(), prefix);
            assert_eq!(s.storage_type(), ty);
            assert_eq!(Scheme::parse(prefix), Some(s));
        }
        assert_eq!(ok("s3://b/a").with_name("z").to_string(), "s3://b/z");
    }
}
