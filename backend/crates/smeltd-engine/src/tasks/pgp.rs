//! PGP file encryption & decryption workflow tasks (`encrypt_files_with_pgp`,
//! `decrypt_files_with_pgp`), invoking GnuPG (`gpg`) with `--batch --yes` and
//! passing any passphrase via stdin (`--passphrase-fd 0`).

use std::path::Path;
use std::process::Stdio;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use tokio::io::AsyncWriteExt as _;
use tokio::process::Command;

use super::file_mgmt::{collect_files, compile_glob, resolve_local, yes};
use super::handed_on;
use crate::nodes::postgres::not_blank;
use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// Default GnuPG executable name.
fn default_gpg() -> String {
    "gpg".to_owned()
}

/// `encrypt_files_with_pgp`: encrypts matching local files with GnuPG.
pub struct EncryptFilesWithPgp;

/// Config of [`EncryptFilesWithPgp`]. Its `Debug` hides `passphrase`.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EncryptFilesWithPgpConfig {
    /// Path to `gpg` executable (default `"gpg"`).
    #[serde(default = "default_gpg")]
    pub gpg_location: String,
    /// Source file, folder, or glob pattern to encrypt.
    pub source: String,
    /// Destination file (for a single source file) or folder.
    pub destination: String,
    /// Optional filename glob filter when `source` is a folder.
    #[serde(default)]
    pub pattern: Option<String>,
    /// Public-key recipient (`--recipient`). Omit to use symmetric encryption with `passphrase`.
    #[serde(default)]
    pub recipient: Option<String>,
    /// Passphrase for symmetric encryption (`${secret:NAME}`).
    #[serde(default)]
    pub passphrase: Option<String>,
    /// Produce ASCII-armored `.asc` output (`--armor`, default `false`).
    #[serde(default)]
    pub ascii_armor: bool,
    /// Overwrite existing destination files (default `true`).
    #[serde(default = "yes")]
    pub overwrite: bool,
}

impl std::fmt::Debug for EncryptFilesWithPgpConfig {
    /// Prints every field except `passphrase`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptFilesWithPgpConfig")
            .field("gpg_location", &self.gpg_location)
            .field("source", &self.source)
            .field("destination", &self.destination)
            .field("pattern", &self.pattern)
            .field("recipient", &self.recipient)
            .field("passphrase", &self.passphrase.as_ref().map(|_| "***"))
            .field("ascii_armor", &self.ascii_armor)
            .field("overwrite", &self.overwrite)
            .finish()
    }
}

impl TaskSpec for EncryptFilesWithPgp {
    const TYPE: &'static str = "encrypt_files_with_pgp";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "lock";
    type Config = EncryptFilesWithPgpConfig;
    const DESCRIPTION: &'static str = "Encrypts files using GnuPG (PGP).";
    const EXAMPLE: &'static str = r#"- id: enc
  type: encrypt_files_with_pgp
  source: out/export.csv
  destination: out/export.csv.gpg
  recipient: partner@example.com
"#;

    /// Validates paths, glob, and ensures either `recipient` or `passphrase` is provided.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        not_blank("gpg_location", &c.gpg_location)?;
        not_blank("source", &c.source)?;
        not_blank("destination", &c.destination)?;
        let has_rcpt = c.recipient.as_deref().is_some_and(|s| !s.trim().is_empty());
        let has_pass = c.passphrase.as_deref().is_some_and(|s| !s.is_empty());
        if !has_rcpt && !has_pass {
            return Err(Diagnostic::error(
                "Give \"recipient\" (public-key) or \"passphrase\" (symmetric) for PGP encryption.",
            )
            .at_path(KeyPath::root().key("recipient")));
        }
        let matcher = compile_glob(c.pattern.as_deref(), "pattern")?;
        Ok(Box::new(PgpRunner {
            mode: PgpMode::Encrypt {
                recipient: c.recipient,
                ascii_armor: c.ascii_armor,
            },
            gpg: c.gpg_location,
            source: c.source,
            destination: c.destination,
            matcher,
            passphrase: c.passphrase,
            overwrite: c.overwrite,
        }))
    }
}

/// `decrypt_files_with_pgp`: decrypts PGP-encrypted files with GnuPG.
pub struct DecryptFilesWithPgp;

/// Config of [`DecryptFilesWithPgp`]. Its `Debug` hides `passphrase`.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DecryptFilesWithPgpConfig {
    /// Path to `gpg` executable (default `"gpg"`).
    #[serde(default = "default_gpg")]
    pub gpg_location: String,
    /// Source encrypted file, folder, or glob pattern.
    pub source: String,
    /// Destination file (for a single source file) or folder.
    pub destination: String,
    /// Optional filename glob filter when `source` is a folder.
    #[serde(default)]
    pub pattern: Option<String>,
    /// Optional passphrase (`${secret:NAME}`) for unlocking the key or symmetric cipher.
    #[serde(default)]
    pub passphrase: Option<String>,
    /// Overwrite existing destination files (default `true`).
    #[serde(default = "yes")]
    pub overwrite: bool,
}

impl std::fmt::Debug for DecryptFilesWithPgpConfig {
    /// Prints every field except `passphrase`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DecryptFilesWithPgpConfig")
            .field("gpg_location", &self.gpg_location)
            .field("source", &self.source)
            .field("destination", &self.destination)
            .field("pattern", &self.pattern)
            .field("passphrase", &self.passphrase.as_ref().map(|_| "***"))
            .field("overwrite", &self.overwrite)
            .finish()
    }
}

impl TaskSpec for DecryptFilesWithPgp {
    const TYPE: &'static str = "decrypt_files_with_pgp";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "lock-open";
    type Config = DecryptFilesWithPgpConfig;
    const DESCRIPTION: &'static str = "Decrypts PGP-encrypted files using GnuPG.";
    const EXAMPLE: &'static str = r#"- id: dec
  type: decrypt_files_with_pgp
  source: in/export.csv.gpg
  destination: in/export.csv
  passphrase: ${secret:PGP_PASS}
"#;

    /// Validates `gpg_location`, `source`, `destination`, and optional `pattern`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        not_blank("gpg_location", &c.gpg_location)?;
        not_blank("source", &c.source)?;
        not_blank("destination", &c.destination)?;
        let matcher = compile_glob(c.pattern.as_deref(), "pattern")?;
        Ok(Box::new(PgpRunner {
            mode: PgpMode::Decrypt,
            gpg: c.gpg_location,
            source: c.source,
            destination: c.destination,
            matcher,
            passphrase: c.passphrase,
            overwrite: c.overwrite,
        }))
    }
}

/// PGP operation mode.
#[derive(Clone)]
enum PgpMode {
    /// Encrypt with public key (`recipient`) or symmetric cipher.
    Encrypt {
        /// Optional recipient key identifier.
        recipient: Option<String>,
        /// Enable ASCII armor (`--armor`).
        ascii_armor: bool,
    },
    /// Decrypt.
    Decrypt,
}

/// Shared runner for [`EncryptFilesWithPgp`] and [`DecryptFilesWithPgp`].
struct PgpRunner {
    /// Encrypt or decrypt.
    mode: PgpMode,
    /// `gpg` binary path.
    gpg: String,
    /// Source file/folder/glob.
    source: String,
    /// Destination file or folder.
    destination: String,
    /// Optional compiled filename glob.
    matcher: Option<globset::GlobMatcher>,
    /// Optional passphrase sent over stdin (`--passphrase-fd 0`).
    passphrase: Option<String>,
    /// Overwrite existing destination files.
    overwrite: bool,
}

/// Builds the `gpg` CLI argument list for one `(src, dst)` file pair.
fn gpg_args(mode: &PgpMode, has_passphrase: bool, src: &Path, dst: &Path) -> Vec<String> {
    let mut args = vec!["--batch".to_owned(), "--yes".to_owned()];
    if has_passphrase {
        args.push("--pinentry-mode".to_owned());
        args.push("loopback".to_owned());
        args.push("--passphrase-fd".to_owned());
        args.push("0".to_owned());
    }
    match mode {
        PgpMode::Encrypt {
            recipient,
            ascii_armor,
        } => {
            if *ascii_armor {
                args.push("--armor".to_owned());
            }
            if let Some(r) = recipient.as_deref().filter(|s| !s.trim().is_empty()) {
                args.push("--encrypt".to_owned());
                args.push("--recipient".to_owned());
                args.push(r.to_owned());
            } else {
                args.push("--symmetric".to_owned());
            }
        }
        PgpMode::Decrypt => {
            args.push("--decrypt".to_owned());
        }
    }
    args.push("--output".to_owned());
    args.push(dst.to_string_lossy().into_owned());
    args.push(src.to_string_lossy().into_owned());
    args
}

impl Task for PgpRunner {
    /// Encrypts or decrypts each matching file via `gpg`.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let mode = self.mode.clone();
        let gpg = self.gpg.clone();
        let source = self.source.clone();
        let destination = self.destination.clone();
        let matcher = self.matcher.clone();
        let passphrase = self.passphrase.clone();
        let overwrite = self.overwrite;

        Box::pin(async move {
            let src = resolve_local(&cx, &source, "source")?;
            let dst = resolve_local(&cx, &destination, "destination")?;
            let mut files = Vec::new();
            collect_files(&src, matcher.as_ref(), false, &mut files)?;
            let multi = files.len() > 1 || dst.is_dir();
            if multi {
                std::fs::create_dir_all(&dst).map_err(|e| {
                    Diagnostic::error(format!("Could not create folder \"{destination}\"."))
                        .with_detail(e.to_string())
                })?;
            }

            for f in files {
                let target = if multi {
                    let name = f
                        .file_name()
                        .and_then(|n| n.to_str())
                        .ok_or_else(|| Diagnostic::error("Source path has no file name."))?;
                    let out_name = match &mode {
                        PgpMode::Encrypt { ascii_armor, .. } => {
                            if *ascii_armor {
                                format!("{name}.asc")
                            } else {
                                format!("{name}.gpg")
                            }
                        }
                        PgpMode::Decrypt => name
                            .strip_suffix(".gpg")
                            .or_else(|| name.strip_suffix(".pgp"))
                            .or_else(|| name.strip_suffix(".asc"))
                            .unwrap_or(name)
                            .to_owned(),
                    };
                    dst.join(out_name)
                } else {
                    if let Some(parent) = dst.parent() {
                        std::fs::create_dir_all(parent).map_err(|e| {
                            Diagnostic::error(format!(
                                "Could not create folder for \"{destination}\"."
                            ))
                            .with_detail(e.to_string())
                        })?;
                    }
                    dst.clone()
                };

                if target.exists() && !overwrite {
                    return Err(Diagnostic::error(format!(
                        "Destination \"{}\" already exists and \"overwrite\" is false.",
                        target.display()
                    )));
                }

                let args = gpg_args(&mode, passphrase.is_some(), &f, &target);
                let mut child = Command::new(&gpg)
                    .args(&args)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .spawn()
                    .map_err(|e| {
                        Diagnostic::error(format!("Could not start GnuPG (\"{gpg}\")."))
                            .with_detail(e.to_string())
                    })?;
                if let Some(ref pass) = passphrase
                    && let Some(mut stdin) = child.stdin.take()
                {
                    let _ = stdin.write_all(pass.as_bytes()).await;
                    let _ = stdin.write_all(b"\n").await;
                }
                let output = child.wait_with_output().await.map_err(|e| {
                    Diagnostic::error("Failed waiting for GnuPG.").with_detail(e.to_string())
                })?;
                if !output.status.success() {
                    let stderr = String::from_utf8_lossy(&output.stderr);
                    return Err(Diagnostic::error(format!(
                        "GnuPG failed with exit status {}.",
                        output.status
                    ))
                    .with_detail(stderr.trim().to_owned()));
                }
            }
            Ok(handed_on(&cx))
        })
    }
}

/// `verify_file_signature_with_pgp`: verifies a detached or clearsigned PGP
/// signature against a file using GnuPG (`gpg --batch --verify`).
pub struct VerifyFileSignatureWithPgp;

/// Config of [`VerifyFileSignatureWithPgp`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct VerifyFileSignatureWithPgpConfig {
    /// Path to `gpg` executable (default `"gpg"`).
    #[serde(default = "default_gpg")]
    pub gpg_location: String,
    /// Path to the file to verify.
    pub file: String,
    /// Optional detached signature file path (`.sig` / `.asc`). Omit for clearsigned files.
    #[serde(default)]
    pub signature_file: Option<String>,
}

/// Builds the `gpg --batch --verify` argument vector.
fn gpg_verify_args(file: &Path, sig: Option<&Path>) -> Vec<String> {
    let mut args = vec!["--batch".to_owned(), "--verify".to_owned()];
    if let Some(sig_path) = sig {
        args.push(sig_path.display().to_string());
    }
    args.push(file.display().to_string());
    args
}

impl TaskSpec for VerifyFileSignatureWithPgp {
    const TYPE: &'static str = "verify_file_signature_with_pgp";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "shield-check";
    type Config = VerifyFileSignatureWithPgpConfig;
    const DESCRIPTION: &'static str =
        "Verifies a detached or clearsigned PGP signature for a local file using GnuPG.";
    const EXAMPLE: &'static str = r#"- id: verify_sig
  type: verify_file_signature_with_pgp
  file: data/orders.csv
  signature_file: data/orders.csv.sig
"#;

    /// Validates non-blank `gpg_location` and `file`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        not_blank(&c.gpg_location, "gpg_location")?;
        not_blank(&c.file, "file")?;
        Ok(Box::new(VerifyPgpRunner(c)))
    }
}

/// Runnable form of [`VerifyFileSignatureWithPgp`].
struct VerifyPgpRunner(VerifyFileSignatureWithPgpConfig);

impl Task for VerifyPgpRunner {
    /// Runs `gpg --batch --verify` and fails the task if verification fails.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            let file = resolve_local(&cx, &cfg.file, "file")?;
            let sig = match cfg
                .signature_file
                .as_deref()
                .filter(|s| !s.trim().is_empty())
            {
                Some(s) => Some(resolve_local(&cx, s, "signature_file")?),
                None => None,
            };
            let args = gpg_verify_args(&file, sig.as_deref());
            let output = Command::new(&cfg.gpg_location)
                .args(&args)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .output()
                .await
                .map_err(|e| {
                    Diagnostic::error(format!("Could not start GnuPG (\"{}\").", cfg.gpg_location))
                        .with_detail(e.to_string())
                })?;
            if !output.status.success() {
                let stderr = String::from_utf8_lossy(&output.stderr);
                return Err(Diagnostic::error(format!(
                    "PGP signature verification failed with exit status {}.",
                    output.status
                ))
                .with_detail(stderr.trim().to_owned()));
            }
            Ok(handed_on(&cx))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use serde_json::json;

    use super::*;
    use crate::tasks::testing::error;

    /// Config validation catches missing recipient/passphrase and blank paths.
    #[test]
    fn checks_config() {
        assert_eq!(
            error::<EncryptFilesWithPgp>(json!({ "source": "a", "destination": "b" })).1,
            "recipient"
        );
        assert_eq!(
            error::<DecryptFilesWithPgp>(json!({ "source": "", "destination": "b" })).1,
            "source"
        );
    }

    /// Builds expected `gpg` CLI flags for public-key, symmetric, and decrypt modes.
    #[test]
    fn builds_gpg_arguments() {
        let a = gpg_args(
            &PgpMode::Encrypt {
                recipient: Some("alice@example.com".to_owned()),
                ascii_armor: true,
            },
            false,
            Path::new("in.csv"),
            Path::new("in.csv.asc"),
        );
        assert!(a.contains(&"--armor".to_owned()));
        assert!(a.contains(&"--encrypt".to_owned()));
        assert!(a.contains(&"alice@example.com".to_owned()));

        let b = gpg_args(
            &PgpMode::Decrypt,
            true,
            Path::new("in.csv.gpg"),
            Path::new("in.csv"),
        );
        assert!(b.contains(&"--passphrase-fd".to_owned()));
        assert!(b.contains(&"--decrypt".to_owned()));
    }
}
