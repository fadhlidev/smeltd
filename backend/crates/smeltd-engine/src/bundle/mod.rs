//! Versioned project bundle export, verification, and import (`.zip` + `manifest.json`).
//!
//! Bundles package all YAML project definitions (`*.pipeline.yaml`,
//! `*.workflow.yaml`, `connections/*.yaml`, `storages/*.yaml`, `env/*.yaml`,
//! `schedules/*.yaml`, `notifications/*.yaml`) with per-file SHA-256 checksums
//! and optional per-stage environment overrides. Secret files (`.env`,
//! `secrets.json`, `master.key`) and runtime folders (`.git/`, `.smeltd/`) are
//! always excluded.

use std::collections::BTreeMap;
use std::io::{Cursor, Read as _, Write as _};
use std::path::{Path, PathBuf};

use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipArchive, ZipWriter};

/// Name of the JSON manifest stored at the root of every Smeltd bundle archive.
pub const MANIFEST_FILE: &str = "manifest.json";

/// Bundle format API version.
pub const API_VERSION: &str = "smeltd/v1";

/// One file recorded in [`BundleManifest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BundleEntry {
    /// Forward-slash relative path inside the project folder.
    pub path: String,
    /// Uncompressed file size in bytes.
    pub size: u64,
    /// Lowercase hex SHA-256 digest of the file contents.
    pub sha256: String,
}

/// Metadata and integrity manifest stored in `manifest.json` inside a bundle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BundleManifest {
    /// Format version (`"smeltd/v1"`).
    pub api_version: String,
    /// Bundle version label (e.g. `"1.0.0"`).
    pub version: String,
    /// Name of the source project folder.
    pub project_name: String,
    /// UTC creation timestamp (RFC 3339).
    pub created_at: String,
    /// Packaged files in deterministic sorted order.
    pub entries: Vec<BundleEntry>,
    /// Optional per-environment variable overrides (e.g. `staging`, `prod`).
    #[serde(default)]
    pub env_overrides: BTreeMap<String, BTreeMap<String, Value>>,
}

/// Options controlling [`export_bundle`] and [`export_bundle_bytes`].
#[derive(Debug, Clone)]
pub struct ExportOptions {
    /// Bundle version label (defaults to `"0.1.0"`).
    pub version: String,
    /// Optional per-environment variable overrides embedded in the manifest.
    pub env_overrides: BTreeMap<String, BTreeMap<String, Value>>,
}

impl Default for ExportOptions {
    /// Defaults to version `"0.1.0"` with no environment overrides.
    fn default() -> Self {
        Self {
            version: "0.1.0".to_owned(),
            env_overrides: BTreeMap::new(),
        }
    }
}

/// Options controlling [`import_bundle`] and [`import_bundle_bytes`].
#[derive(Debug, Default, Clone)]
pub struct ImportOptions {
    /// Optional target environment stage (e.g. `"staging"`, `"prod"`): applies
    /// matching `env_overrides` from the manifest into `env/<target_env>.yaml`.
    pub target_env: Option<String>,
    /// Overwrite existing files in the target directory (default `false`).
    pub overwrite: bool,
    /// Verify the bundle and compute the report without writing any files.
    pub dry_run: bool,
}

/// Result returned by [`import_bundle`] and [`import_bundle_bytes`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportReport {
    /// Imported bundle version.
    pub version: String,
    /// Source project name.
    pub project_name: String,
    /// Relative paths written (or that would be written in `dry_run` mode).
    pub files_written: Vec<String>,
    /// Relative paths skipped because they already existed and `overwrite` was `false`.
    pub files_skipped: Vec<String>,
    /// Environment name whose overrides were applied, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env_applied: Option<String>,
    /// Whether this was a dry run.
    pub dry_run: bool,
}

/// Errors produced by bundle export, inspection, or import.
#[derive(Debug, thiserror::Error)]
pub enum BundleError {
    /// Project directory does not exist or is not a directory.
    #[error("project directory `{0}` does not exist")]
    MissingProject(PathBuf),
    /// Invalid bundle version label.
    #[error("bundle version must not be empty")]
    EmptyVersion,
    /// Bundle archive is corrupt or missing `manifest.json`.
    #[error("invalid bundle archive: {0}")]
    InvalidArchive(String),
    /// Archive entry contains a path traversal (`..` or absolute path).
    #[error("unsafe path `{0}` inside bundle archive")]
    UnsafePath(String),
    /// Archive entry failed SHA-256 verification against `manifest.json`.
    #[error("checksum mismatch for `{path}`: expected {expected}, got {actual}")]
    ChecksumMismatch {
        /// Relative path of the mismatched entry.
        path: String,
        /// Digest recorded in `manifest.json`.
        expected: String,
        /// Actual digest computed from archive bytes.
        actual: String,
    },
    /// Filesystem or ZIP I/O failure.
    #[error("bundle I/O error: {0}")]
    Io(String),
}

/// Exports `project_dir` as a verified ZIP bundle written to `out_path`.
///
/// # Errors
/// Missing project folder, invalid version, or I/O/ZIP error.
pub fn export_bundle(
    project_dir: &Path,
    out_path: &Path,
    opts: ExportOptions,
) -> Result<BundleManifest, BundleError> {
    let (bytes, manifest) = export_bundle_bytes(project_dir, opts)?;
    if let Some(parent) = out_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).map_err(|e| BundleError::Io(e.to_string()))?;
    }
    std::fs::write(out_path, bytes).map_err(|e| BundleError::Io(e.to_string()))?;
    Ok(manifest)
}

/// Exports `project_dir` into an in-memory ZIP bundle and returns `(zip_bytes, manifest)`.
///
/// # Errors
/// Missing project folder, invalid version, or I/O/ZIP error.
pub fn export_bundle_bytes(
    project_dir: &Path,
    opts: ExportOptions,
) -> Result<(Vec<u8>, BundleManifest), BundleError> {
    if !project_dir.is_dir() {
        return Err(BundleError::MissingProject(project_dir.to_owned()));
    }
    let version = opts.version.trim().to_owned();
    if version.is_empty() {
        return Err(BundleError::EmptyVersion);
    }

    let mut files = Vec::new();
    collect_project_files(project_dir, project_dir, &mut files)?;
    files.sort_by(|a, b| a.0.cmp(&b.0));

    let mut entries = Vec::with_capacity(files.len());
    let mut buf = Cursor::new(Vec::new());
    {
        let mut zip = ZipWriter::new(&mut buf);
        let zip_opts = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);

        for (rel, abs) in &files {
            let data = std::fs::read(abs).map_err(|e| BundleError::Io(e.to_string()))?;
            let sha256 = sha256_hex(&data);
            entries.push(BundleEntry {
                path: rel.clone(),
                size: data.len() as u64,
                sha256,
            });
            zip.start_file(rel, zip_opts)
                .map_err(|e| BundleError::Io(e.to_string()))?;
            zip.write_all(&data)
                .map_err(|e| BundleError::Io(e.to_string()))?;
        }

        let project_name = project_dir
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("project")
            .to_owned();
        let manifest = BundleManifest {
            api_version: API_VERSION.to_owned(),
            version,
            project_name,
            created_at: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            entries,
            env_overrides: opts.env_overrides,
        };
        let manifest_json =
            serde_json::to_vec_pretty(&manifest).map_err(|e| BundleError::Io(e.to_string()))?;
        zip.start_file(MANIFEST_FILE, zip_opts)
            .map_err(|e| BundleError::Io(e.to_string()))?;
        zip.write_all(&manifest_json)
            .map_err(|e| BundleError::Io(e.to_string()))?;
        zip.finish().map_err(|e| BundleError::Io(e.to_string()))?;
        Ok((buf.into_inner(), manifest))
    }
}

/// Reads and integrity-checks a bundle file at `bundle_path`.
///
/// # Errors
/// Corrupt archive, missing manifest, unsafe path, or checksum mismatch.
pub fn inspect_bundle(bundle_path: &Path) -> Result<BundleManifest, BundleError> {
    let bytes = std::fs::read(bundle_path).map_err(|e| BundleError::Io(e.to_string()))?;
    inspect_bundle_bytes(&bytes)
}

/// Reads and integrity-checks an in-memory bundle ZIP archive.
///
/// # Errors
/// Corrupt archive, missing manifest, unsafe path, or checksum mismatch.
pub fn inspect_bundle_bytes(bytes: &[u8]) -> Result<BundleManifest, BundleError> {
    let (manifest, _) = read_and_verify(bytes)?;
    Ok(manifest)
}

/// Imports a verified bundle file from `bundle_path` into `target_dir`.
///
/// # Errors
/// Verification failure or filesystem write error.
pub fn import_bundle(
    bundle_path: &Path,
    target_dir: &Path,
    opts: &ImportOptions,
) -> Result<ImportReport, BundleError> {
    let bytes = std::fs::read(bundle_path).map_err(|e| BundleError::Io(e.to_string()))?;
    import_bundle_bytes(&bytes, target_dir, opts)
}

/// Imports a verified in-memory bundle ZIP archive into `target_dir`.
///
/// # Errors
/// Verification failure or filesystem write error.
pub fn import_bundle_bytes(
    bytes: &[u8],
    target_dir: &Path,
    opts: &ImportOptions,
) -> Result<ImportReport, BundleError> {
    let (manifest, contents) = read_and_verify(bytes)?;
    if !opts.dry_run {
        std::fs::create_dir_all(target_dir).map_err(|e| BundleError::Io(e.to_string()))?;
    }

    let mut files_written = Vec::new();
    let mut files_skipped = Vec::new();
    for entry in &manifest.entries {
        let dest = target_dir.join(&entry.path);
        if dest.exists() && !opts.overwrite {
            files_skipped.push(entry.path.clone());
            continue;
        }
        if !opts.dry_run {
            if let Some(parent) = dest.parent() {
                std::fs::create_dir_all(parent).map_err(|e| BundleError::Io(e.to_string()))?;
            }
            let data = contents
                .get(&entry.path)
                .ok_or_else(|| BundleError::InvalidArchive(format!("missing `{}`", entry.path)))?;
            std::fs::write(&dest, data).map_err(|e| BundleError::Io(e.to_string()))?;
        }
        files_written.push(entry.path.clone());
    }

    let mut env_applied = None;
    if let Some(stage) = opts
        .target_env
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        && let Some(overrides) = manifest.env_overrides.get(stage)
    {
        env_applied = Some(stage.to_owned());
        if !opts.dry_run {
            apply_env_overrides(target_dir, stage, overrides)?;
        }
    }

    Ok(ImportReport {
        version: manifest.version,
        project_name: manifest.project_name,
        files_written,
        files_skipped,
        env_applied,
        dry_run: opts.dry_run,
    })
}

/// Parses `manifest.json` and verifies every listed file's path safety and SHA-256.
fn read_and_verify(
    bytes: &[u8],
) -> Result<(BundleManifest, BTreeMap<String, Vec<u8>>), BundleError> {
    let mut archive = ZipArchive::new(Cursor::new(bytes))
        .map_err(|e| BundleError::InvalidArchive(e.to_string()))?;

    let manifest: BundleManifest = {
        let mut mf = archive
            .by_name(MANIFEST_FILE)
            .map_err(|_| BundleError::InvalidArchive(format!("missing `{MANIFEST_FILE}`")))?;
        let mut raw = String::new();
        mf.read_to_string(&mut raw)
            .map_err(|e| BundleError::InvalidArchive(e.to_string()))?;
        serde_json::from_str(&raw)
            .map_err(|e| BundleError::InvalidArchive(format!("invalid {MANIFEST_FILE}: {e}")))?
    };

    if manifest.api_version != API_VERSION {
        return Err(BundleError::InvalidArchive(format!(
            "unsupported bundle api_version `{}`",
            manifest.api_version
        )));
    }

    let mut contents = BTreeMap::new();
    for entry in &manifest.entries {
        validate_rel_path(&entry.path)?;
        let mut file = archive.by_name(&entry.path).map_err(|_| {
            BundleError::InvalidArchive(format!(
                "manifest lists `{}` which is missing from the archive",
                entry.path
            ))
        })?;
        let mut data = Vec::new();
        file.read_to_end(&mut data)
            .map_err(|e| BundleError::Io(e.to_string()))?;
        let actual = sha256_hex(&data);
        if actual != entry.sha256 {
            return Err(BundleError::ChecksumMismatch {
                path: entry.path.clone(),
                expected: entry.sha256.clone(),
                actual,
            });
        }
        contents.insert(entry.path.clone(), data);
    }
    Ok((manifest, contents))
}

/// Merges `overrides` into `<target_dir>/env/<stage>.yaml` (creating it if absent).
fn apply_env_overrides(
    target_dir: &Path,
    stage: &str,
    overrides: &BTreeMap<String, Value>,
) -> Result<(), BundleError> {
    validate_rel_path(&format!("env/{stage}.yaml"))?;
    let env_dir = target_dir.join("env");
    std::fs::create_dir_all(&env_dir).map_err(|e| BundleError::Io(e.to_string()))?;
    let path = env_dir.join(format!("{stage}.yaml"));
    let mut merged: BTreeMap<String, Value> = match std::fs::read_to_string(&path) {
        Ok(text) => smeltd_spec::env_file::parse_env_file(&text).unwrap_or_default(),
        Err(_) => BTreeMap::new(),
    };
    for (k, v) in overrides {
        merged.insert(k.clone(), v.clone());
    }
    let mut yaml = String::new();
    for (k, v) in &merged {
        let encoded = serde_json::to_string(v).map_err(|e| BundleError::Io(e.to_string()))?;
        yaml.push_str(&format!("{k}: {encoded}\n"));
    }
    std::fs::write(&path, yaml).map_err(|e| BundleError::Io(e.to_string()))
}

/// Recursively collects safe project YAML files, excluding secrets & runtime dirs.
fn collect_project_files(
    root: &Path,
    dir: &Path,
    out: &mut Vec<(String, PathBuf)>,
) -> Result<(), BundleError> {
    for entry in std::fs::read_dir(dir).map_err(|e| BundleError::Io(e.to_string()))? {
        let entry = entry.map_err(|e| BundleError::Io(e.to_string()))?;
        let path = entry.path();
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if is_excluded(&name) {
            continue;
        }
        if path.is_dir() {
            collect_project_files(root, &path, out)?;
        } else if path.is_file() && is_bundleable_file(&name) {
            let rel = path
                .strip_prefix(root)
                .map_err(|e| BundleError::Io(e.to_string()))?
                .to_string_lossy()
                .replace('\\', "/");
            validate_rel_path(&rel)?;
            out.push((rel, path));
        }
    }
    Ok(())
}

/// Returns `true` for folders or files that must never be packaged into a bundle.
fn is_excluded(name: &str) -> bool {
    name.starts_with('.')
        || matches!(
            name,
            "secrets.json" | "master.key" | "users.json" | "target" | "node_modules"
        )
}

/// Returns `true` for Smeltd project definition/config YAML files.
fn is_bundleable_file(name: &str) -> bool {
    name.ends_with(".yaml") || name.ends_with(".yml")
}

/// Rejects absolute paths, backslashes, empty segments, and `..` traversal.
fn validate_rel_path(rel: &str) -> Result<(), BundleError> {
    if rel.is_empty() || rel.starts_with('/') || rel.contains('\\') || rel == MANIFEST_FILE {
        return Err(BundleError::UnsafePath(rel.to_owned()));
    }
    for seg in rel.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err(BundleError::UnsafePath(rel.to_owned()));
        }
    }
    Ok(())
}

/// Computes lowercase hex SHA-256 of `data`.
fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// Creates a fresh temp directory for a bundle test.
    fn temp(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "smeltd-bundle-{tag}-{}-{}",
            std::process::id(),
            uuid::Uuid::now_v7().simple()
        ));
        std::fs::create_dir_all(&dir).expect("mkdir");
        dir
    }

    /// Full round-trip: export excludes secrets, inspect verifies SHA-256,
    /// import writes definitions and applies target_env overrides.
    #[test]
    fn export_inspect_import_roundtrip_and_secret_exclusion() {
        let src = temp("src");
        let dst = temp("dst");
        let out_zip = temp("zip").join("release.zip");

        std::fs::create_dir_all(src.join("env")).expect("mkdir env");
        std::fs::create_dir_all(src.join(".smeltd")).expect("mkdir .smeltd");
        std::fs::write(
            src.join("etl.pipeline.yaml"),
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: etl\nnodes: []\n",
        )
        .expect("write pipeline");
        std::fs::write(src.join("env/dev.yaml"), "HOST: dev.local\n").expect("write env");
        // Sensitive files that MUST be excluded from the bundle:
        std::fs::write(src.join(".env"), "SECRET=nope\n").expect("write .env");
        std::fs::write(src.join("secrets.json"), "{}").expect("write secrets");
        std::fs::write(src.join("master.key"), "key").expect("write key");
        std::fs::write(src.join(".smeltd/audit.jsonl"), "{}\n").expect("write audit");

        let mut prod_override = BTreeMap::new();
        prod_override.insert("HOST".to_owned(), json!("prod.internal"));
        let manifest = export_bundle(
            &src,
            &out_zip,
            ExportOptions {
                version: "1.2.0".into(),
                env_overrides: BTreeMap::from([("prod".to_owned(), prod_override)]),
            },
        )
        .expect("export");
        assert_eq!(manifest.version, "1.2.0");
        assert_eq!(manifest.entries.len(), 2);
        assert!(manifest.entries.iter().all(|e| !e.path.contains("secret")));
        assert!(manifest.entries.iter().all(|e| !e.path.starts_with('.')));

        let inspected = inspect_bundle(&out_zip).expect("inspect");
        assert_eq!(inspected, manifest);

        // Dry run writes nothing.
        let dry = import_bundle(
            &out_zip,
            &dst,
            &ImportOptions {
                target_env: Some("prod".into()),
                overwrite: false,
                dry_run: true,
            },
        )
        .expect("dry run");
        assert!(dry.dry_run);
        assert_eq!(dry.files_written.len(), 2);
        assert!(!dst.join("etl.pipeline.yaml").exists());

        // Real import writes definitions + applies prod env override.
        let report = import_bundle(
            &out_zip,
            &dst,
            &ImportOptions {
                target_env: Some("prod".into()),
                overwrite: false,
                dry_run: false,
            },
        )
        .expect("import");
        assert_eq!(report.files_written.len(), 2);
        assert_eq!(report.env_applied.as_deref(), Some("prod"));
        assert!(dst.join("etl.pipeline.yaml").exists());
        let prod_env = std::fs::read_to_string(dst.join("env/prod.yaml")).expect("read prod env");
        assert!(prod_env.contains("prod.internal"), "{prod_env}");

        // Second import without overwrite skips existing files.
        let second = import_bundle(&out_zip, &dst, &ImportOptions::default()).expect("second");
        assert_eq!(second.files_written.len(), 0);
        assert_eq!(second.files_skipped.len(), 2);

        let _ = std::fs::remove_dir_all(&src);
        let _ = std::fs::remove_dir_all(&dst);
        let _ = std::fs::remove_dir_all(out_zip.parent().expect("parent"));
    }

    /// Rejects tampered file bytes (SHA-256 mismatch) and zip-slip paths.
    #[test]
    fn rejects_tampered_checksum_and_zip_slip() {
        let mut buf = Cursor::new(Vec::new());
        {
            let mut zip = ZipWriter::new(&mut buf);
            let opts = SimpleFileOptions::default();
            zip.start_file("etl.pipeline.yaml", opts).expect("start");
            zip.write_all(b"tampered content").expect("write");
            let bad_manifest = BundleManifest {
                api_version: API_VERSION.into(),
                version: "1.0.0".into(),
                project_name: "p".into(),
                created_at: "2026-12-06T00:00:00Z".into(),
                entries: vec![BundleEntry {
                    path: "etl.pipeline.yaml".into(),
                    size: 16,
                    sha256: "0000".into(),
                }],
                env_overrides: BTreeMap::new(),
            };
            zip.start_file(MANIFEST_FILE, opts).expect("mf");
            zip.write_all(&serde_json::to_vec(&bad_manifest).expect("json"))
                .expect("write mf");
            zip.finish().expect("finish");
        }
        assert!(matches!(
            inspect_bundle_bytes(&buf.into_inner()),
            Err(BundleError::ChecksumMismatch { .. })
        ));
        assert!(matches!(
            validate_rel_path("../escape.yaml"),
            Err(BundleError::UnsafePath(_))
        ));
    }
}
