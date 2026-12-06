//! `smeltd bundle` subcommands: export, inspect, and import versioned project bundles.

use std::io::Write;

use smeltd_engine::bundle::{
    ExportOptions, ImportOptions, export_bundle, import_bundle, inspect_bundle,
};

use crate::cli::BundleCommand;

/// Executes `smeltd bundle export|inspect|import`.
///
/// # Errors
/// Bundle creation, verification, or extraction fails.
pub fn run(cmd: BundleCommand, out: &mut impl Write) -> anyhow::Result<()> {
    match cmd {
        BundleCommand::Export {
            project,
            output,
            version,
        } => {
            let manifest = export_bundle(
                &project,
                &output,
                ExportOptions {
                    version,
                    ..Default::default()
                },
            )?;
            writeln!(
                out,
                "Exported {} v{} ({} files) to {}",
                manifest.project_name,
                manifest.version,
                manifest.entries.len(),
                output.display()
            )?;
            Ok(())
        }
        BundleCommand::Inspect { bundle, json } => {
            let manifest = inspect_bundle(&bundle)?;
            if json {
                writeln!(out, "{}", serde_json::to_string_pretty(&manifest)?)?;
            } else {
                writeln!(
                    out,
                    "Bundle {} v{} ({} files, created {})",
                    manifest.project_name,
                    manifest.version,
                    manifest.entries.len(),
                    manifest.created_at
                )?;
                for entry in &manifest.entries {
                    writeln!(
                        out,
                        "  {} ({} bytes, sha256:{})",
                        entry.path,
                        entry.size,
                        &entry.sha256[..12.min(entry.sha256.len())]
                    )?;
                }
            }
            Ok(())
        }
        BundleCommand::Import {
            bundle,
            target,
            env,
            overwrite,
            dry_run,
        } => {
            let report = import_bundle(
                &bundle,
                &target,
                &ImportOptions {
                    target_env: env,
                    overwrite,
                    dry_run,
                },
            )?;
            let verb = if report.dry_run {
                "Would import"
            } else {
                "Imported"
            };
            writeln!(
                out,
                "{verb} {} v{}: {} written, {} skipped",
                report.project_name,
                report.version,
                report.files_written.len(),
                report.files_skipped.len()
            )?;
            if let Some(stage) = &report.env_applied {
                writeln!(out, "Applied environment overrides for `{stage}`")?;
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// CLI round-trip: `bundle export` -> `bundle inspect --json` -> `bundle import`.
    #[test]
    fn cli_bundle_export_inspect_import() {
        let base = std::env::temp_dir().join(format!("smeltd-cli-bundle-{}", std::process::id()));
        let src = base.join("src");
        let dst = base.join("dst");
        let zip = base.join("out.zip");
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&src).expect("mkdir");
        std::fs::write(
            src.join("demo.pipeline.yaml"),
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: demo\nnodes: []\n",
        )
        .expect("write");

        let mut out = Vec::new();
        run(
            BundleCommand::Export {
                project: src.clone(),
                output: zip.clone(),
                version: "2.0.0".into(),
            },
            &mut out,
        )
        .expect("export");
        assert!(String::from_utf8_lossy(&out).contains("v2.0.0"));

        out.clear();
        run(
            BundleCommand::Inspect {
                bundle: zip.clone(),
                json: true,
            },
            &mut out,
        )
        .expect("inspect");
        assert!(String::from_utf8_lossy(&out).contains("\"version\": \"2.0.0\""));

        out.clear();
        run(
            BundleCommand::Import {
                bundle: zip,
                target: dst.clone(),
                env: None,
                overwrite: false,
                dry_run: false,
            },
            &mut out,
        )
        .expect("import");
        assert!(dst.join("demo.pipeline.yaml").exists());

        let _ = std::fs::remove_dir_all(&base);
    }
}
