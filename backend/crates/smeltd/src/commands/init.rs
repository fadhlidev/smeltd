//! `smeltd init <dir>`: scaffolds a project folder with a runnable example,
//! so a new user goes from nothing to `smeltd run` in one command.

use std::io::Write;
use std::path::Path;

use anyhow::Context;

use crate::exit::{Exit, Failure};

/// Files written by `init`, relative to the project folder. `{name}` is
/// replaced by the folder name.
const FILES: [(&str, &str); 7] = [
    (
        "smeltd.yaml",
        "# Smeltd project: pipelines/ and workflows/ hold the definitions,\n\
         # connections/ one file per database, env/ the values of each environment.\n\
         name: {name}\n",
    ),
    (
        "pipelines/hello.pipeline.yaml",
        "apiVersion: smeltd/v1\n\
         kind: Pipeline\n\
         name: hello\n\
         description: Logs a few greetings\n\
         params:\n  \
           GREETING: { type: string, default: hello }\n  \
           ROWS: { type: integer, default: 3 }\n\
         nodes:\n  \
           - id: gen\n    \
             type: generate_records\n    \
             limit: ${ROWS}\n    \
             fields:\n      \
               - { name: message, type: string, value: \"${GREETING} from {name}\" }\n  \
           - id: log\n    \
             type: write_to_log\n\
         links:\n  \
           - { from: gen, to: log }\n",
    ),
    (
        "workflows/nightly.workflow.yaml",
        "apiVersion: smeltd/v1\n\
         kind: Workflow\n\
         name: nightly\n\
         description: Runs the hello pipeline and reports how it went\n\
         tasks:\n  \
           - { id: start, type: start }\n  \
           - id: hello\n    \
             type: run_pipeline\n    \
             pipeline: ../pipelines/hello.pipeline.yaml\n  \
           - { id: done, type: success }\n  \
           - { id: failed, type: abort, message: hello pipeline failed }\n\
         edges:\n  \
           - { from: start, to: hello }\n  \
           - { from: hello, to: done, when: on_success }\n  \
           - { from: hello, to: failed, when: on_failure }\n",
    ),
    (
        "env/dev.yaml",
        "# Values for `--env dev`. Secrets go in the secret store, not here.\nROWS: 3\n",
    ),
    ("env/prod.yaml", "# Values for `--env prod`.\nROWS: 1000\n"),
    ("connections/.gitkeep", ""),
    (
        ".gitignore",
        "# File revisions and run history kept by `smeltd serve`; local only.\n.smeltd/\n",
    ),
];

/// Creates the project folder `dir` (or fills an empty existing one) and
/// prints what to run next.
///
/// # Errors
/// `dir` exists and isn't an empty folder (exit 2), or a file can't be
/// written.
pub(super) fn init(dir: &Path, out: &mut impl Write) -> anyhow::Result<()> {
    if dir.exists() {
        let empty = dir.is_dir()
            && std::fs::read_dir(dir)
                .with_context(|| format!("Can't read {}", dir.display()))?
                .next()
                .is_none();
        if !empty {
            let msg = format!(
                "{} already exists and isn't empty. Pick a new folder name.",
                dir.display()
            );
            return Err(Failure::error(Exit::Invalid, msg));
        }
    }
    let abs = std::path::absolute(dir).unwrap_or_else(|_| dir.to_path_buf());
    let name = abs
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("project");
    for (rel, text) in FILES {
        let path = dir.join(rel);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("Can't create {}", parent.display()))?;
        }
        std::fs::write(&path, text.replace("{name}", name))
            .with_context(|| format!("Can't write {}", path.display()))?;
    }
    let d = dir.display();
    writeln!(
        out,
        "Created project {name} in {d}.\n\nNext:\n  cd {d}\n  smeltd run pipelines/hello.pipeline.yaml --env dev\n  smeltd run workflows/nightly.workflow.yaml"
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::cli::Command;
    use crate::commands::testing::{capture, values};

    /// Fresh path for one test, not created yet.
    fn fresh(tag: &str) -> std::path::PathBuf {
        let dir =
            std::env::temp_dir().join(format!("smeltd-cli-init-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    /// The scaffold has every folder, and its definitions validate, are
    /// formatted and run (the workflow through the pipeline, with `--env`).
    #[tokio::test]
    async fn scaffolds_a_runnable_project() {
        let dir = fresh("ok").join("shop");
        let (r, out, _) = capture(Command::Init { dir: dir.clone() }).await;
        r.expect("init");
        assert!(out.starts_with("Created project shop in "), "{out}");
        for sub in ["pipelines", "workflows", "connections", "env"] {
            assert!(dir.join(sub).is_dir(), "{sub}");
        }
        let yaml = std::fs::read_to_string(dir.join("smeltd.yaml")).expect("project file");
        assert!(yaml.contains("name: shop"), "{yaml}");
        let ignore = std::fs::read_to_string(dir.join(".gitignore")).expect("gitignore");
        assert!(ignore.lines().any(|l| l == ".smeltd/"), "{ignore}");

        let paths = vec![dir.clone()];
        let (r, _, err) = capture(Command::Validate {
            paths: paths.clone(),
        })
        .await;
        r.expect(&err);
        let (r, out, _) = capture(Command::Fmt { paths, check: true }).await;
        r.expect(&out);

        let mut v = values(&[]);
        v.env = Some("dev".into());
        v.project = dir.clone();
        let run = Command::Run {
            file: dir.join("workflows/nightly.workflow.yaml"),
            values: v,
            json: true,
            timeout: None,
        };
        let (r, out, err) = capture(run).await;
        r.expect(&err);
        let json: serde_json::Value = serde_json::from_str(&out).expect("json");
        assert_eq!(json["status"], "succeeded");
    }

    /// An empty existing folder is filled; a used one is refused, untouched.
    #[tokio::test]
    async fn refuses_used_folders() {
        let dir = fresh("used");
        std::fs::create_dir_all(&dir).expect("mkdir");
        let (r, _, _) = capture(Command::Init { dir: dir.clone() }).await;
        r.expect("empty folder is fine");
        let (r, _, _) = capture(Command::Init { dir: dir.clone() }).await;
        assert_eq!(crate::exit::code(&r), 2);
        assert!(r.expect_err("used").to_string().contains("isn't empty"));

        let file = fresh("file");
        std::fs::write(&file, "x").expect("write");
        let (r, _, _) = capture(Command::Init { dir: file.clone() }).await;
        assert_eq!(crate::exit::code(&r), 2);
        assert_eq!(std::fs::read_to_string(&file).expect("kept"), "x");
    }
}
