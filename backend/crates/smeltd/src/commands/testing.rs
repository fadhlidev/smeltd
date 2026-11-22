//! Helpers shared by the command tests.

use std::path::{Path, PathBuf};

use smeltd_engine::secrets::StoreLocation;

use super::dispatch;
use crate::cli::{Command, SecretCommand, ValueArgs};

/// Path to a bundled example definition.
pub(crate) fn example(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples")
        .join(name)
}

/// Writes `src` to a fresh temp file and returns its path.
pub(crate) fn temp(name: &str, src: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("smeltd-cli-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("dir");
    let path = dir.join(name);
    std::fs::write(&path, src).expect("write");
    path
}

/// `--param` pairs, no environment, current folder as project.
pub(crate) fn values(params: &[(&str, &str)]) -> ValueArgs {
    ValueArgs {
        params: params
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect(),
        env: None,
        project: ".".into(),
    }
}

/// `run FILE --json` with `--param` pairs and no environment.
pub(crate) fn run_cmd(file: PathBuf, params: &[(&str, &str)]) -> Command {
    Command::Run {
        file,
        values: values(params),
        json: true,
        timeout: None,
    }
}

/// Runs `dispatch` (empty stdin, empty secret store) and returns its
/// result plus captured stdout and stderr.
pub(crate) async fn capture(command: Command) -> (anyhow::Result<()>, String, String) {
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let store = store_at("capture");
    let result = dispatch(command, &store, &mut std::io::empty(), &mut out, &mut err).await;
    let text = |b: Vec<u8>| String::from_utf8(b).expect("utf8");
    (result, text(out), text(err))
}

/// Store location in a fresh folder for one test.
pub(crate) fn store_at(name: &str) -> StoreLocation {
    let dir = std::env::temp_dir().join(format!("smeltd-cli-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    StoreLocation {
        file: dir.join("secrets.json"),
        key_file: dir.join("master.key"),
        key: None,
    }
}

/// Runs one `secret` action with `stdin` as input.
pub(crate) fn secret_cmd(
    at: &StoreLocation,
    cmd: SecretCommand,
    stdin: &str,
) -> (anyhow::Result<()>, String) {
    let mut out = Vec::new();
    let result = super::secret::secret(cmd, at, &mut stdin.as_bytes(), &mut out);
    (result, String::from_utf8(out).expect("utf8"))
}
