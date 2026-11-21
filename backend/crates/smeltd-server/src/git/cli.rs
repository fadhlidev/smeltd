//! Runs the `git` binary for the operations gix can't do yet (commit, pull,
//! push, branch, switch).
//!
//! It never prompts: stdin is closed and terminal prompts are off, so missing
//! credentials fail fast instead of hanging a request, and a slow remote is
//! cut off after [`TIMEOUT`]. Messages are forced to English (`LC_ALL=C`) so
//! the error text sent to Studio is predictable.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use axum::http::StatusCode;

use super::api_error;
use crate::error::ApiError;

/// Longest a git command may run (a pull or push over a slow network).
pub const TIMEOUT: Duration = Duration::from_secs(120);

/// Runs `bin args...` in `dir` with extra `env`, returning stdout.
///
/// # Errors
/// 501 `git_unavailable` when the binary can't be started, 504
/// `git_timeout` after [`TIMEOUT`], 409 `git_failed` with git's own message
/// when it exits non-zero.
pub async fn run(
    bin: &Path,
    dir: &Path,
    args: &[&str],
    env: &[(&str, &str)],
) -> Result<String, ApiError> {
    run_for(bin, dir, args, env, TIMEOUT).await
}

/// [`run`] with an explicit time limit (tests use a short one).
async fn run_for(
    bin: &Path,
    dir: &Path,
    args: &[&str],
    env: &[(&str, &str)],
    limit: Duration,
) -> Result<String, ApiError> {
    let mut cmd = tokio::process::Command::new(bin);
    cmd.args(args)
        .current_dir(dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("LC_ALL", "C");
    for (k, v) in env {
        cmd.env(k, v);
    }
    let child = cmd.spawn().map_err(|e| {
        api_error(
            StatusCode::NOT_IMPLEMENTED,
            "git_unavailable",
            format!(
                "Git can't be started ({}: {e}); install git or point SMELTD_GIT at it.",
                bin.display()
            ),
        )
    })?;
    let out = match tokio::time::timeout(limit, child.wait_with_output()).await {
        Ok(out) => out.map_err(|e| {
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                format!("Git failed to run: {e}"),
            )
        })?,
        Err(_) => {
            return Err(api_error(
                StatusCode::GATEWAY_TIMEOUT,
                "git_timeout",
                format!(
                    "git {} took longer than {}s.",
                    args.join(" "),
                    limit.as_secs()
                ),
            ));
        }
    };
    if !out.status.success() {
        return Err(failed(args, &out.stderr, &out.stdout));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// 409 `git_failed` carrying git's message: stderr, else stdout (`git
/// commit` reports "nothing to commit" on stdout).
fn failed(args: &[&str], stderr: &[u8], stdout: &[u8]) -> ApiError {
    let text = String::from_utf8_lossy(if stderr.trim_ascii().is_empty() {
        stdout
    } else {
        stderr
    })
    .trim()
    .to_owned();
    let cmd = args.iter().find(|a| !a.starts_with('-')).unwrap_or(&"");
    let detail = if text.is_empty() {
        "no output".to_owned()
    } else {
        text
    };
    api_error(
        StatusCode::CONFLICT,
        "git_failed",
        format!("git {cmd} failed: {detail}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Stdout comes back on success; env and working folder are applied.
    #[tokio::test]
    async fn returns_stdout() {
        let dir = std::env::temp_dir();
        let out = run(
            Path::new("sh"),
            &dir,
            &["-c", "printf '%s %s' \"$X\" \"$GIT_TERMINAL_PROMPT\""],
            &[("X", "hi")],
        )
        .await
        .expect("ok");
        assert_eq!(out, "hi 0");
    }

    /// Each failure has its own status and code.
    #[tokio::test]
    async fn maps_failures() {
        let dir = std::env::temp_dir();
        let e = run(Path::new("/nonexistent/git"), &dir, &[], &[])
            .await
            .expect_err("missing");
        assert_eq!((e.status.as_u16(), e.code), (501, "git_unavailable"));
        assert!(e.message.contains("SMELTD_GIT"), "{}", e.message);
        let e = run(Path::new("sh"), &dir, &["-c", "echo boom >&2; exit 1"], &[])
            .await
            .expect_err("fails");
        assert_eq!((e.status.as_u16(), e.code), (409, "git_failed"));
        // The first non-flag argument names the command, as `commit` would.
        assert_eq!(e.message, "git echo boom >&2; exit 1 failed: boom");
        let e = run(Path::new("sh"), &dir, &["-c", "echo quiet; exit 1"], &[])
            .await
            .expect_err("stdout");
        assert!(e.message.ends_with(": quiet"), "{}", e.message);
        let e = run(Path::new("false"), &dir, &[], &[])
            .await
            .expect_err("silent");
        assert_eq!(e.message, "git  failed: no output");
        let e = run_for(
            Path::new("sleep"),
            &dir,
            &["5"],
            &[],
            Duration::from_millis(50),
        )
        .await
        .expect_err("slow");
        assert_eq!((e.status.as_u16(), e.code), (504, "git_timeout"));
    }
}
