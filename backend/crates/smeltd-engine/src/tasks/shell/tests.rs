//! Tests of the `shell` task: build checks, and whole workflows running
//! real processes (`sh`, so Unix only): exit codes, script files,
//! folders, environment, secrets, timeouts and stopping the run.

use std::path::Path;
use std::time::Duration;

use serde_json::json;
use smeltd_spec::Definition;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::tasks::testing::{context, error, problem, project, run};
use crate::{Registry, RunStatus, run_with};

/// Both or neither of `script` and `file`, blank ones, an empty `shell`,
/// a bad `env` name and a `timeout` out of range are refused at their key.
#[test]
fn build_errors() {
    let cases = [
        (json!({"script": "s", "file": "f"}), "not both", "file"),
        (json!({}), "Give the script", "script"),
        (json!({"script": " "}), "can't be empty", "script"),
        (json!({"file": ""}), "can't be empty", "file"),
        (
            json!({"script": "s", "shell": []}),
            "needs a program",
            "shell",
        ),
        (
            json!({"script": "s", "shell": [" "]}),
            "needs a program",
            "shell",
        ),
        (
            json!({"script": "s", "env": {"A=B": "x"}}),
            "can't be an environment",
            "env",
        ),
        (
            json!({"script": "s", "timeout": 0}),
            "Time out after",
            "timeout",
        ),
        (
            json!({"script": "s", "timeout": MAX_SECONDS * 2.0}),
            "Time out after",
            "timeout",
        ),
    ];
    for (config, msg, key) in cases {
        let (got, at) = error::<Shell>(config);
        assert!(got.contains(msg), "{got}");
        assert_eq!(at, key);
    }
    let ok = serde_json::from_value(json!({"file": "a.sh", "timeout": 1})).expect("shape");
    assert!(Shell::build(ok).is_ok());
}

/// A shell `task` (flow mapping body after `id: t, type: shell,`).
fn task(body: &str) -> String {
    format!("{{ id: t, type: shell, {body} }}")
}

/// Scripts run in the workflow's folder (or `dir`) with `env` (secrets
/// filled in); a failing one reports its exit code and stderr tail with
/// the secret masked; script files run by path; missing programs and
/// files fail.
#[cfg(unix)]
#[tokio::test]
async fn runs_scripts() {
    let dir = project("shell", &[]);
    std::fs::create_dir_all(dir.join("work")).expect("mkdir");
    let r = run(
        &dir,
        &task("script: 'printf %s \"$A\" > out.txt', env: { A: one }"),
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.steps[1].error);
    assert_eq!(
        std::fs::read_to_string(dir.join("out.txt")).expect("out"),
        "one"
    );
    let r = run(&dir, &task("script: 'pwd > here.txt', dir: work")).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.steps[1].error);
    let here = std::fs::read_to_string(dir.join("work/here.txt")).expect("here");
    assert!(here.trim_end().ends_with("work"), "{here}");
    let failing = "script: 'echo $PW >&2; echo seen >&2; exit 3', env: { PW: '${secret:PW}' }";
    let r = run(&dir, &task(failing)).await;
    let p = problem(&r);
    assert!(p.contains("exit code 3") && p.contains("seen"), "{p}");
    assert!(p.contains("***") && !p.contains("pw-hidden-42"), "{p}");
    std::fs::write(dir.join("job.sh"), "echo \"$0\" > ran.txt\n").expect("write");
    let r = run(&dir, &task("file: job.sh")).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.steps[1].error);
    assert!(
        std::fs::read_to_string(dir.join("ran.txt"))
            .expect("ran")
            .contains("job.sh")
    );
    let r = run(&dir, &task("file: gone.sh")).await;
    assert!(problem(&r).contains("doesn't exist"), "{}", problem(&r));
    let r = run(&dir, &task("script: x, shell: [smeltd-no-such-program]")).await;
    assert!(problem(&r).contains("Could not start"), "{}", problem(&r));
    let r = run(&dir, &task("script: 'kill -9 $$'")).await;
    assert!(problem(&r).contains("signal 9"), "{}", problem(&r));
    let r = run(&dir, &task("script: ':'")).await;
    assert!(r.steps[1].error.is_none());
    std::fs::remove_dir_all(&dir).expect("clean");
}

/// A script that takes too long is stopped with its children: a child
/// that would write a file later never does.
#[cfg(unix)]
#[tokio::test]
async fn times_out_and_kills_the_group() {
    let dir = project("shell-timeout", &[]);
    let r = run(
        &dir,
        &task("script: '(sleep 1; touch late) & echo started >&2; sleep 30', timeout: 0.3"),
    )
    .await;
    let p = problem(&r);
    assert!(
        p.contains("didn't end within 0.3 seconds") && p.contains("started"),
        "{p}"
    );
    late_never_written(&dir).await;
}

/// Stopping the run kills the script's whole group.
#[cfg(unix)]
#[tokio::test]
async fn stopping_the_run_kills_the_group() {
    let dir = project("shell-stop", &[]);
    let def = Definition::parse(&format!(
        "apiVersion: smeltd/v1\nkind: Workflow\nname: w\n\
         tasks: [{{ id: s, type: start }}, {}]\nedges: [{{ from: s, to: t }}]\n",
        task("script: '(sleep 1; touch late) & sleep 30'")
    ))
    .expect("parses");
    let cancel = CancellationToken::new();
    let stop = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        stop.cancel();
    });
    let r = run_with(&Registry::builtin(), &def, &context(&dir), &cancel)
        .await
        .expect("run");
    assert_eq!(r.status, RunStatus::Cancelled);
    late_never_written(&dir).await;
}

/// Waits past the moment a killed child would have written `late`, then
/// checks it didn't, and removes `dir`.
async fn late_never_written(dir: &Path) {
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(!dir.join("late").exists(), "child outlived the task");
    std::fs::remove_dir_all(dir).expect("clean");
}
