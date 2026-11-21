//! Runs the bundled shop example (`examples/shop/`) end to end against the
//! test Postgres and Mailpit servers: the nightly workflow loads the CSV,
//! writes the Excel report, and mails the team when a step fails.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};
use smeltd_spec::Definition;
use tokio_util::sync::CancellationToken;

use crate::nodes::postgres::testdb;
use crate::nodes::testservers::mailpit;
use crate::secrets::Secrets;
use crate::{Registry, RunContext, RunReport, RunStatus, StepStatus, run_with};

/// The bundled shop example folder.
fn shop() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/shop")
}

/// A fresh copy of the shop example in the temp folder, so the run's
/// `out/` report lands there and not in the source tree.
fn copy_of_shop() -> PathBuf {
    let dir = std::env::temp_dir().join(format!("smeltd-example-shop-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    for sub in ["", "connections", "data", "env"] {
        let from = shop().join(sub);
        std::fs::create_dir_all(dir.join(sub)).expect("mkdir");
        for entry in std::fs::read_dir(&from).expect("read dir") {
            let path = entry.expect("entry").path();
            if path.is_file() {
                let to = dir.join(sub).join(path.file_name().expect("name"));
                std::fs::copy(&path, to).expect("copy");
            }
        }
    }
    dir
}

/// The `dev` environment of the example, pointed at the test servers.
fn env_vars(dir: &Path) -> BTreeMap<String, Value> {
    let src = std::fs::read_to_string(dir.join("env/dev.yaml")).expect("env file");
    let mut vars = smeltd_spec::env_file::parse_env_file(&src).expect("env file parses");
    let (pg_host, pg_port) = testdb::address();
    let (mail_host, smtp, _) = mailpit();
    vars.insert("PG_HOST".into(), json!(pg_host));
    vars.insert("PG_PORT".into(), json!(pg_port));
    vars.insert("SMTP_HOST".into(), json!(mail_host));
    vars.insert("SMTP_PORT".into(), json!(smtp));
    vars
}

/// Runs the nightly workflow of `dir` with `password` as the warehouse
/// secret.
async fn nightly(dir: &Path, password: &str) -> RunReport {
    let src = std::fs::read_to_string(dir.join("nightly.workflow.yaml")).expect("workflow");
    let def = Definition::parse(&src).expect("workflow parses");
    let secrets = Secrets::new(
        [("SMELTD_SECRET_WAREHOUSE_PG".to_owned(), password.to_owned())],
        None,
    );
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_project_dir(dir)
        .with_definition_dir(dir)
        .with_env("dev", env_vars(dir))
        .with_secrets(secrets);
    run_with(&Registry::builtin(), &def, &ctx, &CancellationToken::new())
        .await
        .expect("run")
}

/// Status of step `id` in `r`.
fn status(r: &RunReport, id: &str) -> StepStatus {
    r.steps
        .iter()
        .find(|s| s.id == id)
        .unwrap_or_else(|| panic!("no step {id}"))
        .status
}

/// Subjects of the Mailpit messages whose subject holds `run_id`.
fn mailed(run_id: &str) -> Vec<String> {
    let (host, _, api) = mailpit();
    let text = ureq::get(&format!(
        "http://{host}:{api}/api/v1/search?query=subject:%22{run_id}%22"
    ))
    .call()
    .expect("mailpit API")
    .body_mut()
    .read_to_string()
    .expect("body");
    let found: Value = serde_json::from_str(&text).expect("json");
    found["messages"]
        .as_array()
        .expect("messages")
        .iter()
        .map(|m| m["Subject"].as_str().expect("subject").to_owned())
        .collect()
}

/// The nightly workflow loads every good order line (the empty one is
/// skipped, the unreadable one goes to the error link), writes the daily
/// Excel report, and sends no mail; with a wrong password it stops at the
/// connection check, mails the team, and fails.
#[tokio::test]
async fn shop_nightly_loads_reports_and_alerts() {
    let dir = copy_of_shop();
    let r = nightly(&dir, testdb::password()).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.steps);
    assert_eq!(status(&r, "alert"), StepStatus::Skipped);
    let rows = testdb::texts("SELECT id || ':' || qty FROM shop_orders ORDER BY id").await;
    assert_eq!(rows, ["1:3", "2:1", "4:5", "5:2", "7:4", "8:1"]);
    let reports: Vec<_> = std::fs::read_dir(dir.join("out"))
        .expect("out folder")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(reports.len(), 1, "{reports:?}");
    assert!(reports[0].starts_with("daily-") && reports[0].ends_with(".xlsx"));
    assert!(mailed(&r.run_id).is_empty());

    let r = nightly(&dir, "not-the-password").await;
    assert_eq!(r.status, RunStatus::Failed);
    assert_eq!(status(&r, "reachable"), StepStatus::Failed);
    assert_eq!(status(&r, "load"), StepStatus::Skipped);
    assert_eq!(status(&r, "alert"), StepStatus::Succeeded);
    assert_eq!(
        mailed(&r.run_id),
        [format!("Nightly shop load failed (run {})", r.run_id)]
    );
    let _ = std::fs::remove_dir_all(&dir);
}
