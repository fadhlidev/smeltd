//! Runs the bundled shop example (`examples/shop/`) end to end against the
//! test Postgres, Mailpit and RustFS servers: the nightly workflow loads the
//! CSV, writes the Excel report, and mails the team when a step fails; the
//! archive pipeline copies the CSV to the S3 bucket.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};
use smeltd_spec::Definition;
use tokio_util::sync::CancellationToken;

use crate::nodes::postgres::testdb;
use crate::nodes::testservers::{RUSTFS_LOGIN, mailpit, rustfs};
use crate::secrets::Secrets;
use crate::{Registry, RunContext, RunReport, RunStatus, StepStatus, run_with};

/// The bundled shop example folder.
fn shop() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/shop")
}

/// A fresh copy of the shop example in the temp folder, so the run's
/// `out/` report lands there and not in the source tree. `tag` keeps the
/// copies of tests running at once apart.
fn copy_of_shop(tag: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("smeltd-example-shop-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    for sub in ["", "connections", "data", "env", "storages"] {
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
    let (s3_host, s3_port) = rustfs();
    vars.insert(
        "S3_ENDPOINT".into(),
        json!(format!("http://{s3_host}:{s3_port}")),
    );
    vars
}

/// Runs the nightly workflow of `dir` with `password` as the warehouse
/// secret.
async fn nightly(dir: &Path, password: &str) -> RunReport {
    run_file(dir, "nightly.workflow.yaml", password).await
}

/// Runs definition `file` of `dir` in the `dev` environment, with
/// `password` as the warehouse secret and the test login as the lake's.
async fn run_file(dir: &Path, file: &str, password: &str) -> RunReport {
    let src = std::fs::read_to_string(dir.join(file)).expect("definition");
    let def = Definition::parse(&src).expect("definition parses");
    let secrets = Secrets::new(
        [
            ("SMELTD_SECRET_WAREHOUSE_PG".to_owned(), password.to_owned()),
            (
                "SMELTD_SECRET_LAKE_S3".to_owned(),
                RUSTFS_LOGIN.1.to_owned(),
            ),
        ],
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
    let dir = copy_of_shop("nightly");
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

/// The archive pipeline copies every order line, the unreadable one too,
/// to the bucket; reading the copy back gives the same lines.
#[tokio::test]
async fn shop_orders_reach_the_lake() {
    let dir = copy_of_shop("lake");
    let r = run_file(&dir, "orders_to_lake.pipeline.yaml", "").await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    std::fs::write(
        dir.join("back.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: back\nnodes:\n\
         - { id: in, type: text_file_input, file: \"s3://smeltd/orders/orders.csv\", storage: lake, \
             header: true, fields: [{ name: id }, { name: day }, { name: customer }, { name: qty }, { name: price }] }\n\
         - { id: end, type: dummy }\nlinks: [{ from: in, to: end }]\n",
    )
    .expect("write");
    let r = run_file(&dir, "back.pipeline.yaml", "").await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(r.steps[0].records_out, 8);
    let _ = std::fs::remove_dir_all(&dir);
}
