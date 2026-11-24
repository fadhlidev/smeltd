//! Runs that start: by path or inline, with values, environments and
//! secrets; answering before the run ends; stopping on shutdown.

use axum::http::{Method, StatusCode};
use serde_json::{Value, json};
use smeltd_engine::RunStatus;
use smeltd_engine::secrets::StoreLocation;

use super::{Server, exists, inline, issues, pipeline, quiet_pipeline};
use crate::runs::RunState;

/// A pipeline given inline runs to the end; the 202 names it.
#[tokio::test]
async fn runs_inline_definition() {
    let s = Server::new("runs-inline");
    let (status, body) = s.start(&inline(&pipeline("3"))).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["status"], "running");
    assert_eq!(
        (&body["name"], &body["kind"]),
        (&json!("p"), &json!("pipeline"))
    );
    assert!(
        body["started_at"]
            .as_str()
            .is_some_and(|t| t.ends_with('Z'))
    );
    let id = body["run_id"].as_str().expect("id");
    let report = s.report(id).await;
    assert_eq!(report.status, RunStatus::Succeeded);
    assert_eq!(report.run_id, id);
    assert_eq!(report.steps[1].records_in, 3);
}

/// A project file runs by path; its relative file names start at its folder.
#[tokio::test]
async fn runs_project_file() {
    let s = Server::new("runs-path");
    s.write(
        "flows/a.pipeline.yaml",
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: a\nnodes:\n  - { id: g, type: generate_records, limit: 2 }\n  - { id: o, type: text_file_output, file: out.csv }\nlinks: [{ from: g, to: o }]\n",
    );
    let r = s.run(&json!({ "path": "flows/a.pipeline.yaml" })).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert!(exists(&s.dir, "flows/out.csv"));
}

/// A draft of a project file (`path` plus `definition`) runs the draft, not
/// the file, from the file's folder; the run is recorded under the path.
#[tokio::test]
async fn runs_a_draft_of_a_file() {
    let s = Server::new("runs-draft");
    let draft = "apiVersion: smeltd/v1\nkind: Pipeline\nname: d\nnodes:\n  - { id: g, type: generate_records, limit: 2 }\n  - { id: o, type: text_file_output, file: out.csv }\nlinks: [{ from: g, to: o }]\n";
    let body = json!({ "path": "flows/new.pipeline.yaml", "definition": draft });
    let (status, started) = s.start(&body).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{started}");
    let id = started["run_id"].as_str().expect("id");
    assert_eq!(s.report(id).await.status, RunStatus::Succeeded);
    assert!(exists(&s.dir, "flows/out.csv"));
    let (_, detail) = s
        .call(Method::GET, &format!("/api/v1/runs/{id}"), &Value::Null)
        .await;
    assert_eq!(detail["path"], "flows/new.pipeline.yaml", "{detail}");
}

/// Inline definitions see the project folder as `${project.dir}` and as the
/// start of relative file names.
#[tokio::test]
async fn inline_runs_in_the_project() {
    let s = Server::new("runs-project");
    let doc = "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - { id: g, type: generate_records, limit: 1, fields: [{ name: d, type: string, value: '${project.dir}' }] }\n  - { id: o, type: text_file_output, file: out.csv }\nlinks: [{ from: g, to: o }]\n";
    let r = s.run(&inline(doc)).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    let out = std::fs::read_to_string(s.dir.join("out.csv")).expect("out");
    assert!(out.contains(&s.dir.display().to_string()), "{out}");
}

/// `params` fill `${NAME}` (strings and JSON numbers alike); a missing
/// required one is a 422 at its line and starts nothing.
#[tokio::test]
async fn params_fill_values() {
    let s = Server::new("runs-params");
    let doc = pipeline("'${N}'").replace(
        "nodes:",
        "params:\n  N: { type: integer, required: true }\nnodes:",
    );
    for n in [json!("5"), json!(5)] {
        let r = s
            .run(&json!({ "definition": doc, "params": { "N": n } }))
            .await;
        assert_eq!(r.steps[1].records_in, 5);
    }
    let (status, body) = s.start(&inline(&doc)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let issue = &issues(&body)[0];
    assert_eq!(issue["location"]["path"], "params.N", "{body}");
    assert!(issue["location"]["line"].is_u64(), "{body}");
}

/// `env` reads `env/<NAME>.yaml` of the project.
#[tokio::test]
async fn uses_environment() {
    let s = Server::new("runs-env");
    s.write("env/dev.yaml", "ROWS: 4\n");
    let body = json!({ "definition": pipeline("'${ROWS}'"), "env": "dev" });
    let r = s.run(&body).await;
    assert_eq!(r.steps[1].records_in, 4, "{r:?}");
}

/// `${secret:NAME}` reads the server's store; values never reach the
/// response, and a broken store is a 500 naming the file only.
#[tokio::test]
async fn reads_secrets() {
    let dir = crate::test_util::temp_dir("runs-secrets-store");
    let at = StoreLocation {
        file: dir.join("s.json"),
        key_file: dir.join("k"),
        key: None,
    };
    let mut store = at.open(true).expect("store");
    store.set("PW", "topsecret").expect("set");
    store.save().expect("save");
    let s = Server::with_store("runs-secrets", at.clone());
    let (status, body) = s.start(&inline(&pipeline("'${secret:PW}'"))).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(body.to_string().contains("***"), "{body}");
    assert!(!body.to_string().contains("topsecret"), "{body}");
    let broken = StoreLocation {
        key: Some("bad".into()),
        ..at
    };
    let s = Server::with_store("runs-secrets-broken", broken);
    let (status, body) = s.start(&inline(&pipeline("1"))).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(body["error"]["code"], "secret_store");
    let msg = body["error"]["message"].as_str().expect("msg");
    assert!(msg.contains("s.json") && !msg.contains("bad"), "{body}");
}

/// The request answers while the run still goes; stopping the server
/// cancels it and waits until it stopped.
#[tokio::test]
async fn answers_before_the_run_ends() {
    let s = Server::new("runs-async");
    let (status, body) = s.start(&inline(&quiet_pipeline("10000000000000"))).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let run = s
        .runs
        .get(body["run_id"].as_str().expect("id"))
        .expect("run");
    assert!(matches!(run.current(), RunState::Running));
    s.runs.stop_all().await;
    let RunState::Done(o) = run.current() else {
        panic!("stopped runs have a report");
    };
    assert_eq!(
        o.report.as_ref().expect("report").status,
        RunStatus::Cancelled
    );
}

/// A request `timeout` stops the run like a cancel and reports
/// `timed_out`; the run keeps it. Zero is a 400, junk a 422.
#[tokio::test]
async fn request_timeout_stops_the_run() {
    let s = Server::new("runs-timeout");
    let mut body = inline(&quiet_pipeline("10000000000000"));
    body["timeout"] = json!("100ms");
    let (status, b) = s.start(&body).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{b}");
    let id = b["run_id"].as_str().expect("id").to_owned();
    assert_eq!(s.report(&id).await.status, RunStatus::TimedOut);
    let (_, d) = s
        .call(Method::GET, &format!("/api/v1/runs/{id}"), &Value::Null)
        .await;
    assert_eq!(
        (&d["status"], &d["timeout"]),
        (&json!("timed_out"), &json!("100ms")),
        "{d}"
    );
    body["timeout"] = json!(0);
    let (status, b) = s.start(&body).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{b}");
    assert_eq!(b["error"]["code"], "invalid_request");
    body["timeout"] = json!("soon");
    assert_eq!(s.start(&body).await.0, StatusCode::UNPROCESSABLE_ENTITY);
}

/// Workflows run too.
#[tokio::test]
async fn runs_workflows() {
    let s = Server::new("runs-workflow");
    let doc = "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks:\n  - { id: s, type: start }\n  - { id: d, type: dummy }\nedges: [{ from: s, to: d }]\n";
    let r = s.run(&inline(doc)).await;
    assert_eq!((r.kind, r.status), ("workflow", RunStatus::Succeeded));
}
