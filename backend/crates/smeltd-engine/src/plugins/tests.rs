//! Unit and E2E tests for the `wasmtime` WASM plugin runtime, `wasm_node`, and `wasm_task`.

use std::path::PathBuf;

use tokio_util::sync::CancellationToken;

use crate::report::RunStatus;
use crate::{Registry, RunContext};

use super::{LoadedPlugin, PluginKind, PluginManifest, WasmSandboxLimits};

/// A minimal WAT plugin module implementing the Core WASM ABI:
/// - `alloc(len)`: bump allocator starting at offset 1024
/// - `transform(rec_ptr, rec_len, _cfg_ptr, _cfg_len)`: returns the input JSON unchanged
/// - `execute(_cfg_ptr, _cfg_len, _ctx_ptr, _ctx_len)`: returns `{"ok":true}`
const ECHO_NODE_AND_TASK_WAT: &str = r#"
(module
  (memory (export "memory") 1)
  (global $bump (mut i32) (i32.const 1024))
  (data (i32.const 0) "{\"ok\":true}")

  (func (export "alloc") (param $len i32) (result i32)
    (local $ptr i32)
    (local.set $ptr (global.get $bump))
    (global.set $bump (i32.add (global.get $bump) (local.get $len)))
    (local.get $ptr)
  )

  (func (export "transform")
    (param $rec_ptr i32) (param $rec_len i32)
    (param $cfg_ptr i32) (param $cfg_len i32)
    (result i64)
    (i64.or
      (i64.shl (i64.extend_i32_u (local.get $rec_ptr)) (i64.const 32))
      (i64.extend_i32_u (local.get $rec_len))
    )
  )

  (func (export "execute")
    (param $cfg_ptr i32) (param $cfg_len i32)
    (param $ctx_ptr i32) (param $ctx_len i32)
    (result i64)
    ;; offset 0, len 11 -> "{\"ok\":true}"
    (i64.const 11)
  )
)
"#;

/// A WAT module with an infinite loop to verify fuel-limit sandboxing.
const INFINITE_LOOP_WAT: &str = r#"
(module
  (memory (export "memory") 1)
  (func (export "alloc") (param i32) (result i32) (i32.const 0))
  (func (export "transform") (param i32 i32 i32 i32) (result i64)
    (loop $l (br $l))
    (i64.const 0)
  )
)
"#;

/// A WAT module that returns a negative error code from `execute`.
const FAILING_TASK_WAT: &str = r#"
(module
  (memory (export "memory") 1)
  (func (export "alloc") (param i32) (result i32) (i32.const 0))
  (func (export "execute") (param i32 i32 i32 i32) (result i64)
    (i64.const -42)
  )
)
"#;

/// Creates a fresh temp folder for one plugin test.
fn folder(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("smeltd-wasm-{name}-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).expect("create dir");
    dir
}

#[test]
fn plugin_manifest_round_trips() {
    let m = PluginManifest {
        id: "acme-mask".to_string(),
        name: "Acme Mask".to_string(),
        version: "1.0.0".to_string(),
        kind: PluginKind::Node,
        wasm: "mask.wasm".to_string(),
        description: "Masks PII fields".to_string(),
        sha256: Some("abc123".to_string()),
        config_schema: None,
    };
    let json = serde_json::to_string(&m).expect("serialize");
    let back: PluginManifest = serde_json::from_str(&json).expect("deserialize");
    assert_eq!(back, m);
}

#[test]
fn fuel_limit_traps_infinite_loop_safely() {
    let plugin = LoadedPlugin::from_bytes(INFINITE_LOOP_WAT.as_bytes()).expect("compile");
    let limits = WasmSandboxLimits {
        max_fuel: 10_000,
        max_memory_bytes: 1024 * 1024,
    };
    let err = plugin
        .run_node_transform("{\"a\":1}", "{}", limits)
        .expect_err("infinite loop must trap on fuel exhaustion");
    assert!(err.contains("trap") || err.contains("fuel"), "{err}");
}

#[tokio::test]
async fn wasm_node_and_wasm_task_pipeline_and_workflow_e2e() {
    let dir = folder("e2e");
    std::fs::write(dir.join("echo.wat"), ECHO_NODE_AND_TASK_WAT).expect("write echo.wat");
    std::fs::write(dir.join("fail.wat"), FAILING_TASK_WAT).expect("write fail.wat");

    let reg = Registry::builtin();
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_project_dir(&dir)
        .with_definition_dir(&dir);

    // 1. Pipeline E2E: data_grid -> wasm_node -> text_file_output
    let pipe_yaml = r#"
apiVersion: smeltd/v1
kind: Pipeline
name: wasm_node_e2e
nodes:
  - id: src
    type: data_grid
    fields:
      - { name: id, type: integer }
      - { name: city }
    rows:
      - [1, "Jakarta"]
      - [2, "Surabaya"]
  - id: plugin
    type: wasm_node
    wasm: echo.wat
    config: { mode: "pass" }
  - id: out
    type: text_file_output
    file: out.csv
links:
  - { from: src, to: plugin }
  - { from: plugin, to: out }
"#;
    let p_rep = crate::run_with(
        &reg,
        &reg.load(pipe_yaml).expect("parse pipe"),
        &ctx,
        &CancellationToken::new(),
    )
    .await
    .expect("run pipe");
    assert_eq!(
        p_rep.status,
        RunStatus::Succeeded,
        "{:?}",
        p_rep.first_error()
    );
    let csv = std::fs::read_to_string(dir.join("out.csv")).expect("read out.csv");
    assert!(csv.contains("Jakarta") && csv.contains("Surabaya"), "{csv}");

    // 2. Workflow E2E: start -> wasm_task (succeeds)
    let wf_ok_yaml = r#"
apiVersion: smeltd/v1
kind: Workflow
name: wasm_task_ok_e2e
tasks:
  - { id: s, type: start }
  - { id: w, type: wasm_task, wasm: echo.wat, config: { check: true } }
edges:
  - { from: s, to: w, when: on_success }
"#;
    let w_rep = crate::run_with(
        &reg,
        &reg.load(wf_ok_yaml).expect("parse wf ok"),
        &ctx,
        &CancellationToken::new(),
    )
    .await
    .expect("run wf ok");
    assert_eq!(
        w_rep.status,
        RunStatus::Succeeded,
        "{:?}",
        w_rep.first_error()
    );

    // 3. Workflow E2E: failing wasm_task reports Failed cleanly
    let wf_fail_yaml = r#"
apiVersion: smeltd/v1
kind: Workflow
name: wasm_task_fail_e2e
tasks:
  - { id: s, type: start }
  - { id: w, type: wasm_task, wasm: fail.wat }
edges:
  - { from: s, to: w, when: on_success }
"#;
    let f_rep = crate::run_with(
        &reg,
        &reg.load(wf_fail_yaml).expect("parse wf fail"),
        &ctx,
        &CancellationToken::new(),
    )
    .await
    .expect("run wf fail");
    assert_eq!(f_rep.status, RunStatus::Failed);

    let _ = std::fs::remove_dir_all(&dir);
}
