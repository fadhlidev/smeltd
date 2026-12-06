//! Full YAML workflow end-to-end tests covering all Phase-3 (P2) workflow tasks
//! through `Registry::builtin().load(yaml)` + `run_with(...)`, including real
//! external services via `testcontainers` (Snowflake/fakesnow, SFTP, FTP,
//! Mailpit SMTP+POP3).

use std::path::{Path, PathBuf};

use crate::nodes::testservers::LiteFile;
use crate::{CancellationToken, Registry, RunContext, RunReport, RunStatus, run_with};

/// Fresh per-test project folder with `connections/` and `storages/`.
fn folder(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "smeltd-p3-wf-{tag}-{}-{}",
        std::process::id(),
        uuid::Uuid::now_v7().simple()
    ));
    std::fs::create_dir_all(dir.join("connections")).expect("mkdir connections");
    std::fs::create_dir_all(dir.join("storages")).expect("mkdir storages");
    dir
}

/// Parses and executes a YAML workflow against `project_dir`.
async fn run_yaml(project_dir: &Path, yaml: &str) -> RunReport {
    let reg = Registry::builtin();
    let loaded = reg.load(yaml).expect("load yaml workflow");
    let ctx = RunContext::new().with_project_dir(project_dir);
    run_with(&reg, &loaded, &ctx, &CancellationToken::new())
        .await
        .expect("run yaml workflow")
}

/// End-to-end YAML workflow exercising all 14 local file management tasks,
/// folder/metrics conditions, and the `javascript` task.
#[tokio::test]
async fn local_file_condition_and_js_workflow_e2e() {
    let dir = folder("local_wf");
    let yaml = r#"
apiVersion: smeltd/v1
kind: Workflow
name: p3_local_file_wf
tasks:
  - id: start
    type: start
  - id: mk_work
    type: create_a_folder
    folder: work
  - id: chk_empty
    type: check_if_a_folder_is_empty
    folder: work
  - id: touch
    type: create_file
    file: work/hello.txt
  - id: write
    type: write_to_file
    file: work/hello.txt
    content: "smeltd-phase3"
  - id: wait_f
    type: wait_for_file
    file: work/hello.txt
    max_timeout_ms: 2000
  - id: copy
    type: copy_files
    source: work/hello.txt
    destination: copied/hello.txt
  - id: mv
    type: move_files
    source: copied/hello.txt
    destination: moved/hello.txt
  - id: add_res
    type: add_filenames_to_result
    paths: [moved]
  - id: metrics
    type: evaluate_files_metrics
    paths: [moved]
    metric: count
    op: eq
    value: 1
  - id: pack
    type: zip_file
    source: moved
    target_file: archive.zip
  - id: unpack
    type: unzip_file
    source_file: archive.zip
    target_folder: extracted
  - id: proc_res
    type: process_result_filenames
    action: copy
    destination: processed
  - id: js_check
    type: javascript
    script: "files.length >= 1"
  - id: rm_one
    type: delete_file
    file: archive.zip
  - id: rm_many
    type: delete_files
    paths: [work]
  - id: rm_dirs
    type: delete_folders
    folders: [work, copied, moved, extracted, processed]
  - id: done
    type: success
edges:
  - { from: start, to: mk_work }
  - { from: mk_work, to: chk_empty }
  - { from: chk_empty, to: touch }
  - { from: touch, to: write }
  - { from: write, to: wait_f }
  - { from: wait_f, to: copy }
  - { from: copy, to: mv }
  - { from: mv, to: add_res }
  - { from: add_res, to: metrics }
  - { from: metrics, to: pack }
  - { from: pack, to: unpack }
  - { from: unpack, to: proc_res }
  - { from: proc_res, to: js_check }
  - { from: js_check, to: rm_one }
  - { from: rm_one, to: rm_many }
  - { from: rm_many, to: rm_dirs }
  - { from: rm_dirs, to: done }
"#;
    let r = run_yaml(&dir, yaml).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert!(!dir.join("work").exists());
    assert!(!dir.join("archive.zip").exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// End-to-end YAML workflow exercising `encrypt_files_with_pgp` and
/// `decrypt_files_with_pgp` using symmetric GnuPG encryption when `gpg` is installed.
#[tokio::test]
async fn pgp_encrypt_decrypt_workflow_e2e() {
    if std::process::Command::new("gpg")
        .arg("--version")
        .output()
        .is_err()
    {
        return;
    }
    let dir = folder("pgp_wf");
    std::fs::write(dir.join("secret.txt"), "top-secret-payload").expect("write");

    let yaml = r#"
apiVersion: smeltd/v1
kind: Workflow
name: p3_pgp_wf
tasks:
  - id: start
    type: start
  - id: enc
    type: encrypt_files_with_pgp
    source: secret.txt
    destination: secret.txt.asc
    passphrase: "test-passphrase-only"
    ascii_armor: true
  - id: dec
    type: decrypt_files_with_pgp
    source: secret.txt.asc
    destination: restored.txt
    passphrase: "test-passphrase-only"
  - id: done
    type: success
edges:
  - { from: start, to: enc }
  - { from: enc, to: dec }
  - { from: dec, to: done }
"#;
    let r = run_yaml(&dir, yaml).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(
        std::fs::read_to_string(dir.join("restored.txt")).expect("read restored"),
        "top-secret-payload"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// End-to-end YAML workflow exercising `columns_exist_in_a_table`, `wait_for_sql`,
/// `truncate_tables`, `ping_a_host`, `check_webservice_availability`, and `http`.
#[tokio::test]
async fn db_and_network_workflow_e2e() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let dir = folder("db_net_wf");
    let lite = LiteFile::new(
        "p3_wf_db",
        "dwh",
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, total INTEGER);
         INSERT INTO orders VALUES (1, 100), (2, 200);",
    )
    .await;
    std::fs::write(
        dir.join("connections/dwh.yaml"),
        lite.server.connection.to_string(),
    )
    .expect("write conn");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let srv = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let _ = sock.read(&mut buf).await;
                let body = "downloaded-from-http";
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });

    let yaml = format!(
        r#"
apiVersion: smeltd/v1
kind: Workflow
name: p3_db_net_wf
tasks:
  - id: start
    type: start
  - id: cols
    type: columns_exist_in_a_table
    connection: dwh
    table: orders
    columns: [id, total]
  - id: wait_q
    type: wait_for_sql
    connection: dwh
    sql: "SELECT COUNT(*) FROM orders"
    op: ge
    value: 2
    max_timeout_ms: 3000
  - id: trunc
    type: truncate_tables
    connection: dwh
    tables: [orders]
  - id: ping
    type: ping_a_host
    host: 127.0.0.1
    port: {port}
    timeout_ms: 2000
  - id: ws
    type: check_webservice_availability
    url: "http://{addr}/health"
    timeout_ms: 2000
  - id: dl
    type: http
    url: "http://{addr}/file.txt"
    target_file: fetched.txt
  - id: done
    type: success
edges:
  - {{ from: start, to: cols }}
  - {{ from: cols, to: wait_q }}
  - {{ from: wait_q, to: trunc }}
  - {{ from: trunc, to: ping }}
  - {{ from: ping, to: ws }}
  - {{ from: ws, to: dl }}
  - {{ from: dl, to: done }}
"#,
        port = addr.port()
    );
    let r = run_yaml(&dir, &yaml).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(
        std::fs::read_to_string(dir.join("fetched.txt")).expect("read fetched"),
        "downloaded-from-http"
    );
    assert_eq!(
        crate::nodes::testservers::texts(&lite.server, "SELECT CAST(COUNT(*) AS TEXT) FROM orders")
            .await,
        vec!["0"]
    );
    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

/// End-to-end YAML workflow exercising `bulk_load_into_snowflake` against fakesnow.
#[tokio::test]
async fn snowflake_bulk_load_workflow_e2e() {
    let sf = crate::nodes::testservers::snowflake();
    crate::nodes::testservers::setup(
        sf,
        "DROP TABLE IF EXISTS e2e_p3_sf_load;
         CREATE TABLE e2e_p3_sf_load (id INT, label VARCHAR);",
    )
    .await;
    let dir = folder("sf_wf");
    std::fs::write(dir.join("connections/sf.yaml"), sf.connection.to_string()).expect("sf conn");
    let csv = dir.join("stage.csv");
    std::fs::write(&csv, "1,alpha\n2,beta\n").expect("write csv");

    let yaml = format!(
        r#"
apiVersion: smeltd/v1
kind: Workflow
name: p3_sf_bulk_wf
tasks:
  - id: start
    type: start
  - id: load
    type: bulk_load_into_snowflake
    connection: sf
    table: e2e_p3_sf_load
    stage: "file://{}"
    file_format: "TYPE = CSV"
  - id: done
    type: success
edges:
  - {{ from: start, to: load }}
  - {{ from: load, to: done }}
"#,
        csv.display()
    );
    let r = run_yaml(&dir, &yaml).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let _ = std::fs::remove_dir_all(&dir);
}

/// End-to-end YAML workflow exercising `put_a_file_with_sftp` and
/// `get_a_file_with_sftp` against the SFTP testcontainer.
#[tokio::test]
async fn sftp_transfer_workflow_e2e() {
    let (host, port) = crate::nodes::testservers::sftp();
    let (user, password, remote_dir) = crate::nodes::testservers::SFTP_LOGIN;
    let host_key = include_str!("../vfs/testdata/sftp_host_key.pub").trim();
    let dir = folder("sftp_wf");
    std::fs::write(
        dir.join("storages/sftp_srv.yaml"),
        format!("type: sftp\nuser: {user}\npassword: {password}\nhost_key: \"{host_key}\"\n"),
    )
    .expect("write sftp storage");
    let tag = uuid::Uuid::now_v7().simple();
    let up_name = format!("p3_{tag}.txt");
    std::fs::write(dir.join(&up_name), "sftp-roundtrip-ok").expect("write up");

    let yaml = format!(
        r#"
apiVersion: smeltd/v1
kind: Workflow
name: p3_sftp_wf
tasks:
  - id: start
    type: start
  - id: put
    type: put_a_file_with_sftp
    host: "{host}"
    port: {port}
    remote_path: "/{remote_dir}"
    storage: sftp_srv
    local_path: "{up_name}"
  - id: get
    type: get_a_file_with_sftp
    host: "{host}"
    port: {port}
    remote_path: "/{remote_dir}/{up_name}"
    storage: sftp_srv
    local_path: down.txt
  - id: done
    type: success
edges:
  - {{ from: start, to: put }}
  - {{ from: put, to: get }}
  - {{ from: get, to: done }}
"#
    );
    let r = run_yaml(&dir, &yaml).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(
        std::fs::read_to_string(dir.join("down.txt")).expect("read down"),
        "sftp-roundtrip-ok"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// End-to-end YAML workflow exercising `put_a_file_with_ftp` and
/// `get_a_file_with_ftp` against the FTP testcontainer.
#[tokio::test]
async fn ftp_transfer_workflow_e2e() {
    let (host, port) = crate::nodes::testservers::ftp();
    let (user, password) = crate::nodes::testservers::FTP_LOGIN;
    let dir = folder("ftp_wf");
    std::fs::write(
        dir.join("storages/ftp_srv.yaml"),
        format!("type: ftp\nuser: {user}\npassword: {password}\n"),
    )
    .expect("write ftp storage");
    let tag = uuid::Uuid::now_v7().simple();
    let up_name = format!("p3_{tag}.txt");
    std::fs::write(dir.join(&up_name), "ftp-roundtrip-ok").expect("write up");

    let yaml = format!(
        r#"
apiVersion: smeltd/v1
kind: Workflow
name: p3_ftp_wf
tasks:
  - id: start
    type: start
  - id: put
    type: put_a_file_with_ftp
    host: "{host}"
    port: {port}
    remote_path: "/ftp/smeltd"
    storage: ftp_srv
    local_path: "{up_name}"
  - id: get
    type: get_a_file_with_ftp
    host: "{host}"
    port: {port}
    remote_path: "/ftp/smeltd/{up_name}"
    storage: ftp_srv
    local_path: down.txt
  - id: done
    type: success
edges:
  - {{ from: start, to: put }}
  - {{ from: put, to: get }}
  - {{ from: get, to: done }}
"#
    );
    let r = run_yaml(&dir, &yaml).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(
        std::fs::read_to_string(dir.join("down.txt")).expect("read down"),
        "ftp-roundtrip-ok"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// End-to-end YAML workflow sending an email with `mail` and fetching it via
/// `get_mails_pop3_imap` over POP3 against Mailpit.
#[tokio::test]
async fn mail_pop3_workflow_e2e() {
    let (host, smtp_port, pop3_port) = crate::nodes::testservers::mailpit_pop3();
    let dir = folder("mail_pop3_wf");

    let yaml = format!(
        r#"
apiVersion: smeltd/v1
kind: Workflow
name: p3_mail_pop3_wf
tasks:
  - id: start
    type: start
  - id: send
    type: mail
    server:
      host: "{host}"
      port: {smtp_port}
      security: none
      user: smeltd
      password: test-only-password
    from: sender@example.com
    to: [inbox@example.com]
    subject: "Smeltd Phase-3 POP3 E2E"
    body: "Hello from smeltd workflow"
  - id: fetch
    type: get_mails_pop3_imap
    protocol: pop3
    host: "{host}"
    port: {pop3_port}
    username: smeltd
    password: test-only-password
    target_folder: inbox_eml
    delete_after_fetch: true
  - id: done
    type: success
edges:
  - {{ from: start, to: send }}
  - {{ from: send, to: fetch }}
  - {{ from: fetch, to: done }}
"#
    );
    let r = run_yaml(&dir, &yaml).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let emls: Vec<_> = std::fs::read_dir(dir.join("inbox_eml"))
        .expect("read inbox_eml")
        .filter_map(Result::ok)
        .collect();
    assert!(!emls.is_empty(), "expected at least one downloaded .eml");
    let raw = std::fs::read_to_string(emls[0].path()).expect("read eml");
    assert!(raw.contains("Smeltd Phase-3 POP3 E2E"), "{raw}");
    let _ = std::fs::remove_dir_all(&dir);
}
