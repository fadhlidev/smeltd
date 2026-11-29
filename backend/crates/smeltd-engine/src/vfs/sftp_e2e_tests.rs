//! End-to-end runs against the SFTP test server: file nodes and tasks
//! writing, appending, finding and reading files over SSH, logged in with
//! a password or a key, and refusing servers whose key isn't trusted.

use std::path::{Path, PathBuf};

use tokio_util::sync::CancellationToken;

use crate::nodes::testservers::{SFTP_LOGIN, sftp};
use crate::report::{RunReport, RunStatus};
use crate::{Registry, RunContext};

/// Fingerprint of the test server's host key.
const HOST_PRINT: &str = "SHA256:B+Cm37xF7Ym/ZOGrMhKr3VowqqMwHLG4teaZrFu4O5Y";

/// A project folder `tag` with storage `box` holding `login` (YAML lines
/// after `type` and `user`); secret `BOX` is the test password.
fn project(tag: &str, login: &str) -> (PathBuf, RunContext) {
    let dir = std::env::temp_dir().join(format!("smeltd-sftp-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("storages")).expect("mkdir");
    std::fs::write(
        dir.join("storages/box.yaml"),
        format!("type: sftp\nuser: {}\n{login}", SFTP_LOGIN.0),
    )
    .expect("write");
    let secrets = crate::secrets::Secrets::new(
        [("SMELTD_SECRET_BOX".to_owned(), SFTP_LOGIN.1.to_owned())],
        None,
    );
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_project_dir(&dir)
        .with_secrets(secrets);
    (dir, ctx)
}

/// The password login, trusting the server by fingerprint.
fn password() -> String {
    format!("password: ${{secret:BOX}}\nhost_key: \"{HOST_PRINT}\"\n")
}

/// `sftp://` name of `path` in the user's writable folder on the server.
fn at(path: &str) -> String {
    let (host, port) = sftp();
    format!("sftp://{host}:{port}/{}/{path}", SFTP_LOGIN.2)
}

/// Runs definition `src` (a whole YAML file) with `ctx`.
async fn run(ctx: &RunContext, src: &str) -> RunReport {
    let registry = Registry::builtin();
    let def = registry.load(src).expect("valid fixture");
    crate::run_with(&registry, &def, ctx, &CancellationToken::new())
        .await
        .expect("run")
}

/// A pipeline writing grid rows `rows` to `file` (appending when `append`).
fn writer(file: &str, rows: &str, append: bool) -> String {
    format!(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: w\nnodes:\n\
         - {{ id: grid, type: data_grid, fields: [{{ name: k, type: integer }}], rows: {rows} }}\n\
         - {{ id: out, type: text_file_output, file: \"{file}\", storage: box, \
              header: false, append: {append} }}\n\
         links: [{{ from: grid, to: out }}]\n"
    )
}

/// A pipeline reading the integers of `file` and summing them.
fn reader(file: &str) -> String {
    format!(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: r\nnodes:\n\
         - {{ id: in, type: text_file_input, file: \"{file}\", storage: box, header: false, \
              fields: [{{ name: k, type: integer }}] }}\n\
         - {{ id: sum, type: group_by, aggregates: [{{ name: total, op: sum, field: k }}] }}\n\
         - {{ id: ok, type: filter_records, condition: {{ field: total, op: eq, value: 10 }} }}\n\
         - {{ id: end, type: dummy }}\n\
         links: [{{ from: in, to: sum }}, {{ from: sum, to: ok }}, \
                 {{ from: ok, to: end, port: \"true\" }}]\n"
    )
}

/// Files written over SFTP (into new folders) come back through a
/// pattern, an appended file keeps both writes, and `files_exist` finds
/// them.
#[tokio::test]
async fn writes_finds_and_reads_sftp_files() {
    let (_dir, ctx) = project("rw", &password());
    let base = format!("e2e-{}/deep", std::process::id());
    for (name, rows) in [
        ("a.csv", "[[1], [2]]"),
        ("b.csv", "[[3]]"),
        ("c.txt", "[[9]]"),
    ] {
        let r = run(&ctx, &writer(&at(&format!("{base}/{name}")), rows, false)).await;
        assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    }
    let r = run(&ctx, &writer(&at(&format!("{base}/b.csv")), "[[4]]", true)).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());

    let r = run(&ctx, &reader(&at(&format!("{base}/*.csv")))).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(r.steps[0].records_out, 4, "{:?}", r.steps);
    assert_eq!(r.steps[3].records_in, 1, "1+2+3+4 read once each");

    let check = |files: &str| {
        format!(
            "apiVersion: smeltd/v1\nkind: Workflow\nname: f\n\
             tasks: [{{ id: s, type: start }}, \
                     {{ id: t, type: files_exist, files: {files}, storage: box }}]\n\
             edges: [{{ from: s, to: t }}]\n"
        )
    };
    let found = format!(
        "[\"{}\", \"{}\"]",
        at(&format!("{base}/*.csv")),
        at(&format!("{base}/c.txt"))
    );
    let r = run(&ctx, &check(&found)).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let r = run(
        &ctx,
        &check(&format!("[\"{}\"]", at(&format!("{base}/nope.csv")))),
    )
    .await;
    assert_eq!(r.status, RunStatus::Failed);
}

/// A key file logs in, trusting the server through a `known_hosts` file.
#[tokio::test]
async fn logs_in_with_a_key() {
    let (host, port) = sftp();
    let testdata = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/vfs/testdata");
    let line = std::fs::read_to_string(testdata.join("sftp_host_key.pub")).expect("key");
    let (dir, _) = project("key-setup", "");
    let known = dir.join("known_hosts");
    let shown = if *port == 22 {
        host.clone()
    } else {
        format!("[{host}]:{port}")
    };
    std::fs::write(&known, format!("{shown} {line}")).expect("write");
    let (_dir, ctx) = project(
        "key",
        &format!(
            "private_key_path: {}\nknown_hosts: {}\n",
            testdata.join("sftp_user_key").display(),
            known.display()
        ),
    );
    let file = at(&format!("key-{}.csv", std::process::id()));
    let r = run(&ctx, &writer(&file, "[[10]]", false)).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let r = run(&ctx, &reader(&file)).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(r.steps[3].records_in, 1);
}

/// A server showing another key, or a wrong password, fails the run with
/// the reason.
#[tokio::test]
async fn refuses_untrusted_servers_and_bad_logins() {
    let file = at("never.csv");
    let (_dir, ctx) = project(
        "untrusted",
        "password: ${secret:BOX}\nhost_key: \"SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\"\n",
    );
    let r = run(&ctx, &writer(&file, "[[1]]", false)).await;
    assert_eq!(r.status, RunStatus::Failed);
    let e = format!("{:?}", r.first_error());
    assert!(e.contains("host_key"), "{e}");

    let (_dir, ctx) = project(
        "badpass",
        &format!("password: wrong\nhost_key: \"{HOST_PRINT}\"\n"),
    );
    let r = run(&ctx, &writer(&file, "[[1]]", false)).await;
    assert_eq!(r.status, RunStatus::Failed);
    let e = format!("{:?}", r.first_error());
    assert!(e.contains("log in") || e.contains("refused"), "{e}");
}
