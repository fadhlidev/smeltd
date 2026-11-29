//! End-to-end runs against the RustFS (S3-compatible) test server: file
//! nodes and tasks writing, appending, finding and reading remote files
//! through a project's storage file, compressed ones included.

use std::path::PathBuf;

use tokio_util::sync::CancellationToken;

use crate::nodes::testservers::{RUSTFS_LOGIN, rustfs};
use crate::report::{RunReport, RunStatus};
use crate::{Registry, RunContext};

/// A project folder `tag` with `storages/lake.yaml` reaching the test
/// server, its secret given through `SMELTD_SECRET_LAKE`.
fn project(tag: &str) -> (PathBuf, RunContext) {
    let (host, port) = rustfs();
    let dir = std::env::temp_dir().join(format!("smeltd-vfs-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("storages")).expect("mkdir");
    std::fs::write(
        dir.join("storages/lake.yaml"),
        format!(
            "type: s3\nendpoint: http://{host}:{port}\naccess_key_id: {}\n\
             secret_access_key: ${{secret:LAKE}}\n",
            RUSTFS_LOGIN.0
        ),
    )
    .expect("write");
    let secrets = crate::secrets::Secrets::new(
        [("SMELTD_SECRET_LAKE".to_owned(), RUSTFS_LOGIN.1.to_owned())],
        None,
    );
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_project_dir(&dir)
        .with_secrets(secrets);
    (dir, ctx)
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
         - {{ id: out, type: text_file_output, file: \"{file}\", storage: lake, \
              header: false, append: {append} }}\n\
         links: [{{ from: grid, to: out }}]\n"
    )
}

/// Records written to S3 come back through a pattern, an appended file
/// keeps both writes, and `files_exist` finds them.
#[tokio::test]
async fn writes_finds_and_reads_s3_files() {
    let (_dir, ctx) = project("s3");
    let base = format!("s3://smeltd/e2e-{}", std::process::id());
    for (name, rows) in [
        ("a.csv", "[[1], [2]]"),
        ("b.csv", "[[3]]"),
        ("c.txt", "[[9]]"),
    ] {
        let r = run(&ctx, &writer(&format!("{base}/{name}"), rows, false)).await;
        assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    }
    let r = run(&ctx, &writer(&format!("{base}/b.csv"), "[[4]]", true)).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());

    let read = format!(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: r\nnodes:\n\
         - {{ id: in, type: text_file_input, file: \"{base}/*.csv\", storage: lake, header: false, \
              file_name_field: src, fields: [{{ name: k, type: integer }}] }}\n\
         - {{ id: sum, type: group_by, aggregates: [{{ name: total, op: sum, field: k }}] }}\n\
         - {{ id: ok, type: filter_records, condition: {{ field: total, op: eq, value: 10 }} }}\n\
         - {{ id: end, type: dummy }}\n\
         links: [{{ from: in, to: sum }}, {{ from: sum, to: ok }}, \
                 {{ from: ok, to: end, port: \"true\" }}]\n"
    );
    let r = run(&ctx, &read).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(r.steps[0].records_out, 4, "{:?}", r.steps);
    assert_eq!(r.steps[3].records_in, 1, "1+2+3+4 read once each");

    let check = |files: &str| {
        format!(
            "apiVersion: smeltd/v1\nkind: Workflow\nname: f\n\
             tasks: [{{ id: s, type: start }}, \
                     {{ id: t, type: files_exist, files: {files}, storage: lake }}]\n\
             edges: [{{ from: s, to: t }}]\n"
        )
    };
    let r = run(
        &ctx,
        &check(&format!("[\"{base}/*.csv\", \"{base}/c.txt\"]")),
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let r = run(&ctx, &check(&format!("[\"{base}/nope.csv\"]"))).await;
    assert_eq!(r.status, RunStatus::Failed);
}

/// Compressed files on S3: a `.gz` object and the files of a zip archive
/// (read by ranges) come back as records, through a pattern inside it.
#[tokio::test]
async fn reads_compressed_s3_files() {
    let (_dir, ctx) = project("s3-zip");
    let (host, port) = rustfs();
    let op = opendal::Operator::new(
        opendal::services::S3::default()
            .bucket("smeltd")
            .endpoint(&format!("http://{host}:{port}"))
            .region("us-east-1")
            .access_key_id(RUSTFS_LOGIN.0)
            .secret_access_key(RUSTFS_LOGIN.1),
    )
    .expect("operator");
    let base = format!("zip-{}", std::process::id());
    let zip = crate::nodes::file_read::tests::zip(&[
        ("2026/jan.csv", b"1\n2\n"),
        ("2026/feb.csv", b"3\n"),
        ("notes.txt", b"9\n"),
    ])
    .await;
    op.write(&format!("{base}/sales.zip"), zip)
        .await
        .expect("put zip");
    op.write(
        &format!("{base}/more.csv.gz"),
        crate::nodes::file_read::tests::gz(b"4\n"),
    )
    .await
    .expect("put gz");
    let read = |file: &str| {
        format!(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: r\nnodes:\n\
             - {{ id: in, type: text_file_input, file: \"s3://smeltd/{base}/{file}\", storage: lake, \
                  header: false, fields: [{{ name: k, type: integer }}] }}\n\
             - {{ id: end, type: dummy }}\n\
             links: [{{ from: in, to: end }}]\n"
        )
    };
    for (file, want) in [
        ("sales.zip!2026/*.csv", 3),
        ("sales.zip", 4),
        ("more.csv.gz", 1),
    ] {
        let r = run(&ctx, &read(file)).await;
        assert_eq!(
            r.status,
            RunStatus::Succeeded,
            "{file}: {:?}",
            r.first_error()
        );
        assert_eq!(r.steps[0].records_out, want, "{file}");
    }
}

/// A storage file the project doesn't have fails the run naming it.
#[tokio::test]
async fn missing_storage_is_named() {
    let (_dir, ctx) = project("missing");
    let src = writer("s3://smeltd/x.csv", "[[1]]", false).replace("storage: lake", "storage: gone");
    let registry = Registry::builtin();
    let def = registry.load(&src).expect("valid fixture");
    let err = crate::run_with(&registry, &def, &ctx, &CancellationToken::new())
        .await
        .expect_err("refused");
    assert!(err.to_string().contains("gone"), "{err}");
}
