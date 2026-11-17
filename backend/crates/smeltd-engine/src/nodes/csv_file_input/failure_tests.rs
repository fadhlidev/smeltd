//! Tests of `csv_file_input` failures: bad values, bad files, closed links.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::DataType;
use serde_json::json;

use super::tests::{build, col, file, run, temp_dir, text};
use crate::RunContext;
use crate::nodes::testing::io;
use crate::pipeline::{BATCH_ROWS, ERROR_CODE, ERROR_FIELD, ERROR_MESSAGE};
use crate::vars::RunVars;

/// Without an error link a bad value fails the node, naming value and record.
#[tokio::test]
async fn bad_value_fails_without_error_link() {
    let p = file("bad", "n\n1\nzz\n");
    let d = run(json!({ "file": text(&p), "fields": [{ "name": "n", "type": "integer" }] }))
        .await
        .expect_err("zz is no number");
    assert!(
        d.summary.contains("\"zz\" is not a whole number"),
        "{}",
        d.summary
    );
    assert!(d.summary.contains("record 2"), "{}", d.summary);
}

/// With an error link bad records go there as read (text), the rest go on.
#[tokio::test]
async fn bad_values_go_to_error_link() {
    let p = file(
        "rej",
        "n,d\n1,01/01/2024\nx,02/01/2024\n3,nope\n4,03/01/2024\n",
    );
    let node = build(json!({ "file": text(&p), "fields": [
        { "name": "n", "type": "integer" },
        { "name": "d", "type": "date", "format": { "mask": "%d/%m/%Y" } }
    ] }))
    .expect("build");
    let (mut io, out) = io(None);
    let (etx, erx) = async_channel::bounded(8);
    io.output.connect_error(vec![etx]);
    node.run(io).await.expect("runs");
    let good = out.try_recv().expect("good records");
    assert_eq!(col(&good, 0), ["1", "4"]);
    let bad = erx.try_recv().expect("rejected");
    let s = bad.schema();
    assert_eq!(col(&bad, 0), ["x", "3"]);
    assert_eq!(s.field(0).data_type(), &DataType::Utf8);
    let at = |n: &str| s.index_of(n).expect("error field");
    assert_eq!(col(&bad, at(ERROR_CODE)), ["bad_value", "bad_value"]);
    assert_eq!(col(&bad, at(ERROR_FIELD)), ["n", "d"]);
    assert!(col(&bad, at(ERROR_MESSAGE))[1].contains("record 3"));
}

/// A record with the wrong number of values fails the node.
#[tokio::test]
async fn wrong_value_count_fails() {
    let p = file("count", "a,b\n1,2\n3\n");
    let d = run(json!({ "file": text(&p), "fields": [{ "name": "a" }, { "name": "b" }] }))
        .await
        .expect_err("short record");
    assert!(
        d.summary.contains("wrong number of values"),
        "{}",
        d.summary
    );
    assert!(d.detail.unwrap_or_default().contains("expected 2 got 1"));
}

/// Text that isn't UTF-8 fails the node.
#[tokio::test]
async fn invalid_utf8_fails() {
    let path = temp_dir("utf8").join("data.csv");
    std::fs::write(&path, b"a\n\xff\xfe\n").expect("write");
    let d = run(json!({ "file": text(&path), "fields": [{ "name": "a" }] }))
        .await
        .expect_err("bad bytes");
    assert!(d.summary.contains("can't be read as CSV"), "{}", d.summary);
}

/// Missing files and folders are reported by name.
#[tokio::test]
async fn missing_file_and_folder() {
    let dir = temp_dir("missing");
    let d = run(json!({ "file": text(&dir.join("nope.csv")), "fields": [{ "name": "a" }] }))
        .await
        .expect_err("missing");
    assert!(d.summary.contains("Can't find the file"), "{}", d.summary);
    let d = run(json!({ "file": text(&dir), "fields": [{ "name": "a" }] }))
        .await
        .expect_err("folder");
    assert!(d.summary.contains("is a folder"), "{}", d.summary);
}

/// Relative names start at the definition's folder; without one they fail.
#[tokio::test]
async fn relative_paths() {
    let p = file("rel", "a\n1\n");
    let dir = p.parent().expect("parent").to_path_buf();
    let v = json!({ "file": "./../data.csv", "fields": [{ "name": "a" }] });
    let (mut sink, out) = io(None);
    sink.vars = Arc::new(RunVars::new(
        RunContext::new().with_definition_dir(dir.join("sub")),
        BTreeMap::new(),
        "p".into(),
    ));
    std::fs::create_dir_all(dir.join("sub")).expect("sub");
    build(v.clone())
        .expect("build")
        .run(sink)
        .await
        .expect("runs");
    assert_eq!(col(&out.try_recv().expect("batch"), 0), ["1"]);
    let d = run(v).await.expect_err("no base");
    assert!(d.summary.contains("Can't tell where"), "{}", d.summary);
}

/// Stops early, without failing, once nothing downstream listens.
#[tokio::test]
async fn stops_when_downstream_closes() {
    let body: String = (0..3 * BATCH_ROWS).map(|i| format!("{i}\n")).collect();
    let p = file("closed", &body);
    let node = build(json!({ "file": text(&p), "header": false, "fields": [{ "name": "a" }] }))
        .expect("build");
    let (io, out) = io(None);
    drop(out);
    node.run(io).await.expect("stops quietly");
}

/// A path naming no file, and a file that can't be opened, fail by name.
#[tokio::test]
async fn unreadable_paths() {
    let d = run(json!({ "file": "/", "fields": [{ "name": "a" }] }))
        .await
        .expect_err("root is no file");
    assert!(
        d.summary.contains("Can't find the file \"/\""),
        "{}",
        d.summary
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let p = file("perm", "a\n1\n");
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o000)).expect("chmod");
        // Root reads anything; the check only means something for others.
        if std::fs::read(&p).is_err() {
            let d = run(json!({ "file": text(&p), "fields": [{ "name": "a" }] }))
                .await
                .expect_err("no permission");
            assert!(d.summary.contains("Not allowed to read"), "{}", d.summary);
        }
    }
}

/// Storage errors of other kinds keep the library message as detail.
#[test]
fn other_storage_errors() {
    let e = opendal::Error::new(opendal::ErrorKind::Unexpected, "disk on fire");
    let d = crate::nodes::file_read::io_problem("x.csv", &e);
    assert_eq!(d.summary, "Can't read \"x.csv\".");
    assert!(d.detail.unwrap_or_default().contains("disk on fire"));
    let e = opendal::Error::new(opendal::ErrorKind::IsADirectory, "dir");
    assert!(
        crate::nodes::file_read::io_problem("d", &e)
            .summary
            .contains("is a folder")
    );
}

/// Stops quietly when the error link closes, and when the main link closes
/// on the last records.
#[tokio::test]
async fn stops_when_links_close() {
    let p = file("closed-err", "n\nx\n");
    let node = build(json!({ "file": text(&p), "fields": [{ "name": "n", "type": "integer" }] }))
        .expect("build");
    let (mut sink, _out) = io(None);
    let (etx, erx) = async_channel::bounded(1);
    sink.output.connect_error(vec![etx]);
    drop(erx);
    node.run(sink).await.expect("stops quietly");

    let p = file("closed-last", "n\n1");
    let node = build(json!({ "file": text(&p), "fields": [{ "name": "n" }] })).expect("build");
    let (sink, out) = io(None);
    drop(out);
    node.run(sink).await.expect("stops quietly");
}
