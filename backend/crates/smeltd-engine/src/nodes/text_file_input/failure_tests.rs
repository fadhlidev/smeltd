//! Failure tests of `text_file_input`: config checks, bad values, broken
//! files.

use serde_json::json;

use super::tests::{build, file, gzip, run};
use crate::nodes::file_read::tests::{col, temp_dir, text};
use crate::nodes::testing::io;
use crate::pipeline::{ERROR_CODE, ERROR_MESSAGE};

/// `(summary, path)` of a build failure.
fn problem(v: serde_json::Value) -> (String, String) {
    let Err(d) = build(v) else {
        panic!("config should fail")
    };
    let p = d.location.path.map(|p| p.to_string()).unwrap_or_default();
    (d.summary, p)
}

/// Config problems point at the key at fault.
#[test]
fn config_checks() {
    let a = json!([{ "name": "a" }]);
    let w = json!([{ "name": "a", "width": 1 }]);
    let cases = [
        (json!({ "file": "", "fields": a }), "file"),
        (json!({ "file": "x/[a", "fields": a }), "file"),
        (json!({ "file": "a", "fields": [] }), "fields"),
        (json!({ "file": "a", "fields": w }), "fields[0].width"),
        (
            json!({ "file": "a", "format": "fixed", "fields": a }),
            "fields[0].width",
        ),
        (
            json!({ "file": "a", "format": "fixed", "delimiter": ";", "fields": w }),
            "delimiter",
        ),
        (
            json!({ "file": "a", "format": "fixed", "quote": "'", "fields": w }),
            "quote",
        ),
        (
            json!({ "file": "a", "delimiter": "ab", "fields": a }),
            "delimiter",
        ),
        (
            json!({ "file": "a", "delimiter": "'", "quote": "'", "fields": a }),
            "quote",
        ),
        (
            json!({ "file": "a", "encoding": "klingon", "fields": a }),
            "encoding",
        ),
        (
            json!({ "file": "a", "file_name_field": "a", "fields": a }),
            "file_name_field",
        ),
        (
            json!({ "file": "a", "file_name_field": " ", "fields": a }),
            "file_name_field",
        ),
        (
            json!({ "file": "a", "fields": [{ "name": "a", "type": "date", "format": { "mask": "%Q" } }] }),
            "fields[0].format.mask",
        ),
    ];
    for (v, at) in cases {
        let (summary, path) = problem(v.clone());
        assert_eq!(path, at, "{v}: {summary}");
    }
    let (summary, _) = problem(json!({ "file": "a", "encoding": "klingon", "fields": a }));
    assert!(summary.contains("klingon"), "{summary}");
}

/// Bad values go down the error link naming file and record; without one
/// the node fails.
#[tokio::test]
async fn bad_values() {
    let p = file("bad", "b.txt", b" 1\n x\n 3\n");
    let v = json!({ "file": text(&p), "format": "fixed", "header": false,
        "fields": [{ "name": "n", "type": "integer", "width": 2 }] });
    let d = run(v.clone()).await.expect_err("x is no number");
    assert!(d.summary.contains("record 2 of"), "{}", d.summary);
    assert!(d.summary.contains("b.txt"), "{}", d.summary);
    let (mut sink, out) = io(None);
    let (etx, erx) = async_channel::bounded(8);
    sink.output.connect_error(vec![etx]);
    build(v).expect("build").run(sink).await.expect("runs");
    assert_eq!(col(&out.try_recv().expect("good"), 0), ["1", "3"]);
    let bad = erx.try_recv().expect("rejected");
    let s = bad.schema();
    assert_eq!(col(&bad, 0), ["x"]);
    assert_eq!(
        col(&bad, s.index_of(ERROR_CODE).expect("code")),
        ["bad_value"]
    );
    assert!(col(&bad, s.index_of(ERROR_MESSAGE).expect("msg"))[0].contains("record 2"));
}

/// Text that doesn't fit the character set fails, naming the set.
#[tokio::test]
async fn malformed_text_fails() {
    let p = file("utf8", "u.txt", b"a\n\xff\xfe\n");
    let d = run(json!({ "file": text(&p), "fields": [{ "name": "a" }] }))
        .await
        .expect_err("bad bytes");
    assert!(
        d.summary.contains("isn't valid UTF-8 text"),
        "{}",
        d.summary
    );
    let p = file("utf8-fixed", "u.txt", b"a\n\xc3");
    let d = run(
        json!({ "file": text(&p), "format": "fixed", "fields": [{ "name": "a", "width": 1 }] }),
    )
    .await
    .expect_err("cut character");
    assert!(
        d.summary.contains("isn't valid UTF-8 text"),
        "{}",
        d.summary
    );
}

/// Broken gzip data fails the node.
#[tokio::test]
async fn broken_gzip_fails() {
    let p = file("gz-bad", "x.gz", b"not gzip at all");
    let d = run(json!({ "file": text(&p), "compression": "gzip", "fields": [{ "name": "a" }] }))
        .await
        .expect_err("not gzip");
    assert!(d.summary.contains("isn't valid gzip"), "{}", d.summary);
    let mut cut = gzip(b"a\n1\n2\n3\n");
    cut.truncate(cut.len() - 6);
    let p = file("gz-cut", "c.gz", &cut);
    let d = run(json!({ "file": text(&p), "compression": "gzip", "fields": [{ "name": "a" }] }))
        .await
        .expect_err("cut short");
    assert!(d.summary.contains("isn't valid gzip"), "{}", d.summary);
}

/// Delimited records with the wrong number of values fail.
#[tokio::test]
async fn wrong_value_count_fails() {
    let p = file("count", "c.txt", b"a,b\n1\n");
    let d = run(json!({ "file": text(&p), "fields": [{ "name": "a" }, { "name": "b" }] }))
        .await
        .expect_err("short");
    assert!(
        d.summary.contains("wrong number of values"),
        "{}",
        d.summary
    );
}

/// Missing files, folders, and patterns matching nothing fail by name.
#[tokio::test]
async fn missing_files() {
    let dir = temp_dir("text-missing");
    for (f, want) in [
        (dir.join("nope.txt"), "Can't find the file"),
        (dir.clone(), "is a folder"),
        (dir.join("*.txt"), "No file matches"),
    ] {
        let d = run(json!({ "file": text(&f), "fields": [{ "name": "a" }] }))
            .await
            .expect_err("missing");
        assert!(d.summary.contains(want), "{}", d.summary);
    }
}

/// Stops quietly once nothing downstream listens, in both formats and on
/// the last records.
#[tokio::test]
async fn stops_when_downstream_closes() {
    let body: String = (0..3 * crate::pipeline::BATCH_ROWS)
        .map(|i| format!("{}\n", i % 10))
        .collect();
    let p = file("closed", "c.txt", body.as_bytes());
    for (format, width) in [("fixed", json!(1)), ("delimited", json!(null))] {
        let mut v = json!({ "file": text(&p), "format": format, "header": false, "fields": [{ "name": "a" }] });
        if !width.is_null() {
            v["fields"][0]["width"] = width;
        }
        let (sink, out) = io(None);
        drop(out);
        build(v)
            .expect("build")
            .run(sink)
            .await
            .expect("stops quietly");
    }
    let p = file("closed-last", "l.txt", b"1\n2");
    for format in ["fixed", "delimited"] {
        let mut v = json!({ "file": text(&p), "format": format, "header": false, "fields": [{ "name": "a" }] });
        if format == "fixed" {
            v["fields"][0]["width"] = json!(1);
        }
        let (sink, out) = io(None);
        drop(out);
        build(v)
            .expect("build")
            .run(sink)
            .await
            .expect("stops quietly");
    }
}
