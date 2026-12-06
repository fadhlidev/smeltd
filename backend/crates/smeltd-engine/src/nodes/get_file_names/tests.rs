//! Tests of `get_file_names`.

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use serde_json::json;

use super::*;
use crate::nodes::testing::config;
use crate::pipeline::run_detached;

/// Lists files with recursive walk, include/exclude regexes, limit, and row numbers.
#[tokio::test]
async fn lists_files_recursively_with_filters() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sub = dir.path().join("sub");
    std::fs::create_dir(&sub).expect("sub");
    std::fs::write(dir.path().join("a.csv"), "1,2").expect("a");
    std::fs::write(dir.path().join("b.txt"), "hello").expect("b");
    std::fs::write(sub.join("c.csv"), "3,4,5").expect("c");
    std::fs::write(sub.join("skip.csv"), "x").expect("skip");

    let node = GetFileNames::build(config(json!({
        "paths": [{
            "path": dir.path().to_string_lossy(),
            "include": ".*\\.csv$",
            "exclude": "^skip",
            "recursive": true
        }],
        "row_number_field": "rn"
    })))
    .expect("build");
    let d = run_detached(node, None, &[]).await.expect("runs");
    assert_eq!(d.rows(), 2);
    let names: Vec<&str> = d.batches[0]
        .column_by_name("short_filename")
        .expect("short")
        .as_string::<i32>()
        .iter()
        .flatten()
        .collect();
    assert_eq!(names, ["a.csv", "c.csv"]);
    let sizes: Vec<i64> = d.batches[0]
        .column_by_name("size")
        .expect("size")
        .as_primitive::<Int64Type>()
        .values()
        .to_vec();
    assert_eq!(sizes, [3, 5]);
    let rns: Vec<i64> = d.batches[0]
        .column_by_name("rn")
        .expect("rn")
        .as_primitive::<Int64Type>()
        .values()
        .to_vec();
    assert_eq!(rns, [1, 2]);
}

/// Supports glob patterns, directories filter, and limit.
#[tokio::test]
async fn glob_directories_and_limit() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir(dir.path().join("d1")).expect("d1");
    std::fs::create_dir(dir.path().join("d2")).expect("d2");
    std::fs::write(dir.path().join("f1.log"), "a").expect("f1");

    let node = GetFileNames::build(config(json!({
        "paths": [{ "path": dir.path().to_string_lossy() }],
        "filter": "directories",
        "limit": 1
    })))
    .expect("build");
    let d = run_detached(node, None, &[]).await.expect("runs");
    assert_eq!(d.rows(), 1);
    assert_eq!(
        d.batches[0]
            .column_by_name("type")
            .expect("type")
            .as_string::<i32>()
            .value(0),
        "directory"
    );

    let glob = GetFileNames::build(config(json!({
        "paths": [{ "path": format!("{}/*.log", dir.path().display()) }]
    })))
    .expect("build");
    let d = run_detached(glob, None, &[]).await.expect("runs");
    assert_eq!(d.rows(), 1);
}

/// Config validation: empty paths, blank path, bad regex, zero limit, clashing row_number_field.
#[test]
fn checks_config() {
    for (cfg, at) in [
        (json!({ "paths": [] }), KeyPath::root().key("paths")),
        (
            json!({ "paths": [{ "path": " " }] }),
            KeyPath::root().key("paths").index(0).key("path"),
        ),
        (
            json!({ "paths": [{ "path": ".", "include": "[" }] }),
            KeyPath::root().key("paths").index(0).key("include"),
        ),
        (
            json!({ "paths": [{ "path": "." }], "limit": 0 }),
            KeyPath::root().key("limit"),
        ),
        (
            json!({ "paths": [{ "path": "." }], "row_number_field": "filename" }),
            KeyPath::root().key("row_number_field"),
        ),
    ] {
        let e = GetFileNames::build(config(cfg)).err().expect("refused");
        assert_eq!(e.location.path, Some(at), "{e:?}");
    }
    assert!(
        serde_json::from_value::<GetFileNamesConfig>(json!({
            "paths": [{ "path": "." }], "nope": 1
        }))
        .is_err()
    );
}
