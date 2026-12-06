//! Unit tests for `zip_file`.

use std::io::Read as _;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use serde_json::json;

use super::{ZipFile, ZipFileConfig};
use crate::nodes::testing::config;
use crate::pipeline::run_detached_rejecting;
use crate::registry::NodeSpec;

/// Config validation catches blank source, missing/both target, bad level, and missing `move_to_folder`.
#[test]
fn checks_config() {
    for bad in [
        json!({ "source_field": "", "target_file": "a.zip" }),
        json!({ "source_field": "f" }),
        json!({ "source_field": "f", "target_file": "a.zip", "target_field": "t" }),
        json!({ "source_field": "f", "target_file": "a.zip", "compression_level": 10 }),
        json!({ "source_field": "f", "target_file": "a.zip", "after_zip": "move_to" }),
    ] {
        let cfg: ZipFileConfig = config(bad);
        assert!(ZipFile::build(cfg).is_err());
    }
}

/// Zips multiple source files, rejects missing/null paths, verifies archive contents, and deletes sources.
#[tokio::test]
async fn creates_zip_archive_and_handles_after_zip() {
    let dir = tempfile::tempdir().expect("tempdir");
    let f1 = dir.path().join("a.txt");
    let f2 = dir.path().join("b.txt");
    std::fs::write(&f1, "hello").expect("write f1");
    std::fs::write(&f2, "world").expect("write f2");
    let archive = dir.path().join("out.zip");

    let batch = RecordBatch::try_from_iter([
        (
            "src",
            Arc::new(StringArray::from(vec![
                Some(f1.to_string_lossy().into_owned()),
                None,
                Some(f2.to_string_lossy().into_owned()),
            ])) as ArrayRef,
        ),
        (
            "ename",
            Arc::new(StringArray::from(vec![Some("dir/a.txt"), None, None])) as ArrayRef,
        ),
    ])
    .expect("batch");

    let node = ZipFile::build(config(json!({
        "source_field": "src",
        "target_file": archive.to_string_lossy(),
        "entry_name_field": "ename",
        "after_zip": "delete"
    })))
    .expect("build");

    let done = run_detached_rejecting(node, Some(vec![batch]), Vec::new(), &[])
        .await
        .expect("run");
    assert_eq!(done.records_out, 2);
    assert_eq!(done.records_error, 1);
    assert!(!f1.exists(), "deleted after zip");
    assert!(!f2.exists(), "deleted after zip");

    let file = std::fs::File::open(&archive).expect("open zip");
    let mut zr = zip::ZipArchive::new(file).expect("read zip");
    assert_eq!(zr.len(), 2);
    let mut s1 = String::new();
    zr.by_name("dir/a.txt")
        .expect("a")
        .read_to_string(&mut s1)
        .expect("read");
    assert_eq!(s1, "hello");
    let mut s2 = String::new();
    zr.by_name("b.txt")
        .expect("b")
        .read_to_string(&mut s2)
        .expect("read");
    assert_eq!(s2, "world");
}
