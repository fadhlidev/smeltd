//! Tests of the shared file-reading machinery, plus helpers the file node
//! tests share.

use std::path::{Path, PathBuf};

use arrow_array::RecordBatch;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use serde_json::json;
use smeltd_core::Diagnostic;

use super::source::{check_pattern, is_pattern};
use super::*;
use crate::nodes::testing::config;

/// Fresh empty folder for one test; `name` must be unique across tests.
pub(crate) fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("smeltd-file-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("dir");
    dir
}

/// [`super::find`] for the local `path`, as paths.
async fn find(file: &str, path: &Path) -> Result<Vec<PathBuf>, Diagnostic> {
    let found = super::find(file, &crate::vfs::Place::Local(path.to_path_buf())).await?;
    Ok(found.iter().map(|p| PathBuf::from(p.shown())).collect())
}

/// Path as config text.
pub(crate) fn text(p: &Path) -> String {
    p.to_str().expect("utf-8 path").to_owned()
}

/// Column `c` as text, `null` for empty.
pub(crate) fn col(b: &RecordBatch, c: usize) -> Vec<String> {
    let f = ArrayFormatter::try_new(
        b.column(c).as_ref(),
        &FormatOptions::default().with_null("null"),
    )
    .expect("formatter");
    (0..b.num_rows()).map(|r| f.value(r).to_string()).collect()
}

/// A pattern lists matching files only, sorted, and folders are skipped.
#[tokio::test]
async fn patterns_find_matching_files() {
    let dir = temp_dir("find");
    for n in ["b.txt", "a.txt", "c.csv"] {
        std::fs::write(dir.join(n), "x").expect("write");
    }
    std::fs::create_dir_all(dir.join("d.txt")).expect("folder");
    let found = find("*.txt", &dir.join("*.txt")).await.expect("found");
    assert_eq!(found, [dir.join("a.txt"), dir.join("b.txt")]);
    let one = find("c.csv", &dir.join("c.csv")).await.expect("plain");
    assert_eq!(one, [dir.join("c.csv")]);
    let d = find("*.json", &dir.join("*.json"))
        .await
        .expect_err("nothing");
    assert!(d.summary.contains("No file matches"), "{}", d.summary);
    let d = find("*.txt", &dir.join("nope").join("*.txt"))
        .await
        .expect_err("no folder");
    assert!(d.summary.contains("Can't find"), "{}", d.summary);
}

/// Only the file name part makes a pattern; bad patterns are reported.
#[test]
fn pattern_checks() {
    assert!(is_pattern(Path::new("/x/*.txt")));
    assert!(is_pattern(Path::new("a?.txt")));
    assert!(!is_pattern(Path::new("/x*/a.txt")));
    assert!(!is_pattern(Path::new("/")));
    assert!(check_pattern("in/[a.txt").is_err());
    assert!(check_pattern("in/{a,b}.txt").is_ok());
    assert!(check_pattern("plain.txt").is_ok());
}

/// `file` must be set and a valid pattern; `one_ascii` takes one ASCII byte.
#[test]
fn key_checks() {
    let at = |d: Diagnostic| d.location.path.map(|p| p.to_string()).unwrap_or_default();
    assert_eq!(at(check_file(" ").expect_err("empty")), "file");
    assert_eq!(at(check_file("[x").expect_err("pattern")), "file");
    assert!(check_file("a.txt").is_ok());
    assert_eq!(one_ascii("\t", "delimiter").expect("tab"), b'\t');
    assert_eq!(at(one_ascii("ab", "quote").expect_err("two")), "quote");
}

/// Field lists: names, scale, and `width` only (and always) when fixed.
#[test]
fn field_checks() {
    let fields = |v: serde_json::Value| -> Vec<TextField> { config(v) };
    let at = |d: Diagnostic| d.location.path.map(|p| p.to_string()).unwrap_or_default();
    let cases = [
        (json!([]), false, "fields"),
        (json!([{ "name": " " }]), false, "fields[0].name"),
        (
            json!([{ "name": "a" }, { "name": "a" }]),
            false,
            "fields[1].name",
        ),
        (
            json!([{ "name": "a", "scale": 1 }]),
            false,
            "fields[0].scale",
        ),
        (
            json!([{ "name": "a", "type": "big_number", "scale": 39 }]),
            false,
            "fields[0].scale",
        ),
        (
            json!([{ "name": "a", "width": 3 }]),
            false,
            "fields[0].width",
        ),
        (json!([{ "name": "a" }]), true, "fields[0].width"),
        (
            json!([{ "name": "a", "width": 0 }]),
            true,
            "fields[0].width",
        ),
    ];
    for (v, fixed, want) in cases {
        let d = check_fields(&fields(v.clone()), fixed).expect_err("bad");
        assert_eq!(at(d), want, "{v}");
    }
    assert!(check_fields(&fields(json!([{ "name": "a", "width": 2 }])), true).is_ok());
}

/// Arrow errors keep their text as detail.
#[test]
fn arrow_errors() {
    let d = arrow_problem(arrow_schema::ArrowError::ComputeError("boom".into()));
    assert!(d.detail.unwrap_or_default().contains("boom"));
}
