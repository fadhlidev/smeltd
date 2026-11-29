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

/// A zip archive holding `files` (name, content), deflated.
pub(crate) async fn zip(files: &[(&str, &[u8])]) -> Vec<u8> {
    use async_zip::base::write::ZipFileWriter;
    use async_zip::{Compression, ZipEntryBuilder};
    let mut w = ZipFileWriter::new(Vec::new());
    for (name, body) in files {
        let entry = ZipEntryBuilder::new((*name).into(), Compression::Deflate);
        w.write_entry_whole(entry, body).await.expect("entry");
    }
    w.close().await.expect("close")
}

/// `body` gzip-compressed.
pub(crate) fn gz(body: &[u8]) -> Vec<u8> {
    use std::io::Write;
    let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    e.write_all(body).expect("compress");
    e.finish().expect("finish")
}

/// Every byte of `place`, read `chunk` bytes at a time.
async fn read_all(place: &crate::vfs::Place, chunk: usize) -> Result<Vec<u8>, Diagnostic> {
    let mut c = open(&place.shown(), place, chunk).await?;
    let mut out = Vec::new();
    while let Some(b) = c.next().await? {
        out.extend_from_slice(&b.to_bytes());
    }
    Ok(out)
}

/// The place `name` stands for under `dir`.
fn at(dir: &Path, name: &str) -> crate::vfs::Place {
    crate::vfs::Place::from_shown(&text(&dir.join(name)))
}

/// `.gz` files come out decompressed (all members), whatever the chunk
/// size; `open_raw` keeps them as stored.
#[tokio::test]
async fn gz_files_are_decompressed() {
    let dir = temp_dir("gz");
    let mut body = gz(b"hello ");
    body.extend(gz("wörld".as_bytes()));
    std::fs::write(dir.join("a.txt.GZ"), &body).expect("write");
    let p = at(&dir, "a.txt.GZ");
    for chunk in [1, 3, CHUNK_BYTES] {
        assert_eq!(
            read_all(&p, chunk).await.expect("read"),
            "hello wörld".as_bytes()
        );
    }
    let mut raw = open_raw("a", &p, 4).await.expect("raw");
    let mut got = Vec::new();
    while let Some(b) = raw.next().await.expect("chunk") {
        got.extend_from_slice(&b.to_bytes());
    }
    assert_eq!(got, body);
    assert!(is_gzip(&p));
    assert!(!is_gzip(&at(&dir, "gz")));
    assert!(!is_gzip(&at(&dir, ".gz")));
}

/// Broken or cut gzip data is reported as such.
#[tokio::test]
async fn broken_gz_is_reported() {
    let dir = temp_dir("gz-bad");
    std::fs::write(dir.join("x.gz"), b"not gzip").expect("write");
    let mut cut = gz(b"some longer text to cut");
    cut.truncate(cut.len() - 6);
    std::fs::write(dir.join("c.gz"), &cut).expect("write");
    for name in ["x.gz", "c.gz"] {
        let d = read_all(&at(&dir, name), 64).await.expect_err(name);
        assert!(d.summary.contains("isn't valid gzip data"), "{}", d.summary);
    }
}

/// A zip archive stands for its files (folders skipped, archive order);
/// `!` picks one or a pattern of them; files inside read whole.
#[tokio::test]
async fn zip_archives_hold_files() {
    let dir = temp_dir("zip");
    let body = zip(&[
        ("b.csv", b"b"),
        ("d/", b""),
        ("d/a.csv", b"a"),
        ("n.txt.gz", &gz(b"inner")),
    ])
    .await;
    std::fs::write(dir.join("x.zip"), &body).expect("write");
    std::fs::write(dir.join("plain.csv"), b"p").expect("write");
    std::fs::write(dir.join("empty.zip"), zip(&[]).await).expect("write");
    let shown =
        |v: Vec<crate::vfs::Place>| -> Vec<String> { v.iter().map(|p| p.shown()).collect() };
    let base = text(&dir);
    let all = find_files("*", &at(&dir, "*")).await.expect("all");
    assert_eq!(
        shown(all.clone()),
        [
            format!("{base}/plain.csv"),
            format!("{base}/x.zip!b.csv"),
            format!("{base}/x.zip!d/a.csv"),
            format!("{base}/x.zip!n.txt.gz"),
        ]
    );
    assert_eq!(read_all(&all[2], 1).await.expect("entry"), b"a");
    assert_eq!(read_all(&all[3], 2).await.expect("gz entry"), b"inner");
    let picked = super::find("p", &at(&dir, "x.zip!d/*.csv"))
        .await
        .expect("pattern");
    assert_eq!(shown(picked), [format!("{base}/x.zip!d/a.csv")]);
    let d = super::find("p", &at(&dir, "x.zip!*.json"))
        .await
        .expect_err("none");
    assert!(d.summary.contains("No file matches"), "{}", d.summary);
    let one = find_files("e", &at(&dir, "x.zip!b.csv"))
        .await
        .expect("one");
    assert_eq!(read_all(&one[0], 8).await.expect("read"), b"b");
    assert!(
        find_files("e", &at(&dir, "empty.zip"))
            .await
            .expect("empty")
            .is_empty()
    );
}

/// Entries can be checked for, and missing ones are named.
#[tokio::test]
async fn zip_entries_exist_or_not() {
    let dir = temp_dir("zip-exists");
    std::fs::write(dir.join("x.zip"), zip(&[("a.csv", b"a")]).await).expect("write");
    assert!(exists("f", &at(&dir, "x.zip!a.csv")).await.expect("there"));
    assert!(
        !exists("f", &at(&dir, "x.zip!b.csv"))
            .await
            .expect("not in it")
    );
    assert!(
        !exists("f", &at(&dir, "y.zip!a.csv"))
            .await
            .expect("no archive")
    );
    assert!(check_is_file("f", &at(&dir, "x.zip!a.csv")).await.is_ok());
    let d = check_is_file("f", &at(&dir, "x.zip!b.csv"))
        .await
        .expect_err("missing");
    assert!(d.summary.contains("Can't find"), "{}", d.summary);
    assert!(d.detail.unwrap_or_default().contains("no file \"b.csv\""));
    let d = read_all(&at(&dir, "x.zip!b.csv"), 4)
        .await
        .expect_err("missing");
    assert!(d.summary.contains("Can't find"), "{}", d.summary);
}

/// A file that isn't a zip archive, or one that is cut, is reported.
#[tokio::test]
async fn broken_zips_are_reported() {
    let dir = temp_dir("zip-bad");
    std::fs::write(dir.join("x.zip"), b"not a zip").expect("write");
    let mut cut = zip(&[("a.csv", "a".repeat(5000).as_bytes())]).await;
    cut[60] ^= 0xff;
    std::fs::write(dir.join("c.zip"), &cut).expect("write");
    let d = find_files("x.zip", &at(&dir, "x.zip"))
        .await
        .expect_err("bad");
    assert!(
        d.summary.contains("isn't a readable zip archive"),
        "{}",
        d.summary
    );
    let d = read_all(&at(&dir, "c.zip!a.csv"), 64)
        .await
        .expect_err("corrupt");
    assert!(
        d.summary.contains("isn't a readable zip archive"),
        "{}",
        d.summary
    );
}

/// Files inside archives can't be written or listed as a folder.
#[tokio::test]
async fn zip_entries_are_read_only() {
    let p = crate::vfs::Place::from_shown("/tmp/x.zip!a.csv");
    let d = super::source::root_at("f", &p).expect_err("no folder");
    assert!(d.summary.contains("can only be read"), "{}", d.summary);
    let options = crate::nodes::file_write::WriteOptions {
        charset: crate::nodes::file_write::Charset::Utf8,
        gzip: false,
        append: false,
    };
    let Err(d) = crate::nodes::file_write::create("f", &p, options).await else {
        panic!("written");
    };
    assert!(d.summary.contains("can only be read"), "{}", d.summary);
}
