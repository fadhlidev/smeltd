//! Tests of unpacking uploads.

use std::io::Write;

use zip::CompressionMethod;
use zip::write::{SimpleFileOptions, ZipWriter};

use super::*;

/// A ZIP archive of `(name, content)` entries, compressed with `method`.
pub(crate) fn zip_of(entries: &[(&str, &[u8])], method: CompressionMethod) -> Vec<u8> {
    let mut w = ZipWriter::new(Cursor::new(Vec::new()));
    let opts = SimpleFileOptions::default().compression_method(method);
    for (name, body) in entries {
        if name.ends_with('/') {
            w.add_directory(*name, opts).expect("dir");
        } else {
            w.start_file(*name, opts).expect("start");
            w.write_all(body).expect("write");
        }
    }
    w.finish().expect("finish").into_inner()
}

/// Unpacks `src` with `limits`; the files, or the error, and the report.
fn run(src: Source, limits: Limits) -> (Result<Vec<Source>, ImportError>, Report) {
    let mut out = Vec::new();
    let mut report = Report::default();
    let r = unpack(src, &mut Budget::new(limits), &mut out, &mut report);
    (r.map(|()| out), report)
}

/// Paths of `files`.
fn paths_of(files: &[Source]) -> Vec<&str> {
    files.iter().map(|f| f.path.as_str()).collect()
}

/// A repository export holding one pipeline in `/etl` and one workflow at
/// the root.
const EXPORT: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<!-- export -->
<repository>
<transformations>
<transformation><info><name>Load</name><directory>/etl</directory></info></transformation>
</transformations>
<jobs>
<job><name>Main</name><directory>/</directory></job>
</jobs>
</repository>"#;

/// Single files pass through with a tidied path.
#[test]
fn single_files() {
    let (r, report) = run(Source::new("a\\b.ktr", "<x/>"), Limits::default());
    let files = r.expect("ok");
    assert_eq!(files, [Source::new("a/b.ktr", "<x/>")]);
    assert!(report.entries().is_empty());
    let (r, _) = run(Source::new("B.KJB", "<x/>"), Limits::default());
    assert_eq!(paths_of(&r.expect("ok")), ["B.KJB"]);
}

/// Unknown kinds and unsafe names are refused.
#[test]
fn refuses_bad_names() {
    let (r, _) = run(Source::new("a.txt", ""), Limits::default());
    assert!(matches!(r, Err(ImportError::UnknownKind { file }) if file == "a.txt"));
    let (r, _) = run(Source::new("noext", ""), Limits::default());
    assert!(matches!(r, Err(ImportError::UnknownKind { .. })));
    let (r, _) = run(Source::new("../a.ktr", ""), Limits::default());
    assert!(matches!(r, Err(ImportError::UnsafePath { .. })));
}

/// Archives give their definition files and exports; folders, other
/// files and nested archives stay out, the last with a warning.
#[test]
fn archives() {
    let zip = zip_of(
        &[
            ("etl/", b""),
            ("etl/Load.ktr", b"<transformation/>"),
            ("Main.kjb", b"<job/>"),
            ("readme.txt", b"hi"),
            ("old.zip", b"PK"),
            ("other.xml", b"<?xml version='1.0'?><config/>"),
            ("repo/export.XML", EXPORT.as_bytes()),
        ],
        CompressionMethod::Deflated,
    );
    let (r, report) = run(Source::new("up/proj.zip", zip), Limits::default());
    let files = r.expect("ok");
    assert_eq!(
        paths_of(&files),
        [
            "up/etl/Load.ktr",
            "up/Main.kjb",
            "up/repo/etl/Load.ktr",
            "up/repo/Main.kjb"
        ]
    );
    assert_eq!(files[0].bytes, b"<transformation/>");
    let codes: Vec<_> = report
        .entries()
        .iter()
        .map(|e| (e.level, e.source.as_str()))
        .collect();
    assert_eq!(
        codes,
        [
            (Level::Warning, "up/old.zip"),
            (Level::Info, "up/other.xml")
        ]
    );
}

/// Entries leaving the folder fail the whole archive.
#[test]
fn archive_escape() {
    let zip = zip_of(&[("../evil.ktr", b"<x/>")], CompressionMethod::Stored);
    let (r, _) = run(Source::new("u.zip", zip), Limits::default());
    assert!(
        matches!(r, Err(ImportError::UnsafePath { file, path }) if file == "u.zip" && path == "../evil.ktr")
    );
}

/// Broken archives are reported with the reader's message.
#[test]
fn broken_archive() {
    let (r, _) = run(Source::new("u.zip", "not a zip"), Limits::default());
    let e = r.expect_err("broken");
    assert!(matches!(e, ImportError::Archive { .. }), "{e:?}");
    assert!(e.detail().is_some());
}

/// File and byte limits hold, archives counted unpacked.
#[test]
fn limits() {
    let tight = Limits {
        max_files: 1,
        max_bytes: 1_000,
    };
    let zip = zip_of(
        &[("a.ktr", b"<x/>"), ("b.ktr", b"<x/>")],
        CompressionMethod::Stored,
    );
    let (r, _) = run(Source::new("u.zip", zip), tight);
    assert!(matches!(r, Err(ImportError::TooBig { what, .. }) if what == "more than 1 files"));
    let (r, _) = run(Source::new("a.ktr", vec![b' '; 1_001]), tight);
    assert!(matches!(r, Err(ImportError::TooBig { what, .. }) if what == "more than 1000 bytes"));
    // Small compressed, big unpacked.
    let zip = zip_of(&[("a.ktr", &[b' '; 50_000])], CompressionMethod::Deflated);
    let limits = Limits {
        max_files: 5,
        max_bytes: 10_000,
    };
    assert!(zip.len() < 10_000);
    let (r, _) = run(Source::new("u.zip", zip), limits);
    assert!(matches!(r, Err(ImportError::TooBig { .. })), "{r:?}");
    let (r, _) = run(
        Source::new("r.xml", EXPORT),
        Limits {
            max_files: 1,
            ..Limits::default()
        },
    );
    assert!(matches!(r, Err(ImportError::TooBig { .. })), "{r:?}");
    assert_eq!(Limits::default().max_files, 2_000);
}

/// Exports split into one file per definition, at its folder.
#[test]
fn repository_export() {
    let (r, _) = run(Source::new("dir/r.xml", EXPORT), Limits::default());
    let files = r.expect("ok");
    assert_eq!(paths_of(&files), ["dir/etl/Load.ktr", "dir/Main.kjb"]);
    let body = String::from_utf8(files[0].bytes.clone()).expect("utf8");
    assert!(body.starts_with("<transformation>") && body.ends_with("</transformation>"));
    let one = crate::import_file(&files[1].path, &files[1].bytes).expect("import");
    assert_eq!(one.files[0].path, "dir/main.workflow.yaml");
}

/// Exports with the wrong root, broken XML or escaping folders fail.
#[test]
fn bad_exports() {
    let (r, _) = run(Source::new("r.xml", "<config/>"), Limits::default());
    assert!(matches!(r, Err(ImportError::WrongRoot { .. })));
    let (r, _) = run(Source::new("r.xml", "<repository>"), Limits::default());
    assert!(matches!(r, Err(ImportError::Xml { .. })));
    let bad = "<repository><jobs><job><name>x</name><directory>/../..</directory></job></jobs></repository>";
    let (r, _) = run(Source::new("r.xml", bad), Limits::default());
    assert!(matches!(r, Err(ImportError::UnsafePath { .. })));
    let unnamed = "<repository><jobs><job/></jobs></repository>";
    let (r, _) = run(Source::new("r.xml", unnamed), Limits::default());
    assert_eq!(paths_of(&r.expect("ok")), ["job.kjb"]);
}

/// Only a `<repository>` root counts as an export.
#[test]
fn detects_exports() {
    assert!(is_repository(EXPORT.as_bytes()));
    assert!(is_repository(b"<repository\n>"));
    assert!(!is_repository(b"<repositoryx/>"));
    assert!(!is_repository(b"<config/>"));
    assert!(!is_repository(b"no xml"));
    assert!(!is_repository(b""));
}

/// Extensions are read in lowercase from the file name only.
#[test]
fn extensions() {
    assert_eq!(extension("a.b/C.ZIP").as_deref(), Some("zip"));
    assert_eq!(extension("a.b/c"), None);
}
