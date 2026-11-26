//! Tests of `smeltd import`.

use std::path::PathBuf;

use crate::cli::Command;
use crate::commands::testing::capture;
use crate::exit;

/// A clean pipeline source: every step converts.
const CLEAN: &str = "<transformation><info><name>Clean</name></info>\
    <order><hop><from>a</from><to>b</to></hop></order>\
    <step><name>a</name><type>RowGenerator</type><limit>2</limit></step>\
    <step><name>b</name><type>Dummy</type></step></transformation>";

/// A source with a step that has no counterpart.
const PLACEHOLDER: &str =
    "<transformation><step><name>x</name><type>Nope</type></step></transformation>";

/// Fresh folder holding `name` with `src`; returns (folder, file).
fn setup(tag: &str, name: &str, src: &str) -> (PathBuf, PathBuf) {
    let dir = std::env::temp_dir().join(format!("smeltd-cli-import-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("dir");
    let file = dir.join(name);
    std::fs::write(&file, src).expect("write");
    (dir, file)
}

/// `import` command for `input` into `out`.
fn cmd(input: PathBuf, out: PathBuf, dry_run: bool, overwrite: bool, json: bool) -> Command {
    Command::Import {
        inputs: vec![input],
        out,
        dry_run,
        overwrite,
        json,
        max_files: 2_000,
        max_bytes: 1 << 28,
    }
}

/// A clean import writes a valid file, exits 0 and refuses to overwrite
/// unless asked.
#[tokio::test]
async fn clean_import_writes() {
    let (dir, file) = setup("clean", "Clean One.ktr", CLEAN);
    let out = dir.join("out");
    let (r, stdout, _) = capture(cmd(file.clone(), out.clone(), false, false, false)).await;
    assert_eq!(exit::code(&r), 0, "{r:?}");
    let written = out.join("clean_one.pipeline.yaml");
    assert!(stdout.contains("wrote  "), "{stdout}");
    assert!(
        stdout.contains("2 converted, 0 placeholders, 0 warnings"),
        "{stdout}"
    );
    let content = std::fs::read_to_string(&written).expect("written");
    assert!(content.contains("type: generate_records"), "{content}");

    let (r, _, _) = capture(cmd(file.clone(), out.clone(), false, false, false)).await;
    assert_eq!(exit::code(&r), 1);
    assert!(format!("{:#}", r.expect_err("exists")).contains("--overwrite"));
    let (r, _, _) = capture(cmd(file, out, false, true, false)).await;
    assert_eq!(exit::code(&r), 0, "{r:?}");
}

/// Placeholders exit 2; a dry run writes nothing; JSON has files and report.
#[tokio::test]
async fn placeholder_dry_run_json() {
    let (dir, file) = setup("ph", "p.ktr", PLACEHOLDER);
    let out = dir.join("out");
    let (r, stdout, _) = capture(cmd(file.clone(), out.clone(), true, false, false)).await;
    assert_eq!(exit::code(&r), 2);
    assert!(stdout.contains("would write  "), "{stdout}");
    assert!(stdout.contains("warning: Became a placeholder"), "{stdout}");
    assert!(stdout.contains("--> p.ktr (step \"x\", now x)"), "{stdout}");
    assert!(stdout.contains("cause: Nope"), "{stdout}");
    assert!(stdout.contains("1 placeholder, 1 warning"), "{stdout}");
    assert!(!out.exists());

    let (r, stdout, _) = capture(cmd(file, out.clone(), true, false, true)).await;
    assert_eq!(exit::code(&r), 2);
    let v: serde_json::Value = serde_json::from_str(&stdout).expect("json");
    assert_eq!(v["written"], false);
    assert_eq!(v["files"][0]["path"], "p.pipeline.yaml");
    assert_eq!(v["files"][0]["kind"], "pipeline");
    assert_eq!(v["report"][0]["code"], "placeholder");
}

/// Missing files, unknown kinds and broken XML fail with exit 1.
#[tokio::test]
async fn unreadable_input() {
    let (dir, bad) = setup("bad", "b.ktr", "<transformation>");
    let (r, _, _) = capture(cmd(dir.join("gone.ktr"), dir.clone(), true, false, false)).await;
    assert_eq!(exit::code(&r), 1);
    let (r, _, _) = capture(cmd(bad, dir.clone(), true, false, false)).await;
    assert_eq!(exit::code(&r), 1);
    let msg = format!("{:#}", r.expect_err("xml"));
    assert!(
        msg.contains("not valid XML") && msg.contains("cause:"),
        "{msg}"
    );
    let txt = dir.join("a.txt");
    std::fs::write(&txt, "x").expect("write");
    let (r, _, _) = capture(cmd(txt, dir, true, false, false)).await;
    assert_eq!(exit::code(&r), 1);
}

/// Report lines without a step or id, and errors, print as expected.
#[test]
fn entry_lines() {
    use smeltd_import_pentaho::{Code, Entry, Level};
    let mut out = Vec::new();
    super::entry(
        &Entry::new(Level::Error, Code::Skipped, "a.ktr", "m"),
        &mut out,
    )
    .expect("entry");
    super::entry(
        &Entry::new(Level::Info, Code::Converted, "a.ktr", "n").step("s"),
        &mut out,
    )
    .expect("entry");
    assert_eq!(
        String::from_utf8(out).expect("utf8"),
        "error: m\n  --> a.ktr\ninfo: n\n  --> a.ktr (step \"s\")\n"
    );
}

/// Folders, archives and several inputs import together; references
/// between them resolve.
#[tokio::test]
async fn folders_and_archives() {
    let (dir, _) = setup("many", "skip.txt", "x");
    let src = dir.join("src");
    std::fs::create_dir_all(src.join("etl")).expect("dir");
    std::fs::create_dir_all(src.join(".hidden")).expect("dir");
    std::fs::write(src.join("etl/Clean.ktr"), CLEAN).expect("write");
    std::fs::write(src.join(".hidden/x.ktr"), CLEAN).expect("write");
    std::fs::write(src.join("notes.txt"), "x").expect("write");
    let job = "<job><name>Main</name><entries>\
        <entry><name>Start</name><type>SPECIAL</type><start>Y</start></entry>\
        <entry><name>p</name><type>TRANS</type><filename>Clean.ktr</filename></entry>\
        </entries><hops><hop><from>Start</from><to>p</to><enabled>Y</enabled>\
        <unconditional>Y</unconditional></hop></hops></job>";
    std::fs::write(src.join("main.kjb"), job).expect("write");
    let out = dir.join("out");
    let (r, stdout, _) = capture(cmd(src.clone(), out.clone(), false, false, false)).await;
    assert_eq!(exit::code(&r), 0, "{r:?}\n{stdout}");
    let main = std::fs::read_to_string(out.join("main.workflow.yaml")).expect("main");
    assert!(main.contains("pipeline: etl/clean.pipeline.yaml"), "{main}");
    assert!(out.join("etl/clean.pipeline.yaml").exists());
    assert!(!out.join(".hidden").exists());

    let empty = dir.join("empty");
    std::fs::create_dir_all(&empty).expect("dir");
    let (r, _, _) = capture(cmd(empty, out.clone(), true, false, false)).await;
    assert_eq!(exit::code(&r), 1);
    assert!(format!("{:#}", r.expect_err("empty")).contains("No .ktr or .kjb files"));
}

/// The byte limit stops reading before a file is loaded.
#[tokio::test]
async fn byte_limit() {
    let (dir, file) = setup("limit", "c.ktr", CLEAN);
    let c = Command::Import {
        inputs: vec![file],
        out: dir.join("out"),
        dry_run: true,
        overwrite: false,
        json: false,
        max_files: 10,
        max_bytes: 10,
    };
    let (r, _, _) = capture(c).await;
    assert_eq!(exit::code(&r), 1);
    assert!(format!("{:#}", r.expect_err("big")).contains("too big to import"));
}

/// Connection files are checked as connections, not as definitions.
#[tokio::test]
async fn checks_connections() {
    let src = "<transformation><connection><name>db</name><type>POSTGRESQL</type>\
        <server>h</server><database>d</database><username>u</username>\
        <password>Encrypted 2be98afc86aa7f2e4cb79ce10df90acde</password></connection>\
        <step><name>a</name><type>Dummy</type></step></transformation>";
    let (dir, file) = setup("conn", "c.ktr", src);
    let (r, stdout, stderr) = capture(cmd(file, dir.join("out"), true, false, false)).await;
    assert!(stdout.contains("connections/db.yaml"), "{stdout}");
    assert!(!stderr.contains("error"), "{stderr}");
    assert_eq!(exit::code(&r), 2, "{r:?}");
}
