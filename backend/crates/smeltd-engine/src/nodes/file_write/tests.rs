//! Tests of the shared file-writing machinery.

use std::io::Read;
use std::path::Path;

use flate2::read::MultiGzDecoder;

use super::*;
use crate::nodes::file_read::tests::temp_dir;

/// [`super::create`] for the local file `path`.
async fn create(
    file: &str,
    path: &Path,
    options: WriteOptions,
) -> Result<(Sink, bool), Diagnostic> {
    super::create(file, &Place::Local(path.to_path_buf()), options).await
}

/// Options with `charset`, no gzip, replacing.
fn opts(charset: Charset) -> WriteOptions {
    WriteOptions {
        charset,
        gzip: false,
        append: false,
    }
}

/// Files in `dir`, sorted.
fn listing(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .expect("dir")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// Character set names map to the right writer, unknown ones point at
/// `encoding`.
#[test]
fn parses_charsets() {
    assert_eq!(Charset::parse(" utf-8 ").expect("utf8"), Charset::Utf8);
    assert_eq!(
        Charset::parse("UTF-16LE").expect("le"),
        Charset::Utf16 { little: true }
    );
    assert_eq!(
        Charset::parse("utf-16be").expect("be"),
        Charset::Utf16 { little: false }
    );
    assert_eq!(
        Charset::parse("latin1").expect("latin1"),
        Charset::Other(encoding_rs::WINDOWS_1252)
    );
    let d = Charset::parse("klingon").expect_err("unknown");
    assert!(d.summary.contains("klingon"), "{}", d.summary);
    assert_eq!(d.location.path, Some(KeyPath::root().key("encoding")));
}

/// A new file appears only once finished, in missing folders, and
/// replaces an old one; no temporary file stays.
#[tokio::test]
async fn new_file_appears_on_finish() {
    let dir = temp_dir("write-new");
    let path = dir.join("sub").join("out.txt");
    std::fs::create_dir_all(dir.join("sub")).expect("dir");
    std::fs::write(&path, "old").expect("old");
    let (mut sink, fresh) = create("out.txt", &path, opts(Charset::Utf8))
        .await
        .expect("open");
    assert!(fresh, "replacing starts empty");
    sink.write("héllo\n").await.expect("write");
    sink.write("").await.expect("nothing");
    assert_eq!(std::fs::read_to_string(&path).expect("old"), "old");
    sink.finish().await.expect("finish");
    assert_eq!(std::fs::read_to_string(&path).expect("new"), "héllo\n");
    assert_eq!(listing(&dir.join("sub")), ["out.txt"]);

    let deep = dir.join("a").join("b").join("c.txt");
    let (sink, _) = create("c.txt", &deep, opts(Charset::Utf8))
        .await
        .expect("open");
    sink.finish().await.expect("empty file");
    assert_eq!(std::fs::read(&deep).expect("made"), b"");
}

/// A sink dropped before finishing (failure, cancelled run) leaves the
/// old file alone and no temporary file.
#[tokio::test]
async fn dropped_sink_leaves_nothing() {
    let dir = temp_dir("write-drop");
    let path = dir.join("out.txt");
    std::fs::write(&path, "old").expect("old");
    let (mut sink, _) = create("out.txt", &path, opts(Charset::Utf8))
        .await
        .expect("open");
    sink.write("half").await.expect("write");
    drop(sink);
    assert_eq!(std::fs::read_to_string(&path).expect("old"), "old");
    assert_eq!(listing(&dir), ["out.txt"]);
}

/// Appending adds to the end in place and says whether a header is due.
#[tokio::test]
async fn appends_in_place() {
    let dir = temp_dir("write-append");
    let path = dir.join("log.txt");
    let options = WriteOptions {
        append: true,
        ..opts(Charset::Utf8)
    };
    let (mut sink, fresh) = create("log.txt", &path, options).await.expect("open");
    assert!(fresh, "missing file starts empty");
    sink.write("a\n").await.expect("write");
    sink.finish().await.expect("finish");
    let (mut sink, fresh) = create("log.txt", &path, options).await.expect("open");
    assert!(!fresh, "file has content");
    sink.write("b\n").await.expect("write");
    // Finished, not dropped: bytes are only sure to reach the file on close.
    sink.finish().await.expect("finish");
    assert_eq!(std::fs::read_to_string(&path).expect("read"), "a\nb\n");
    std::fs::write(&path, "").expect("empty");
    let (_, fresh) = create("log.txt", &path, options).await.expect("open");
    assert!(fresh, "empty file starts empty");
}

/// Text goes out in the chosen character set; characters it lacks fail.
#[tokio::test]
async fn encodes_text() {
    let dir = temp_dir("write-enc");
    for (label, want) in [
        ("windows-1252", vec![b'c', 0xE9]),
        ("UTF-16LE", vec![b'c', 0, 0xE9, 0]),
        ("UTF-16BE", vec![0, b'c', 0, 0xE9]),
    ] {
        let path = dir.join(format!("{label}.txt"));
        let (mut sink, _) = create("f", &path, opts(Charset::parse(label).expect("set")))
            .await
            .expect("open");
        sink.write("cé").await.expect("write");
        sink.finish().await.expect("finish");
        assert_eq!(std::fs::read(&path).expect("read"), want, "{label}");
    }
    let path = dir.join("bad.txt");
    let (mut sink, _) = create(
        "bad.txt",
        &path,
        opts(Charset::parse("latin1").expect("set")),
    )
    .await
    .expect("open");
    let d = sink.write("ok €x ✓").await.expect_err("no check mark");
    assert!(d.summary.contains("\"✓\""), "{}", d.summary);
    assert!(d.summary.contains("windows-1252"), "{}", d.summary);
    drop(sink);
    assert!(!path.exists(), "failed file never appears");
}

/// Long text grows the encode buffer as needed.
#[test]
fn encode_grows_buffer() {
    let mut e = encoding_rs::WINDOWS_1252.new_encoder();
    let text = "é".repeat(10_000);
    let out = encode(&mut e, &text, "f", encoding_rs::WINDOWS_1252).expect("fits");
    assert_eq!(out, vec![0xE9; 10_000]);
}

/// Gzip output decompresses to what was written, also when appended as a
/// second member.
#[tokio::test]
async fn gzips() {
    let dir = temp_dir("write-gz");
    let path = dir.join("out.gz");
    let options = WriteOptions {
        gzip: true,
        append: true,
        ..opts(Charset::Utf8)
    };
    for part in ["one\n", "two\n"] {
        let (mut sink, _) = create("out.gz", &path, options).await.expect("open");
        sink.write(&part.repeat(1000)).await.expect("write");
        sink.finish().await.expect("finish");
    }
    let mut text = String::new();
    MultiGzDecoder::new(std::fs::File::open(&path).expect("open"))
        .read_to_string(&mut text)
        .expect("gunzip");
    assert_eq!(text, "one\n".repeat(1000) + "two\n".repeat(1000).as_str());
}

/// Raw bytes skip the character set but still go through gzip.
#[tokio::test]
async fn writes_raw_bytes() {
    let dir = temp_dir("write-raw");
    let path = dir.join("out.bin");
    let little = Charset::Utf16 { little: true };
    let (mut sink, _) = create("out.bin", &path, opts(little)).await.expect("open");
    sink.write_bytes(vec![0, 159, 146, 150])
        .await
        .expect("bytes");
    sink.write_bytes(Vec::new()).await.expect("nothing");
    sink.finish().await.expect("finish");
    assert_eq!(std::fs::read(&path).expect("read"), [0, 159, 146, 150]);

    let options = WriteOptions {
        gzip: true,
        ..opts(Charset::Utf8)
    };
    let (mut sink, _) = create("out.bin", &path, options).await.expect("open");
    sink.write_bytes(b"abc".repeat(1000)).await.expect("bytes");
    sink.finish().await.expect("finish");
    let mut back = Vec::new();
    MultiGzDecoder::new(std::fs::File::open(&path).expect("open"))
        .read_to_end(&mut back)
        .expect("gunzip");
    assert_eq!(back, b"abc".repeat(1000));
}

/// Names that aren't files, and folders in the way, are reported.
#[tokio::test]
async fn bad_targets() {
    let dir = temp_dir("write-bad");
    let Err(d) = create("x", &dir, opts(Charset::Utf8)).await else {
        panic!("a folder")
    };
    assert!(d.summary.contains("is a folder"), "{}", d.summary);
    let Err(d) = create("/", Path::new("/"), opts(Charset::Utf8)).await else {
        panic!("root")
    };
    assert!(d.summary.contains("doesn't name a file"), "{}", d.summary);
    std::fs::write(dir.join("plain"), "x").expect("file");
    // The storage may open lazily, so the failure can come at the end.
    let target = dir.join("plain").join("out.txt");
    let d = match create("plain/out.txt", &target, opts(Charset::Utf8)).await {
        Err(d) => d,
        Ok((sink, _)) => sink.finish().await.expect_err("a file as folder"),
    };
    assert!(d.summary.contains("write"), "{}", d.summary);
}

/// Storage errors get a user-facing summary per kind.
#[test]
fn storage_errors() {
    let e = |k| opendal::Error::new(k, "boom");
    assert!(
        write_problem("f", &e(ErrorKind::PermissionDenied))
            .summary
            .starts_with("Not allowed")
    );
    assert!(
        write_problem("f", &e(ErrorKind::IsADirectory))
            .summary
            .contains("folder")
    );
    assert!(
        write_problem("f", &e(ErrorKind::Unexpected))
            .summary
            .starts_with("Can't write")
    );
    let d = gzip_failed("f", &std::io::Error::other("x"));
    assert!(d.summary.contains("compress"));
}
