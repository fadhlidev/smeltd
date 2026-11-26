//! Unit tests of the file node helpers.

use serde_json::json;

use super::*;

/// Runs `f` on a context over `<step>{body}</step>` and returns the
/// config, finding messages and the reason it gave up, plus its result.
fn run<T>(
    body: &str,
    f: impl FnOnce(&mut Ctx<'_, '_>) -> T,
) -> (T, Value, Vec<String>, Option<String>) {
    let text = format!("<step>{body}</step>");
    let doc = crate::xml::parse("t", &text).expect("xml");
    let mut c = Ctx::new(doc.root_element());
    let out = f(&mut c);
    (
        out,
        serde_json::to_value(&c.config).expect("json"),
        c.findings.into_iter().map(|f| f.message).collect(),
        c.abandoned,
    )
}

/// Regular expressions that match plain names become patterns.
#[test]
fn globs() {
    for (re, out) in [
        (".*\\.csv", Some("*.csv")),
        ("^data-.+\\.txt$", Some("data-?*.txt")),
        ("a.b", Some("a?b")),
        ("x_1 2", Some("x_1 2")),
        ("[0-9]+\\.csv", None),
        ("a|b", None),
        ("a\\d", None),
        ("a\\*", None),
        ("", None),
        ("^$", None),
    ] {
        assert_eq!(glob(re).as_deref(), out, "{re}");
    }
}

/// Output names take the separate extension.
#[test]
fn output_files() {
    assert_eq!(output_file(" out/a ", Some(".csv")), "out/a.csv");
    assert_eq!(output_file("out/a", Some(" ")), "out/a");
    assert_eq!(output_file("out/a", None), "out/a");
    assert_eq!(
        output_file(
            "${Internal.Transformation.Filename.Directory}/o/${D}",
            Some("txt")
        ),
        "o/${D}.txt"
    );
}

/// One name, a folder with a mask, and every way to give up.
#[test]
fn input_files() {
    let (f, _, found, gone) = run(
        "<file><name>in/a.txt</name><filemask/><exclude_filemask>x</exclude_filemask>\
         <include_subfolders>Y</include_subfolders><name/></file>",
        input_file,
    );
    assert_eq!(f.as_deref(), Some("in/a.txt"));
    assert!(gone.is_none());
    assert_eq!(found.len(), 2);
    let (f, ..) = run(
        "<file><name>in/</name><filemask>.*\\.csv</filemask></file>",
        input_file,
    );
    assert_eq!(f.as_deref(), Some("in/*.csv"));
    for (body, why) in [
        ("", "reads no file"),
        ("<file><name/></file>", "reads no file"),
        ("<file><name>a</name><name>b</name></file>", "several files"),
        (
            "<file><name>in</name><filemask>[a-z]+</filemask></file>",
            "no file name pattern",
        ),
    ] {
        let (f, _, _, gone) = run(body, input_file);
        assert!(f.is_none());
        assert!(gone.expect(why).contains(why), "{why}");
    }
}

/// Field types, scales, formats, widths and the notes they leave.
#[test]
fn input_field_shapes() {
    let (out, _, found, gone) = run(
        "<fields><field><name>a</name><type>BigNumber</type><precision>2</precision>\
         <format>yyyy</format><length>4</length><nullif>x</nullif><ifnull>y</ifnull>\
         <repeat>Y</repeat></field>\
         <field><name>b</name><type>Odd</type><length>3</length></field><field/></fields>",
        |c| input_fields(c, true),
    );
    assert!(gone.is_none());
    assert_eq!(
        json!(out),
        json!([
            { "name": "a", "type": "big_number", "scale": 2, "format": { "mask": "%Y" }, "width": 4 },
            { "name": "b", "width": 3 },
        ])
    );
    assert_eq!(found.len(), 4, "{found:?}");
    let (out, _, found, _) = run(
        "<fields><field><name>a</name><trim_type>both</trim_type></field></fields>",
        |c| input_fields(c, false),
    );
    assert_eq!(json!(out), json!([{ "name": "a" }]));
    assert_eq!(found.len(), 1);
    for (body, why) in [
        ("<fields/>", "no fields"),
        (
            "<fields><field><name>a</name><length>-1</length></field></fields>",
            "has no length",
        ),
    ] {
        let (out, _, _, gone) = run(body, |c| input_fields(c, true));
        assert!(out.is_none());
        assert!(gone.expect(why).contains(why), "{why}");
    }
}

/// One ASCII character is kept; anything longer keeps the default.
#[test]
fn one_chars() {
    let (_, cfg, found, _) = run("<a>;</a><b>ab</b><c/>", |c| {
        one_char(c, "a", "x");
        one_char(c, "b", "y");
        one_char(c, "c", "z");
    });
    assert_eq!(cfg, json!({ "x": ";" }));
    assert_eq!(found.len(), 1);
}

/// Set flags and texts are reported, others not.
#[test]
fn dropped_settings() {
    let (_, _, found, _) = run("<a>Y</a><b>N</b><c>t</c><d/>", |c| {
        let n = c.node;
        drop_flags(c, n, &["a", "b"], "w");
        drop_texts(c, n, &["c", "d"], "w");
    });
    assert_eq!(found.len(), 2);
}
