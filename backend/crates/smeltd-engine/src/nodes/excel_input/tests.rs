//! Tests of `excel_input`: reading workbooks, error cells, and the config
//! checks.

use std::path::{Path, PathBuf};

use arrow_array::RecordBatch;
use arrow_schema::DataType;
use rust_xlsxwriter::{ExcelDateTime, Format, Formula, Workbook, Worksheet};
use serde_json::json;
use smeltd_core::Diagnostic;

use super::*;
use crate::nodes::file_read::tests::{col, temp_dir, text};
use crate::nodes::testing::{collect, config, io};
use crate::pipeline::{BATCH_ROWS, ERROR_CODE, ERROR_FIELD, ERROR_MESSAGE};

/// A sheet name and how to fill that sheet.
type SheetFill<'a> = (&'a str, &'a dyn Fn(&mut Worksheet));

/// Saves a workbook whose sheets are filled by `fill` (one closure per
/// sheet name) to `<temp>/<dir>/<name>`, in a fresh folder.
fn book(dir: &str, name: &str, sheets: &[SheetFill<'_>]) -> PathBuf {
    save(&temp_dir(&format!("excel-{dir}")).join(name), sheets)
}

/// Saves a workbook like [`book`] at `path`.
fn save(path: &Path, sheets: &[SheetFill<'_>]) -> PathBuf {
    let mut wb = Workbook::new();
    for (sheet, fill) in sheets {
        let ws = wb.add_worksheet();
        ws.set_name(*sheet).expect("sheet name");
        fill(ws);
    }
    std::fs::write(path, wb.save_to_buffer().expect("save")).expect("write");
    path.to_path_buf()
}

/// Writes a date (with a date format, so readers see a date) at `r`, `c`.
fn date(ws: &mut Worksheet, r: u32, c: u16, y: u16, m: u8, d: u8, h: u16) {
    let at = ExcelDateTime::from_ymd(y, m, d)
        .and_then(|t| t.and_hms(h, 0, 0))
        .expect("date");
    let f = Format::new().set_num_format("yyyy-mm-dd hh:mm");
    ws.write_datetime_with_format(r, c, &at, &f).expect("date");
}

/// Writes a header row of `names`.
fn header(ws: &mut Worksheet, names: &[&str]) {
    for (c, n) in names.iter().enumerate() {
        ws.write_string(0, c as u16, *n).expect("header");
    }
}

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    ExcelInput::build(config(v))
}

/// Runs a node built from `v` as a source.
async fn run(v: serde_json::Value) -> Result<Vec<RecordBatch>, Diagnostic> {
    collect(build(v).expect("build"), Vec::new()).await
}

/// Build error of `v`.
fn fails(v: serde_json::Value) -> Diagnostic {
    match build(v) {
        Ok(_) => panic!("should not build"),
        Err(d) => d,
    }
}

/// Fills a sheet of mixed cells: numbers, text, booleans, dates, blanks.
fn mixed(ws: &mut Worksheet) {
    header(ws, &["id", "name", "ok", "day", "amount"]);
    ws.write_number(1, 0, 1).expect("n");
    ws.write_string(1, 1, "Ann").expect("s");
    ws.write_boolean(1, 2, true).expect("b");
    date(ws, 1, 3, 2024, 1, 2, 0);
    ws.write_number(1, 4, 9.5).expect("n");
    ws.write_number(2, 0, 2).expect("n");
    ws.write_boolean(2, 2, false).expect("b");
    date(ws, 2, 3, 2024, 3, 4, 0);
    ws.write_string(2, 4, "12.25").expect("s");
    // Row 4 left blank: skipped.
    ws.write_number(4, 0, 3).expect("n");
}

/// Cells become typed fields; blank cells are null and blank rows skipped.
#[tokio::test]
async fn reads_typed_records() {
    let p = book("basic", "a.xlsx", &[("Data", &mixed)]);
    let out = run(json!({ "file": text(&p), "fields": [
        { "name": "id", "type": "integer" },
        { "name": "name" },
        { "name": "ok", "type": "boolean" },
        { "name": "day", "type": "date" },
        { "name": "amount", "type": "big_number", "scale": 2 }
    ] }))
    .await
    .expect("runs");
    assert_eq!(out.len(), 1);
    let b = &out[0];
    assert_eq!(b.schema().field(0).data_type(), &DataType::Int64);
    assert_eq!(col(b, 0), ["1", "2", "3"]);
    assert_eq!(col(b, 1), ["Ann", "null", "null"]);
    assert_eq!(col(b, 2), ["true", "false", "null"]);
    assert_eq!(col(b, 3), ["2024-01-02", "2024-03-04", "null"]);
    assert_eq!(col(b, 4), ["9.50", "12.25", "null"]);
}

/// Date-times read as timestamps; a date mask reads both text and date
/// cells.
#[tokio::test]
async fn dates_and_masks() {
    let fill = |ws: &mut Worksheet| {
        date(ws, 0, 0, 2024, 5, 6, 13);
        date(ws, 0, 1, 2024, 5, 6, 0);
        ws.write_string(1, 0, "2024-05-07T08:00:00Z").expect("s");
        ws.write_string(1, 1, "07/05/2024").expect("s");
    };
    let p = book("dates", "a.xlsx", &[("S", &fill)]);
    let out = run(json!({ "file": text(&p), "header": false, "fields": [
        { "name": "at", "type": "timestamp" },
        { "name": "day", "type": "date", "format": { "mask": "%d/%m/%Y" } }
    ] }))
    .await
    .expect("runs");
    assert_eq!(col(&out[0], 1), ["2024-05-06", "2024-05-07"]);
    let at = col(&out[0], 0);
    assert!(at[0].starts_with("2024-05-06T13:00:00"), "{at:?}");
    assert!(at[1].starts_with("2024-05-07T08:00:00"), "{at:?}");
}

/// Listed sheets are read in order, rows above the header skipped, the
/// file name field set, patterns read in name order, and big sheets sent
/// in full batches.
#[tokio::test]
async fn sheets_patterns_and_batches() {
    let many = |ws: &mut Worksheet| {
        header(ws, &["v"]);
        for r in 0..(BATCH_ROWS as u32 + 3) {
            ws.write_number(r + 1, 0, f64::from(r)).expect("n");
        }
    };
    let titled = |ws: &mut Worksheet| {
        ws.write_string(0, 0, "Report").expect("s");
        header_at(ws, 1);
        ws.write_number(2, 0, 7).expect("n");
    };
    /// Header on row `r`.
    fn header_at(ws: &mut Worksheet, r: u32) {
        ws.write_string(r, 0, "v").expect("s");
    }
    let dir = book("pattern", "b.xlsx", &[("One", &many), ("Two", &titled)]);
    save(
        &dir.with_file_name("a.xlsx"),
        &[("One", &titled), ("Two", &titled)],
    );
    std::fs::write(dir.with_file_name("skip.txt"), "x").expect("write");
    let out = run(json!({
        "file": text(&dir.with_file_name("*.xlsx")),
        "sheets": ["Two"],
        "skip_rows": 1,
        "file_name_field": "src",
        "fields": [{ "name": "v", "type": "integer" }]
    }))
    .await
    .expect("runs");
    let rows: Vec<usize> = out.iter().map(RecordBatch::num_rows).collect();
    assert_eq!(rows, [1, 1]);
    assert!(col(&out[0], 1)[0].ends_with("a.xlsx"));
    assert!(col(&out[1], 1)[0].ends_with("b.xlsx"));
    let out = run(json!({
        "file": text(&dir),
        "sheets": ["Two", "One"],
        "fields": [{ "name": "v" }]
    }))
    .await
    .expect("runs");
    let rows: Vec<usize> = out.iter().map(RecordBatch::num_rows).collect();
    assert_eq!(rows, [2, BATCH_ROWS, 3]);
    assert_eq!(
        col(&out[0], 0),
        ["v", "7"],
        "only the first row is a header"
    );
}

/// A sheet starting past column A still matches fields from column A,
/// and its header is the first row with a value, past blank rows; an
/// empty sheet sends nothing.
#[tokio::test]
async fn offset_and_empty_sheets() {
    let offset = |ws: &mut Worksheet| {
        ws.write_blank(1, 1, &Format::new().set_bold())
            .expect("blank");
        ws.write_string(2, 1, "b").expect("s");
        ws.write_number(4, 1, 5).expect("n");
    };
    let p = book("offset", "a.xlsx", &[("S", &offset), ("E", &|_| {})]);
    let fields = json!([{ "name": "a" }, { "name": "b", "type": "integer" }]);
    let out = run(json!({ "file": text(&p), "fields": fields }))
        .await
        .expect("runs");
    assert_eq!(col(&out[0], 0), ["null"]);
    assert_eq!(col(&out[0], 1), ["5"]);
    let out = run(json!({ "file": text(&p), "skip_rows": 3, "header": false, "fields": fields }))
        .await
        .expect("runs");
    assert_eq!(col(&out[0], 1), ["5"], "skip_rows counts from row 1");
    let out = run(json!({ "file": text(&p), "sheets": ["E"], "fields": [{ "name": "a" }] }))
        .await
        .expect("runs");
    assert!(out.is_empty());
}

/// Fills a sheet with a good row, an error cell, a bad value and a good row.
fn errors(ws: &mut Worksheet) {
    header(ws, &["n", "d"]);
    ws.write_number(1, 0, 1).expect("n");
    ws.write_number(2, 0, 2).expect("n");
    ws.write_formula(2, 1, Formula::new("=1/0").set_result("#DIV/0!"))
        .expect("f");
    ws.write_string(3, 0, "zz").expect("s");
    ws.write_number(4, 0, 4).expect("n");
}

/// With an error link, error cells and bad values go there; the rest go on.
#[tokio::test]
async fn bad_records_go_to_error_link() {
    let p = book("rej", "a.xlsx", &[("S", &errors)]);
    let node = build(json!({ "file": text(&p), "fields": [
        { "name": "n", "type": "integer" }, { "name": "d" }
    ] }))
    .expect("build");
    let (mut io, out) = io(None);
    let (etx, erx) = async_channel::bounded(8);
    io.output.connect_error(vec![etx]);
    node.run(io).await.expect("runs");
    assert_eq!(col(&out.try_recv().expect("good"), 0), ["1", "4"]);
    let bad = erx.try_recv().expect("rejected");
    let s = bad.schema();
    let at = |n: &str| s.index_of(n).expect("error field");
    assert_eq!(col(&bad, 0), ["2", "zz"]);
    assert_eq!(col(&bad, at(ERROR_CODE)), ["bad_cell", "bad_value"]);
    assert_eq!(col(&bad, at(ERROR_FIELD)), ["d", "n"]);
    let msg = &col(&bad, at(ERROR_MESSAGE))[0];
    assert!(msg.starts_with("Cell B3 of sheet \"S\" in \""), "{msg}");
    assert!(msg.ends_with("a.xlsx\" holds the error #DIV/0!"), "{msg}");
}

/// Without an error link an error cell fails the node; so do files that
/// aren't workbooks, missing sheets and missing files.
#[tokio::test]
async fn run_failures() {
    let p = book("fail", "a.xlsx", &[("Data", &errors)]);
    let fields = json!([{ "name": "n" }, { "name": "d" }]);
    let d = run(json!({ "file": text(&p), "fields": fields }))
        .await
        .expect_err("error cell");
    assert!(d.summary.contains("#DIV/0!"), "{d:?}");
    let d = run(json!({ "file": text(&p), "sheets": ["Date"], "fields": fields }))
        .await
        .expect_err("no sheet");
    assert!(
        d.summary
            .ends_with("has no sheet \"Date\". Did you mean \"Data\"?"),
        "{d:?}"
    );
    assert_eq!(d.detail.as_deref(), Some("sheets: Data"));
    let at = d.location.path.as_ref().map(ToString::to_string);
    assert_eq!(at.as_deref(), Some("sheets[0]"));
    let junk = p.with_file_name("junk.xlsx");
    std::fs::write(&junk, "not a workbook").expect("write");
    let d = run(json!({ "file": text(&junk), "fields": fields }))
        .await
        .expect_err("junk");
    assert!(
        d.summary
            .ends_with("junk.xlsx\" can't be read as a workbook."),
        "{d:?}"
    );
    let d = run(json!({ "file": text(&p.with_file_name("gone.xlsx")), "fields": fields }))
        .await
        .expect_err("missing");
    assert!(d.summary.contains("gone.xlsx"), "{d:?}");
}

/// Config problems are caught at build, pointed at their key.
#[test]
fn config_checks() {
    let at = |d: &Diagnostic| d.location.path.as_ref().map(ToString::to_string);
    let f = json!([{ "name": "a" }]);
    let d = fails(json!({ "file": " ", "fields": f }));
    assert_eq!(at(&d).as_deref(), Some("file"));
    let d = fails(json!({ "file": "a.xlsx", "sheets": ["x", " "], "fields": f }));
    assert_eq!(
        (d.summary.as_str(), at(&d).as_deref()),
        ("A sheet needs a name.", Some("sheets[1]"))
    );
    let d = fails(json!({ "file": "a.xlsx", "sheets": ["x", "x"], "fields": f }));
    assert_eq!(d.summary, "Sheet \"x\" is listed twice.");
    let d = fails(json!({ "file": "a.xlsx", "fields": [] }));
    assert_eq!(at(&d).as_deref(), Some("fields"));
    let d = fails(json!({ "file": "a.xlsx", "file_name_field": "a", "fields": f }));
    assert_eq!(at(&d).as_deref(), Some("file_name_field"));
    let d = fails(json!({ "file": "a.xlsx", "fields": [
        { "name": "a" }, { "name": "n", "type": "number", "format": { "decimal": "," } }
    ] }));
    assert_eq!(at(&d).as_deref(), Some("fields[1].format"));
    assert!(d.summary.contains("\"n\" is a number"), "{d:?}");
    let d = fails(json!({ "file": "a.xlsx", "fields": [
        { "name": "d", "type": "date", "format": { "mask": "%Q" } }
    ] }));
    assert_eq!(at(&d).as_deref(), Some("fields[0].format.mask"));
}
