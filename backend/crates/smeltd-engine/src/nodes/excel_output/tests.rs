//! Tests of `excel_output`: cell types, header, field selection, append,
//! sheet limits, and failures. Workbooks are read back with calamine.

use std::path::Path;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array,
    RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use calamine::{Data, Reader as _, open_workbook_auto};
use serde_json::{Value, json};
use smeltd_core::Diagnostic;

use super::*;
use crate::nodes::file_read::tests::{temp_dir, text};
use crate::nodes::testing::{collect, config, replans};
use crate::types::TIMESTAMP_TZ;

/// Two records: id, name (one null), price, day.
fn batch() -> RecordBatch {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("price", DataType::Float64, true),
        Field::new("day", DataType::Date32, true),
    ]);
    let cols: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![1, 2])),
        Arc::new(StringArray::from(vec![Some("Ann"), None])),
        Arc::new(Float64Array::from(vec![1234.5, 0.25])),
        Arc::new(Date32Array::from(vec![19723, 19724])),
    ];
    RecordBatch::try_new(Arc::new(schema), cols).expect("batch")
}

/// Builds from JSON.
fn build(v: Value) -> Result<Box<dyn Node>, Diagnostic> {
    ExcelOutput::build(config(v))
}

/// Config `extra` writing to `path`.
fn cfg(path: &Path, extra: Value) -> Value {
    let mut v = json!({ "file": text(path) });
    v.as_object_mut()
        .expect("object")
        .extend(extra.as_object().expect("object").clone());
    v
}

/// Every sheet of the workbook at `path` as rows of cell text (`""` for
/// empty), dates as `date:<serial>`.
fn read(path: &Path) -> Vec<(String, Vec<Vec<String>>)> {
    let mut book = open_workbook_auto(path).expect("workbook");
    book.sheet_names()
        .into_iter()
        .map(|name| {
            let range = book.worksheet_range(&name).expect("sheet");
            let rows = range.rows().map(|r| r.iter().map(show).collect()).collect();
            (name, rows)
        })
        .collect()
}

/// A cell as test text.
fn show(d: &Data) -> String {
    match d {
        Data::DateTime(t) => format!("date:{}", t.as_f64()),
        Data::Float(f) => format!("n:{f}"),
        Data::Int(i) => format!("n:{i}"),
        Data::Bool(b) => format!("b:{b}"),
        other => other.to_string(),
    }
}

/// Runs `extra` on `input`, writing `<dir>/out.xlsx`; returns the path and
/// the forwarded batches.
async fn write(
    dir: &str,
    extra: Value,
    input: Vec<RecordBatch>,
) -> (std::path::PathBuf, Vec<RecordBatch>) {
    let path = temp_dir(&format!("xout-{dir}")).join("out.xlsx");
    let out = collect(build(cfg(&path, extra)).expect("build"), input)
        .await
        .expect("runs");
    (path, out)
}

/// Defaults: header row, typed cells, empty cell for null, one sheet;
/// records go on unchanged and incoming columns are shared.
#[tokio::test]
async fn writes_typed_cells() {
    let input = batch();
    let (path, out) = write("typed", json!({}), vec![input.clone(), batch()]).await;
    assert_eq!(out.len(), 2);
    for (a, b) in out[0].columns().iter().zip(input.columns()) {
        assert!(Arc::ptr_eq(a, b));
    }
    let sheets = read(&path);
    assert_eq!(sheets.len(), 1);
    assert_eq!(sheets[0].0, "Sheet1");
    let row = |i: &str, n: &str, p: &str, d: &str| -> Vec<String> {
        [i, n, p, d].map(str::to_owned).to_vec()
    };
    assert_eq!(
        sheets[0].1,
        [
            row("id", "name", "price", "day"),
            row("n:1", "Ann", "n:1234.5", "date:45292"),
            row("n:2", "", "n:0.25", "date:45293"),
            row("n:1", "Ann", "n:1234.5", "date:45292"),
            row("n:2", "", "n:0.25", "date:45293"),
        ]
    );
}

/// Booleans, timestamps (UTC, milliseconds kept), decimals, binary as hex,
/// NaN and infinity as text.
#[tokio::test]
async fn value_types() {
    let schema = Schema::new(vec![
        Field::new("ok", DataType::Boolean, true),
        Field::new(
            "at",
            DataType::Timestamp(TimeUnit::Microsecond, Some(TIMESTAMP_TZ.into())),
            true,
        ),
        Field::new("big", DataType::Decimal128(38, 2), true),
        Field::new("raw", DataType::Binary, true),
        Field::new("f", DataType::Float64, true),
    ]);
    // 2024-01-01T12:00:00.500Z
    let at = 1_704_110_400_500_000;
    let cols: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
        Arc::new(TimestampMicrosecondArray::from(vec![at, at, at]).with_timezone(TIMESTAMP_TZ)),
        Arc::new(
            Decimal128Array::from(vec![12_345, -5, 0])
                .with_precision_and_scale(38, 2)
                .expect("decimal"),
        ),
        Arc::new(BinaryArray::from(vec![&b"\x01\xab"[..], b"", b"z"])),
        Arc::new(Float64Array::from(vec![
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ])),
    ];
    let b = RecordBatch::try_new(Arc::new(schema), cols).expect("batch");
    let (path, _) = write("types", json!({ "header": false }), vec![b]).await;
    let rows = &read(&path)[0].1;
    assert_eq!(
        rows[0],
        [
            "b:true",
            "date:45292.500005787035",
            "n:123.45",
            "01ab",
            "NAN"
        ]
    );
    assert_eq!(rows[1][0], "");
    assert_eq!(rows[1][2..], ["n:-0.05", "", "INF"]);
    assert_eq!(rows[2][2..], ["n:0", "7a", "-INF"]);
}

/// `fields` picks, orders, renames and formats; `sheet` names the sheet.
#[tokio::test]
async fn picks_renames_and_formats() {
    let (path, _) = write(
        "pick",
        json!({ "sheet": "Sales", "fields": [
            { "name": "day", "format": { "mask": "%d/%m/%Y" } },
            { "name": "id", "key": "Number" }
        ] }),
        vec![batch()],
    )
    .await;
    let sheets = read(&path);
    assert_eq!(sheets[0].0, "Sales");
    assert_eq!(
        sheets[0].1,
        [
            ["day", "Number"],
            ["01/01/2024", "n:1"],
            ["02/01/2024", "n:2"]
        ]
    );
}

/// No records: the file still appears, with the header of `fields` when
/// listed, else empty.
#[tokio::test]
async fn no_records() {
    let (path, _) = write(
        "none",
        json!({ "fields": [{ "name": "a", "key": "A" }, { "name": "b" }] }),
        vec![],
    )
    .await;
    assert_eq!(read(&path)[0].1, [["A", "b"]]);
    let (path, _) = write("none-all", json!({}), vec![]).await;
    assert_eq!(read(&path)[0].1, Vec::<Vec<String>>::new());
}

/// Plan follows the incoming fields.
#[tokio::test]
async fn replans_on_new_fields() {
    let path = temp_dir("xout-replan").join("out.xlsx");
    let node = build(cfg(
        &path,
        json!({ "header": false, "fields": [{ "name": "id" }] }),
    ))
    .expect("build");
    replans(node, batch()).await;
    assert_eq!(read(&path)[0].1.len(), 6);
}

/// Append keeps the values of every sheet, goes under the last used row
/// without a second header, adds a missing sheet, and starts fresh when
/// the file is missing.
#[tokio::test]
async fn appends_under_old_rows() {
    let dir = temp_dir("xout-append");
    let path = dir.join("out.xlsx");
    let run = |extra: Value, input: Vec<RecordBatch>| {
        let node = build(cfg(&path, extra)).expect("build");
        async move { collect(node, input).await.expect("runs") }
    };
    let pick = json!([{ "name": "id" }, { "name": "day" }]);
    run(json!({ "append": true, "fields": pick }), vec![batch()]).await;
    run(json!({ "append": true, "fields": pick }), vec![batch()]).await;
    run(
        json!({ "append": true, "sheet": "More", "fields": [{ "name": "name" }] }),
        vec![batch()],
    )
    .await;
    let sheets = read(&path);
    assert_eq!(sheets.len(), 2);
    assert_eq!(
        sheets[0].1,
        [
            ["id", "day"],
            ["n:1", "date:45292"],
            ["n:2", "date:45293"],
            ["n:1", "date:45292"],
            ["n:2", "date:45293"],
        ]
    );
    // The last record's name is null: an empty row shows as no row.
    assert_eq!(sheets[1].0, "More");
    assert_eq!(sheets[1].1, [["name"], ["Ann"]]);
}

/// Old cells of every type survive an append; a sheet starting below or
/// right of A1 keeps its place.
#[tokio::test]
async fn append_keeps_old_values() {
    let dir = temp_dir("xout-keep");
    let path = dir.join("out.xlsx");
    let mut wb = rust_xlsxwriter::Workbook::new();
    let ws = wb.add_worksheet();
    ws.set_name("Old").expect("name");
    ws.write_string(2, 1, "text").expect("cell");
    ws.write_number(2, 2, 2.5).expect("cell");
    ws.write_boolean(2, 3, true).expect("cell");
    let when = rust_xlsxwriter::ExcelDateTime::from_ymd(2024, 1, 1)
        .and_then(|d| d.and_hms(6, 0, 0))
        .expect("date");
    let f = rust_xlsxwriter::Format::new().set_num_format("yyyy-mm-dd");
    ws.write_datetime_with_format(3, 1, &when, &f)
        .expect("cell");
    ws.write_formula(
        3,
        2,
        rust_xlsxwriter::Formula::new("=1/0").set_result("#DIV/0!"),
    )
    .expect("cell");
    std::fs::write(&path, wb.save_to_buffer().expect("save")).expect("write");
    let node = build(cfg(
        &path,
        json!({ "append": true, "sheet": "Old", "fields": [{ "name": "id" }] }),
    ))
    .expect("build");
    collect(node, vec![batch()]).await.expect("runs");
    let rows = &read(&path)[0].1;
    // Old cells keep their place (from B3); the records go in column A
    // under the last used row, so the read range now starts at A3.
    assert_eq!(rows[0], ["", "text", "n:2.5", "b:true"]);
    assert_eq!(rows[1][..3], ["", "date:45292.25", "#DIV/0!"]);
    assert_eq!(rows[2][0], "n:1");
    assert_eq!(rows[3][0], "n:2");
    assert_eq!(rows.len(), 4);
}

/// `compression_level` changes only the file size: every level holds the
/// same cells, and the fastest level gives the biggest file.
#[tokio::test]
async fn compression_level_trades_size_for_speed() {
    let many = || {
        let rows = 300;
        let schema = Schema::new(vec![Field::new("name", DataType::Utf8, false)]);
        let names = StringArray::from_iter_values((0..rows).map(|i| format!("name {i} alpha")));
        RecordBatch::try_new(Arc::new(schema), vec![Arc::new(names) as ArrayRef]).expect("batch")
    };
    let mut sizes = Vec::new();
    for (dir, extra) in [
        ("zfast", json!({ "compression_level": 1 })),
        ("zdefault", json!({})),
        ("zsmall", json!({ "compression_level": 9 })),
    ] {
        let (path, _) = write(dir, extra, vec![many()]).await;
        assert_eq!(read(&path)[0].1.len(), 301, "{dir}");
        sizes.push(std::fs::metadata(&path).expect("file").len());
    }
    assert!(sizes[0] > sizes[1] && sizes[0] > sizes[2], "{sizes:?}");
}

/// Bad config is reported at its key.
#[test]
fn rejects_bad_config() {
    let p = Path::new("x.xlsx");
    for (v, key, words) in [
        (json!({ "file": " " }), "file", "empty"),
        (cfg(p, json!({ "sheet": "a/b" })), "sheet", "sheet"),
        (cfg(p, json!({ "sheet": "" })), "sheet", "sheet"),
        (cfg(p, json!({ "date_format": "" })), "date_format", "empty"),
        (
            cfg(p, json!({ "compression_level": 0 })),
            "compression_level",
            "1 to 9",
        ),
        (
            cfg(p, json!({ "compression_level": 10 })),
            "compression_level",
            "1 to 9",
        ),
        (
            cfg(p, json!({ "timestamp_format": " " })),
            "timestamp_format",
            "empty",
        ),
        (
            cfg(
                p,
                json!({ "fields": [{ "name": "a" }, { "name": "b", "key": "a" }] }),
            ),
            "fields[1].key",
            "\"a\"",
        ),
        (
            cfg(
                p,
                json!({ "fields": (0..=MAX_COLUMNS).map(|i| json!({ "name": format!("f{i}") })).collect::<Vec<_>>() }),
            ),
            "fields",
            "columns",
        ),
    ] {
        let Err(d) = build(v) else {
            panic!("{key} accepted")
        };
        assert!(d.summary.contains(words), "{key}: {}", d.summary);
        assert_eq!(
            d.location
                .path
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_default(),
            key
        );
    }
}

/// Missing fields, dates Excel can't show, too many records, and a file
/// that isn't a workbook fail the node and leave no new file behind.
#[tokio::test]
async fn run_failures_leave_no_file() {
    let dir = temp_dir("xout-fail");
    let path = dir.join("out.xlsx");
    let fails = |extra: Value, input: Vec<RecordBatch>| {
        let node = build(cfg(&path, extra)).expect("build");
        async move { collect(node, input).await.expect_err("fails") }
    };
    let d = fails(json!({ "fields": [{ "name": "nope" }] }), vec![batch()]).await;
    assert!(d.summary.contains("\"nope\""), "{}", d.summary);

    let old = Schema::new(vec![Field::new("d", DataType::Date32, true)]);
    let cols: Vec<ArrayRef> = vec![Arc::new(Date32Array::from(vec![0, -100_000]))];
    let b = RecordBatch::try_new(Arc::new(old), cols).expect("batch");
    let d = fails(json!({}), vec![b]).await;
    assert!(d.summary.contains("\"d\" of record 2"), "{}", d.summary);
    assert!(d.detail.as_deref().unwrap_or_default().contains("1900"));

    assert!(!path.exists());

    let long = "x".repeat(32_768);
    let cols: Vec<ArrayRef> = vec![Arc::new(StringArray::from(vec![long.as_str()]))];
    let b = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("t", DataType::Utf8, true)])),
        cols,
    )
    .expect("batch");
    let d = fails(json!({}), vec![b]).await;
    assert!(d.summary.contains("\"t\" of record 1"), "{}", d.summary);

    let wide: Vec<Field> = (0..=MAX_COLUMNS)
        .map(|i| Field::new(format!("f{i}"), DataType::Int64, true))
        .collect();
    let cols: Vec<ArrayRef> = (0..=MAX_COLUMNS)
        .map(|_| Arc::new(Int64Array::from(vec![1])) as ArrayRef)
        .collect();
    let b = RecordBatch::try_new(Arc::new(Schema::new(wide)), cols).expect("batch");
    let d = fails(json!({}), vec![b]).await;
    assert!(d.summary.contains("16384 columns"), "{}", d.summary);
    assert!(!path.exists());

    std::fs::write(&path, "not a workbook").expect("write");
    let d = fails(json!({ "append": true }), vec![batch()]).await;
    assert!(
        d.summary.contains("can't be read as a workbook"),
        "{}",
        d.summary
    );
    assert_eq!(
        std::fs::read_to_string(&path).expect("kept"),
        "not a workbook"
    );
}

/// A sheet stops at its row limit instead of wrapping or truncating.
#[test]
fn sheet_row_limit() {
    let mut book = super::book::Book::new("S", "f.xlsx").expect("book");
    assert_eq!(book.take_rows(MAX_ROWS as usize - 1).expect("fits"), 0);
    book.header(["a", "b"].into_iter()).expect("last row");
    let d = book.header(["a"].into_iter()).expect_err("full");
    assert!(d.summary.contains("1048576 rows"), "{}", d.summary);
    assert!(book.take_rows(usize::MAX).is_err());
}
