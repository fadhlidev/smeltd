//! Tests of `get_system_info`.

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{Array, ArrayRef, Date32Array, Int64Array, RecordBatch, StringArray};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::DataType;
use chrono::{DateTime, NaiveDate};
use serde_json::{Value, json};
use smeltd_core::{Diagnostic, ValueType};

use super::*;
use crate::nodes::testing::{collect, config};
use crate::pipeline::BATCH_ROWS;

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    GetSystemInfo::build(config(v))
}

/// Error summary of a failed build.
fn error(v: serde_json::Value) -> String {
    match build(v) {
        Ok(_) => panic!("expected an error"),
        Err(d) => d.summary,
    }
}

/// Text of row `row` in column `col`, as Arrow shows it.
fn shown(b: &RecordBatch, col: usize, row: usize) -> String {
    ArrayFormatter::try_new(b.column(col).as_ref(), &FormatOptions::default())
        .expect("formatter")
        .value(row)
        .to_string()
}

/// Every fact of every kind, one field each.
fn all_fields() -> serde_json::Value {
    json!({"fields": [
        {"name": "now", "info": "now"},
        {"name": "today", "info": "today"},
        {"name": "yesterday", "info": "yesterday"},
        {"name": "host", "info": "host_name"},
        {"name": "os", "info": "os_version"},
        {"name": "arch", "info": "cpu_arch"},
        {"name": "cpus", "info": "cpu_count"},
        {"name": "pid", "info": "process_id"},
        {"name": "version", "info": "engine_version"},
    ]})
}

/// As a source the node sends one record with every fact, typed.
#[tokio::test]
async fn source_sends_one_record() {
    let out = collect(build(all_fields()).expect("build"), vec![])
        .await
        .expect("run");
    assert_eq!(out.len(), 1);
    let b = &out[0];
    assert_eq!(b.num_rows(), 1);
    let types: Vec<_> = b
        .schema()
        .fields()
        .iter()
        .map(|f| f.data_type().clone())
        .collect();
    assert!(matches!(types[0], DataType::Timestamp(_, _)), "{types:?}");
    assert_eq!(types[1], DataType::Date32);
    assert_eq!(types[3], DataType::Utf8);
    assert_eq!(types[6], DataType::Int64);
    let today = b
        .column(1)
        .as_any()
        .downcast_ref::<Date32Array>()
        .expect("date");
    let yesterday = b
        .column(2)
        .as_any()
        .downcast_ref::<Date32Array>()
        .expect("date");
    assert_eq!(today.value(0) - yesterday.value(0), 1);
    assert_eq!(shown(b, 5, 0), std::env::consts::ARCH);
    let cpus = b
        .column(6)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("int");
    assert!(cpus.value(0) >= 1);
    let pid = b
        .column(7)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("int");
    assert_eq!(pid.value(0), i64::from(std::process::id()));
    assert_eq!(shown(b, 8, 0), env!("CARGO_PKG_VERSION"));
    // `now` is an instant (shown in UTC), `today` the local date: compare
    // on the local calendar, or the check fails while UTC is a day behind.
    let now = b
        .column(0)
        .as_primitive::<TimestampMicrosecondType>()
        .value(0);
    let local = DateTime::from_timestamp_micros(now)
        .expect("instant")
        .with_timezone(&chrono::Local)
        .date_naive();
    assert_eq!(local.to_string(), shown(b, 1, 0), "now is on today");
}

/// With input the facts are appended to every record and incoming columns are
/// shared, including for batches larger than usual.
#[tokio::test]
async fn appends_to_incoming_records() {
    let node = build(json!({"fields": [
        {"name": "pid", "info": "process_id"},
        {"name": "version", "info": "engine_version"},
    ]}))
    .expect("build");
    let small: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let big: ArrayRef = Arc::new(Int64Array::from_iter_values(0..(BATCH_ROWS as i64 + 5)));
    let empty: ArrayRef = Arc::new(Int64Array::from(Vec::<i64>::new()));
    let batches: Vec<_> = [&small, &big, &empty, &small]
        .into_iter()
        .map(|c| RecordBatch::try_from_iter([("n", c.clone())]).expect("batch"))
        .collect();
    let out = collect(node, batches).await.expect("run");
    let rows: Vec<_> = out.iter().map(RecordBatch::num_rows).collect();
    assert_eq!(rows, [3, BATCH_ROWS + 5, 0, 3]);
    for b in &out {
        assert_eq!(b.num_columns(), 3);
        let pid = b
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int");
        assert!(pid.iter().all(|p| p == Some(i64::from(std::process::id()))));
        let v = b
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("text");
        assert_eq!(v.null_count(), 0);
    }
    assert_eq!(
        out[0].column(0).to_data().buffers()[0].as_ptr(),
        small.to_data().buffers()[0].as_ptr()
    );
}

/// A fact field named like an incoming field fails the run, at its path.
#[tokio::test]
async fn clashing_name_fails() {
    let node = build(json!({"fields": [{"name": "n", "info": "cpu_count"}]})).expect("build");
    let n: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let batch = RecordBatch::try_from_iter([("n", n)]).expect("batch");
    let err = collect(node, vec![batch]).await.expect_err("clash");
    assert_eq!(
        err.location
            .path
            .as_ref()
            .map(ToString::to_string)
            .as_deref(),
        Some("fields[0].name"),
        "{err:?}"
    );
}

/// Config mistakes are reported at build time.
#[test]
fn config_mistakes() {
    assert_eq!(error(json!({"fields": []})), "Add at least one field.");
    assert_eq!(
        error(json!({"fields": [{"name": " ", "info": "now"}]})),
        "A field needs a name."
    );
    assert!(
        error(json!({"fields": [
            {"name": "a", "info": "now"},
            {"name": "a", "info": "today"},
        ]}))
        .contains("added twice")
    );
    let bad: Result<GetSystemInfoConfig, _> =
        serde_json::from_value(json!({"fields": [{"name": "a", "info": "mood"}]}));
    assert!(bad.is_err());
}

/// Each fact has the type it says and a value of that shape.
#[test]
fn facts_match_their_types() {
    let now = DateTime::parse_from_rfc3339("2024-03-01T00:30:00+07:00").expect("time");
    assert_eq!(
        SystemInfo::Now.value(now),
        json!("2024-03-01T00:30:00+07:00")
    );
    assert_eq!(SystemInfo::Today.value(now), json!("2024-03-01"));
    assert_eq!(SystemInfo::Yesterday.value(now), json!("2024-02-29"));
    let types = [
        (SystemInfo::Now, ValueType::Timestamp),
        (SystemInfo::Today, ValueType::Date),
        (SystemInfo::HostName, ValueType::String),
        (SystemInfo::OsVersion, ValueType::String),
        (SystemInfo::CpuArch, ValueType::String),
        (SystemInfo::CpuCount, ValueType::Integer),
        (SystemInfo::ProcessId, ValueType::Integer),
        (SystemInfo::EngineVersion, ValueType::String),
    ];
    for (info, ty) in types {
        assert_eq!(info.value_type(), ty, "{info:?}");
        let v = info.value(now);
        let ok = match ty {
            ValueType::String => v.is_string() || v.is_null(),
            ValueType::Integer => v.as_i64().is_some(),
            _ => v.is_string(),
        };
        assert!(ok, "{info:?} gave {v}");
    }
}

/// The first day there is has no day before it.
#[test]
fn yesterday_of_the_first_day_is_null() {
    let first = NaiveDate::MIN
        .and_hms_opt(0, 0, 0)
        .expect("time")
        .and_utc()
        .fixed_offset();
    assert_eq!(SystemInfo::Yesterday.value(first), Value::Null);
}

/// A fact the system won't give becomes null.
#[test]
fn unavailable_fact_is_null() {
    assert_eq!(info::text(Ok("box".into())), json!("box"));
    assert_eq!(info::text(Err(sysinfo::Error::Unsupported)), Value::Null);
}
