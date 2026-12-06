//! Tests of `get_data_from_xml`.

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use serde_json::json;

use super::*;
use crate::nodes::file_read::tests::{temp_dir, text};
use crate::nodes::testing::config;
use crate::pipeline::{run_detached, run_detached_rejecting};

/// Reads XML file with attributes, nested elements, parent `..`, predicates, and namespaces.
#[tokio::test]
async fn reads_xml_file_with_xpath_features() {
    let xml = r#"<ns:orders xmlns:ns="urn:test" batch="B1">
        <ns:order id="10" kind="web"><ns:customer><ns:name>Ann</ns:name></ns:customer><ns:total>42</ns:total></ns:order>
        <ns:order id="20" kind="pos"><ns:customer><ns:name>Bob</ns:name></ns:customer><ns:total>15</ns:total></ns:order>
    </ns:orders>"#;
    let dir = temp_dir("orders-xml");
    let path = dir.join("orders.xml");
    std::fs::write(&path, xml).expect("write");
    let node = GetDataFromXml::build(config(json!({
        "file": text(&path),
        "loop_xpath": "//order[@kind='web']",
        "fields": [
            { "name": "id", "xpath": "@id", "type": "integer" },
            { "name": "customer", "xpath": "customer/name" },
            { "name": "batch", "xpath": "../@batch" },
            { "name": "total", "xpath": "total/text()", "type": "integer" }
        ]
    })))
    .expect("build");
    let d = run_detached(node, None, &[]).await.expect("runs");
    assert_eq!(d.rows(), 1);
    assert_eq!(
        d.batches[0]
            .column_by_name("id")
            .expect("id")
            .as_primitive::<Int64Type>()
            .value(0),
        10
    );
    assert_eq!(
        d.batches[0]
            .column_by_name("customer")
            .expect("customer")
            .as_string::<i32>()
            .value(0),
        "Ann"
    );
    assert_eq!(
        d.batches[0]
            .column_by_name("batch")
            .expect("batch")
            .as_string::<i32>()
            .value(0),
        "B1"
    );
}

/// Parses XML from `source_field`, handles nulls/outer, and routes invalid XML to error link.
#[tokio::test]
async fn parses_source_field_and_rejects_bad_xml() {
    let node = GetDataFromXml::build(config(json!({
        "source_field": "xml",
        "loop_xpath": "/root/item",
        "fields": [{ "name": "v", "xpath": ".", "type": "integer" }]
    })))
    .expect("build");
    let b = RecordBatch::try_from_iter([(
        "xml",
        Arc::new(StringArray::from(vec![
            Some("<root><item>1</item><item>2</item></root>"),
            None,
            Some("<broken>"),
        ])) as ArrayRef,
    )])
    .expect("batch");
    let d = run_detached_rejecting(node, Some(vec![b]), Vec::new(), &[])
        .await
        .expect("runs");
    assert_eq!((d.records_out, d.records_error), (3, 1));
}

/// Config validation: missing/both sources, bad XPath, empty fields, unknown keys.
#[test]
fn checks_config() {
    assert!(
        GetDataFromXml::build(config(json!({
            "loop_xpath": "/a", "fields": [{ "name": "x", "xpath": "." }]
        })))
        .is_err()
    );
    assert!(
        GetDataFromXml::build(config(json!({
            "file": "a.xml", "source_field": "s", "loop_xpath": "/a",
            "fields": [{ "name": "x", "xpath": "." }]
        })))
        .is_err()
    );
    assert!(
        GetDataFromXml::build(config(json!({
            "file": "a.xml", "loop_xpath": "/a/", "fields": [{ "name": "x", "xpath": "." }]
        })))
        .is_err()
    );
    assert!(
        GetDataFromXml::build(config(json!({
            "file": "a.xml", "loop_xpath": "/a", "fields": []
        })))
        .is_err()
    );
    assert!(
        serde_json::from_value::<GetDataFromXmlConfig>(json!({
            "file": "a.xml", "loop_xpath": "/a", "fields": [], "nope": 1
        }))
        .is_err()
    );
}
