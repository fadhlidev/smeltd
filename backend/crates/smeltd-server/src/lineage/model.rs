//! OpenLineage v2 data model and automatic dataset + column-level lineage
//! extraction from Smeltd pipeline definitions and [`Detail`] run reports.

use std::collections::BTreeMap;

use serde::Serialize;
use serde_json::{Value, json};
use smeltd_spec::{Definition, Pipeline};
use utoipa::ToSchema;

use crate::runs::Detail;

/// OpenLineage v2 RunEvent schema URI.
pub const RUN_EVENT_SCHEMA: &str =
    "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent";

/// Producer identifier URI for Smeltd.
pub const PRODUCER: &str = concat!("https://smeltd.io/smeltd/", env!("CARGO_PKG_VERSION"));

/// OpenLineage v2 `RunEvent` payload.
#[derive(Debug, Clone, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RunEvent {
    /// Lifecycle state: `"START"`, `"COMPLETE"`, `"FAIL"`, or `"ABORT"`.
    pub event_type: String,
    /// RFC 3339 UTC timestamp.
    pub event_time: String,
    /// Producer URI.
    pub producer: String,
    /// OpenLineage JSON schema URL.
    #[serde(rename = "schemaURL")]
    pub schema_url: String,
    /// Run identity and facets.
    pub run: LineageRun,
    /// Job identity and facets.
    pub job: LineageJob,
    /// Input datasets read by this run.
    pub inputs: Vec<LineageDataset>,
    /// Output datasets written by this run (including `columnLineage` facets).
    pub outputs: Vec<LineageDataset>,
}

/// OpenLineage `run` object.
#[derive(Debug, Clone, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct LineageRun {
    /// Run UUID.
    pub run_id: String,
    /// Run facets (e.g. `errorMessage`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[schema(value_type = Object)]
    pub facets: BTreeMap<String, Value>,
}

/// OpenLineage `job` object.
#[derive(Debug, Clone, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct LineageJob {
    /// Logical namespace (default `"smeltd"`).
    pub namespace: String,
    /// Pipeline or workflow name.
    pub name: String,
    /// Job facets.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[schema(value_type = Object)]
    pub facets: BTreeMap<String, Value>,
}

/// OpenLineage `dataset` object.
#[derive(Debug, Clone, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct LineageDataset {
    /// Dataset namespace (e.g. `db://dwh`, `s3://bucket`, `kafka://broker`, `file://local`).
    pub namespace: String,
    /// Dataset name (e.g. `public.orders`, `raw/orders.csv`, `orders_topic`).
    pub name: String,
    /// Dataset facets (`schema`, `columnLineage`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[schema(value_type = Object)]
    pub facets: BTreeMap<String, Value>,
}

/// Builds an OpenLineage v2 [`RunEvent`] from a finished [`Detail`] and an
/// optional parsed [`Definition`] (for dataset & column-level lineage).
pub fn build_run_event(detail: &Detail, def: Option<&Definition>, namespace: &str) -> RunEvent {
    let event_type = match detail.summary.status.as_str() {
        "succeeded" => "COMPLETE",
        "cancelled" => "ABORT",
        "failed" | "error" => "FAIL",
        _ => "START",
    }
    .to_owned();

    let event_time = detail
        .summary
        .finished_at
        .clone()
        .unwrap_or_else(|| detail.summary.started_at.clone());

    let mut run_facets = BTreeMap::new();
    if let Some(err) = &detail.error {
        run_facets.insert(
            "errorMessage".to_owned(),
            json!({
                "_producer": PRODUCER,
                "_schemaURL": "https://openlineage.io/spec/facets/1-0-1/ErrorMessageRunFacet.json",
                "message": err,
                "programmingLanguage": "YAML"
            }),
        );
    }

    let (inputs, outputs) = match def {
        Some(Definition::Pipeline(pipe)) => extract_pipeline_datasets(pipe),
        _ => (Vec::new(), Vec::new()),
    };

    RunEvent {
        event_type,
        event_time,
        producer: PRODUCER.to_owned(),
        schema_url: RUN_EVENT_SCHEMA.to_owned(),
        run: LineageRun {
            run_id: detail.summary.run_id.clone(),
            facets: run_facets,
        },
        job: LineageJob {
            namespace: namespace.to_owned(),
            name: detail.summary.name.clone(),
            facets: BTreeMap::new(),
        },
        inputs,
        outputs,
    }
}

/// Extracts input datasets, output datasets, schema facets, and column-level
/// lineage (`columnLineage` facet) from a [`Pipeline`].
fn extract_pipeline_datasets(pipe: &Pipeline) -> (Vec<LineageDataset>, Vec<LineageDataset>) {
    let mut inputs: Vec<LineageDataset> = Vec::new();
    let mut outputs: Vec<LineageDataset> = Vec::new();
    // Map: field_name -> (source_namespace, source_dataset, source_field)
    let mut col_origins: BTreeMap<String, (String, String, String)> = BTreeMap::new();

    // Pass 1: input datasets and their declared fields.
    for node in &pipe.nodes {
        if let Some((ns, name)) = classify_input_node(&node.node_type, &node.config) {
            let fields = extract_field_names(&node.config);
            let mut facets = BTreeMap::new();
            if !fields.is_empty() {
                facets.insert("schema".to_owned(), schema_facet(&fields));
                for f in &fields {
                    col_origins.insert(f.clone(), (ns.clone(), name.clone(), f.clone()));
                }
            }
            inputs.push(LineageDataset {
                namespace: ns,
                name,
                facets,
            });
        }
    }

    // Pass 2: track field renames from `select_values` nodes.
    for node in &pipe.nodes {
        if node.node_type == "select_values" {
            if let Some(arr) = node.config.get("rename").and_then(Value::as_array) {
                for item in arr {
                    if let (Some(from), Some(to)) = (
                        item.get("from").and_then(Value::as_str),
                        item.get("to").and_then(Value::as_str),
                    ) && let Some(origin) = col_origins.get(from).cloned()
                    {
                        col_origins.insert(to.to_owned(), origin);
                    }
                }
            }
            if let Some(arr) = node.config.get("select").and_then(Value::as_array) {
                for item in arr {
                    if let (Some(name), Some(rename)) = (
                        item.get("name").and_then(Value::as_str),
                        item.get("rename").and_then(Value::as_str),
                    ) && let Some(origin) = col_origins.get(name).cloned()
                    {
                        col_origins.insert(rename.to_owned(), origin);
                    }
                }
            }
        }
    }

    // Pass 3: output datasets with schema + columnLineage facets.
    for node in &pipe.nodes {
        if let Some((ns, name)) = classify_output_node(&node.node_type, &node.config) {
            let out_fields = extract_field_names(&node.config);
            let effective_fields: Vec<String> = if out_fields.is_empty() {
                col_origins.keys().cloned().collect()
            } else {
                out_fields
            };
            let mut facets = BTreeMap::new();
            if !effective_fields.is_empty() {
                facets.insert("schema".to_owned(), schema_facet(&effective_fields));
                let mut col_map = serde_json::Map::new();
                for f in &effective_fields {
                    if let Some((src_ns, src_name, src_field)) = col_origins.get(f) {
                        col_map.insert(
                            f.clone(),
                            json!({
                                "inputFields": [{
                                    "namespace": src_ns,
                                    "name": src_name,
                                    "field": src_field
                                }]
                            }),
                        );
                    }
                }
                if !col_map.is_empty() {
                    facets.insert(
                        "columnLineage".to_owned(),
                        json!({
                            "_producer": PRODUCER,
                            "_schemaURL": "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json",
                            "fields": col_map
                        }),
                    );
                }
            }
            outputs.push(LineageDataset {
                namespace: ns,
                name,
                facets,
            });
        }
    }

    (inputs, outputs)
}

/// Builds an OpenLineage `SchemaDatasetFacet` JSON object from field names.
fn schema_facet(fields: &[String]) -> Value {
    let entries: Vec<Value> = fields.iter().map(|f| json!({ "name": f })).collect();
    json!({
        "_producer": PRODUCER,
        "_schemaURL": "https://openlineage.io/spec/facets/1-1-1/SchemaDatasetFacet.json",
        "fields": entries
    })
}

/// Extracts declared field names from a node's `fields` config array.
fn extract_field_names(cfg: &BTreeMap<String, Value>) -> Vec<String> {
    let Some(arr) = cfg.get("fields").and_then(Value::as_array) else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|item| match item {
            Value::String(s) => Some(s.clone()),
            Value::Object(m) => m
                .get("name")
                .or_else(|| m.get("column"))
                .and_then(Value::as_str)
                .map(str::to_owned),
            _ => None,
        })
        .collect()
}

/// Returns `(namespace, name)` if `node_type` is a known dataset input node.
fn classify_input_node(node_type: &str, cfg: &BTreeMap<String, Value>) -> Option<(String, String)> {
    match node_type {
        "table_input" => {
            let ns = db_namespace(cfg);
            let name = cfg
                .get("table")
                .and_then(Value::as_str)
                .or_else(|| cfg.get("sql").and_then(Value::as_str))
                .unwrap_or("query")
                .to_owned();
            Some((ns, name))
        }
        "s3_csv_input" => s3_dataset(cfg),
        "kafka_consumer" => kafka_dataset(cfg),
        "csv_file_input"
        | "text_file_input"
        | "json_input"
        | "excel_input"
        | "parquet_input"
        | "fixed_file_input"
        | "get_data_from_xml"
        | "hierarchical_json_input" => file_dataset(cfg),
        _ => None,
    }
}

/// Returns `(namespace, name)` if `node_type` is a known dataset output node.
fn classify_output_node(
    node_type: &str,
    cfg: &BTreeMap<String, Value>,
) -> Option<(String, String)> {
    match node_type {
        "table_output"
        | "upsert"
        | "update"
        | "delete"
        | "synchronize_after_merge"
        | "mysql_bulk_loader"
        | "postgresql_bulk_loader"
        | "dimension_lookup_update"
        | "combination_lookup_update" => {
            let ns = db_namespace(cfg);
            let table = cfg.get("table").and_then(Value::as_str)?;
            let name = match cfg.get("schema").and_then(Value::as_str) {
                Some(s) if !s.is_empty() => format!("{s}.{table}"),
                _ => table.to_owned(),
            };
            Some((ns, name))
        }
        "s3_file_output" => s3_dataset(cfg),
        "kafka_producer" => kafka_dataset(cfg),
        "text_file_output"
        | "json_output"
        | "excel_output"
        | "parquet_output"
        | "xml_output"
        | "hierarchical_json_output" => file_dataset(cfg),
        _ => None,
    }
}

/// Builds a database dataset namespace from `connection` or `host`/`database`.
fn db_namespace(cfg: &BTreeMap<String, Value>) -> String {
    if let Some(Value::String(conn)) = cfg.get("connection") {
        return format!("db://{conn}");
    }
    if let Some(Value::Object(m)) = cfg.get("connection")
        && let Some(name) = m.get("name").and_then(Value::as_str)
    {
        return format!("db://{name}");
    }
    let db = cfg
        .get("database")
        .and_then(Value::as_str)
        .unwrap_or("default");
    format!("db://{db}")
}

/// Extracts `(s3://bucket, key)` from `bucket`+`key` or `file: s3://...`.
fn s3_dataset(cfg: &BTreeMap<String, Value>) -> Option<(String, String)> {
    if let (Some(b), Some(k)) = (
        cfg.get("bucket").and_then(Value::as_str),
        cfg.get("key").and_then(Value::as_str),
    ) {
        return Some((format!("s3://{b}"), k.to_owned()));
    }
    file_dataset(cfg)
}

/// Extracts `(kafka://broker, topic)` from a Kafka node config.
fn kafka_dataset(cfg: &BTreeMap<String, Value>) -> Option<(String, String)> {
    let topic = cfg.get("topic").and_then(Value::as_str)?;
    let broker = cfg
        .get("brokers")
        .and_then(Value::as_array)
        .and_then(|a| a.first())
        .and_then(Value::as_str)
        .unwrap_or("localhost:9092");
    Some((format!("kafka://{broker}"), topic.to_owned()))
}

/// Extracts `(namespace, path)` from `file` or `files[0]`.
fn file_dataset(cfg: &BTreeMap<String, Value>) -> Option<(String, String)> {
    let raw = cfg.get("file").and_then(Value::as_str).or_else(|| {
        cfg.get("files")
            .and_then(Value::as_array)
            .and_then(|a| a.first())
            .and_then(Value::as_str)
    })?;
    if let Some((scheme, rest)) = raw.split_once("://") {
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        return Some((format!("{scheme}://{authority}"), path.to_owned()));
    }
    Some(("file://local".to_owned(), raw.to_owned()))
}
