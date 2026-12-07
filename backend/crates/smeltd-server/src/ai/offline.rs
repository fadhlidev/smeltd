//! Deterministic offline fallback helpers for AI Assist.
//!
//! Used automatically when no external OpenAI-compatible endpoint is configured
//! or when the remote provider is unreachable.

use super::{ColumnMapping, GeneratePipelineRequest};

/// Deterministic offline pipeline YAML generator that always produces valid `smeltd/v1` YAML.
pub(crate) fn generate_pipeline(req: &GeneratePipelineRequest) -> String {
    let lower = req.description.to_ascii_lowercase();
    let src_hint = req
        .source_hint
        .as_deref()
        .unwrap_or("")
        .to_ascii_lowercase();
    let sink_hint = req.sink_hint.as_deref().unwrap_or("").to_ascii_lowercase();

    let source_yaml = if src_hint.contains("csv")
        || (src_hint.is_empty() && lower.contains("csv") && !lower.contains("to csv"))
    {
        "  - id: source\n    type: csv_file_input\n    file: input.csv\n    header: true\n    fields:\n      - { name: id, type: integer }\n      - { name: status }"
    } else if src_hint.contains("parquet")
        || (src_hint.is_empty() && lower.contains("parquet") && !lower.contains("to parquet"))
    {
        "  - id: source\n    type: parquet_input\n    file: input.parquet"
    } else {
        "  - id: source\n    type: data_grid\n    fields:\n      - { name: id, type: integer }\n      - { name: status }\n    rows:\n      - [1, \"active\"]"
    };

    let want_filter =
        lower.contains("filter") || lower.contains("where") || lower.contains("active");
    let sink_yaml = if sink_hint.contains("parquet") || lower.contains("to parquet") {
        "  - id: output\n    type: parquet_output\n    file: output.parquet"
    } else if sink_hint.contains("json") || lower.contains("json") {
        "  - id: output\n    type: json_output\n    file: output.jsonl\n    layout: lines"
    } else {
        "  - id: output\n    type: text_file_output\n    file: output.csv"
    };

    if want_filter {
        format!(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: generated_pipeline\nnodes:\n{source_yaml}\n  - id: filter\n    type: filter_records\n    condition:\n      field: status\n      op: eq\n      value: active\n{sink_yaml}\nlinks:\n  - {{ from: source, to: filter }}\n  - {{ from: filter, to: output, port: \"true\" }}\n"
        )
    } else {
        format!(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: generated_pipeline\nnodes:\n{source_yaml}\n{sink_yaml}\nlinks:\n  - {{ from: source, to: output }}\n"
        )
    }
}

/// Deterministic offline error explainer for common Smeltd failure patterns.
pub(crate) fn explain_error(error: &str) -> (String, Vec<String>) {
    let lower = error.to_ascii_lowercase();
    if lower.contains("unknown key") || lower.contains("unknown field") {
        (
            "A node or task configuration contains a YAML key that is not recognized by its schema."
                .to_string(),
            vec![
                "Check the suggested valid keys listed in the error message.".to_string(),
                "Run `smeltd validate` or inspect the node's schema via `GET /api/v1/nodes`."
                    .to_string(),
            ],
        )
    } else if lower.contains("connection") || lower.contains("refused") || lower.contains("timeout")
    {
        (
            "The engine could not reach an external database, broker, or remote service."
                .to_string(),
            vec![
                "Verify the host, port, and network reachability of the connection.".to_string(),
                "Test the connection in Studio (`POST /api/v1/connections/test`) and confirm credentials/secrets exist."
                    .to_string(),
            ],
        )
    } else if lower.contains("not found") || lower.contains("no such file") {
        (
            "A referenced file, field, table, or connection could not be located.".to_string(),
            vec![
                "Verify relative file paths are relative to the definition or project root."
                    .to_string(),
                "Confirm upstream nodes emit the expected field names (check exact case)."
                    .to_string(),
            ],
        )
    } else {
        (
            format!("Execution or validation failed with: {}", error.trim()),
            vec![
                "Inspect the failing step's logs and input preview in Studio.".to_string(),
                "Validate the YAML definition before re-running.".to_string(),
            ],
        )
    }
}

/// Deterministic column mapping matcher combining exact, normalized, and Jaro-Winkler similarity.
pub(crate) fn suggest_mapping(
    source_columns: &[String],
    target_columns: &[String],
) -> Vec<ColumnMapping> {
    let mut out = Vec::new();
    for target in target_columns {
        let t_norm = normalize_col(target);
        let mut best: Option<(&str, f64, &'static str)> = None;

        for src in source_columns {
            let (score, reason) = if src == target {
                (1.0, "exact match")
            } else {
                let s_norm = normalize_col(src);
                if s_norm == t_norm && !s_norm.is_empty() {
                    (0.95, "normalized name match")
                } else {
                    let sim = strsim::jaro_winkler(&s_norm, &t_norm);
                    (sim, "fuzzy similarity")
                }
            };

            if score >= 0.65 && best.is_none_or(|(_, b_score, _)| score > b_score) {
                best = Some((src.as_str(), score, reason));
            }
        }

        if let Some((src, score, reason)) = best {
            out.push(ColumnMapping {
                source: src.to_string(),
                target: target.clone(),
                confidence: (score * 100.0).round() / 100.0,
                reason: reason.to_string(),
            });
        }
    }
    out
}

/// Normalizes a column name for case/punctuation-insensitive comparison.
fn normalize_col(name: &str) -> String {
    name.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .collect()
}
