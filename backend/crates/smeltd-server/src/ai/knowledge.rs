//! Live Smeltd knowledge grounding for AI Assist.
//!
//! Derives the AI system prompt, full node/task catalog, verified YAML examples,
//! and JSON Schemas directly from [`Registry::builtin`] so every new node or
//! task registered in the engine is automatically known to AI Assist with zero
//! manual duplication.

use std::collections::HashSet;
use std::fmt::Write as _;
use std::sync::OnceLock;

use smeltd_engine::registry::{Registry, StepInfo, StepKind};

/// Cached base system prompt containing the Smeltd YAML contract and the full
/// live catalog of every built-in node and task.
static SYSTEM_PROMPT: OnceLock<String> = OnceLock::new();

/// Common English stop-words skipped during step-relevance scoring.
const STOP_WORDS: &[&str] = &[
    "the", "and", "for", "with", "from", "into", "that", "this", "then", "than", "when", "where",
    "what", "your", "have", "will", "read", "write", "data", "rows", "file", "pipeline", "smeltd",
    "yaml", "node", "task", "error", "failed",
];

/// Returns the cached AI system prompt grounded in [`Registry::builtin`].
///
/// Includes the `smeltd/v1` YAML contract (pipelines, workflows, links, ports,
/// variables, secrets, execution modes) and a compact listing of every
/// registered node and task type.
pub(crate) fn system_prompt() -> &'static str {
    SYSTEM_PROMPT.get_or_init(build_system_prompt)
}

/// Builds the full system prompt from [`Registry::builtin`].
fn build_system_prompt() -> String {
    let reg = Registry::builtin();
    let mut out = String::with_capacity(16 * 1024);

    out.push_str(
        "You are Smeltd AI Assistant, an expert in the Smeltd open-source ETL platform.\n\
         Always use ONLY Smeltd vocabulary and valid registered step types.\n\n\
         ## Smeltd YAML Contract (`apiVersion: smeltd/v1`)\n\
         - Pipeline files (`kind: Pipeline`) have top-level keys:\n\
           `apiVersion: smeltd/v1`, `kind: Pipeline`, `name: <id>`, optional `execution_mode: streaming | columnar | auto`,\n\
           `nodes: [...]`, `links: [...]`.\n\
         - Each node entry has `id: <unique_id>`, `type: <node_type>`, optional `copies: <n>`, plus node-specific config keys.\n\
         - Links connect nodes: `{ from: <id>, to: <id> }`, with optional `port: \"<port>\"` (e.g. `\"true\"`/`\"false\"` for `filter_records`),\n\
           `error: true` (error link), or `input: \"<info_input>\"` (named lookup/side input).\n\
         - Workflow files (`kind: Workflow`) have `apiVersion: smeltd/v1`, `kind: Workflow`, `name: <id>`, `tasks: [...]`, `edges: [...]`.\n\
         - Variables use `${VAR}` and secrets use `${secret:NAME}` (never hard-code credentials).\n\
         - Never invent unknown node types or config keys; strictly follow the catalog and JSON Schemas provided.\n\n",
    );

    out.push_str("## Built-in Pipeline Nodes\n");
    for step in reg.describe_all(StepKind::Node) {
        append_catalog_line(&mut out, &step);
    }

    out.push_str("\n## Built-in Workflow Tasks\n");
    for step in reg.describe_all(StepKind::Task) {
        append_catalog_line(&mut out, &step);
    }

    out
}

/// Appends one compact catalog entry for `step` (`- type [category]: summary`).
fn append_catalog_line(out: &mut String, step: &StepInfo) {
    let _ = write!(
        out,
        "- `{}` [{:?}]: {}",
        step.type_id,
        step.category,
        step.summary()
    );
    if !step.inputs.is_empty() {
        let _ = write!(out, " (inputs: {})", step.inputs.join(", "));
    }
    if !step.outputs.is_empty() {
        let _ = write!(out, " (ports: {})", step.outputs.join(", "));
    }
    out.push('\n');
}

/// Retrieves full YAML examples and JSON Schemas for the top `max_steps`
/// registered nodes/tasks most relevant to `query`.
///
/// Uses lightweight lexical scoring over step `type_id`, category, description,
/// and verified YAML example so the LLM receives exact field names and enums
/// without exceeding context budgets.
pub(crate) fn relevant_step_docs(query: &str, max_steps: usize) -> String {
    if max_steps == 0 || query.trim().is_empty() {
        return String::new();
    }

    let reg = Registry::builtin();
    let lower_query = query.to_ascii_lowercase();
    let tokens = extract_tokens(&lower_query);

    let mut scored: Vec<(usize, StepInfo)> = reg
        .describe_all(StepKind::Node)
        .into_iter()
        .chain(reg.describe_all(StepKind::Task))
        .filter_map(|step| {
            let score = score_step(&step, &lower_query, &tokens);
            (score > 0).then_some((score, step))
        })
        .collect();

    scored.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.type_id.cmp(b.1.type_id)));
    scored.truncate(max_steps);

    if scored.is_empty() {
        return String::new();
    }

    let mut out = String::from(
        "## Relevant Step Schemas & Verified Examples\n\
         Use these exact config keys and YAML structures:\n\n",
    );
    for (_, step) in scored {
        let _ = writeln!(out, "### {} `{}`", step.kind.as_str(), step.type_id);
        let _ = writeln!(out, "{}", step.description);
        if !step.inputs.is_empty() {
            let _ = writeln!(out, "Named inputs: {}", step.inputs.join(", "));
        }
        if !step.outputs.is_empty() {
            let _ = writeln!(out, "Output ports: {}", step.outputs.join(", "));
        }
        let _ = writeln!(out, "Example:\n```yaml\n{}\n```", step.example.trim());
        if let Ok(schema_json) = serde_json::to_string(&step.config_schema) {
            let _ = writeln!(out, "Config JSON Schema:\n```json\n{schema_json}\n```");
        }
        out.push('\n');
    }
    out
}

/// Validates a YAML string against [`Registry::builtin`] and returns `Ok(())`
/// or a formatted diagnostic string suitable for LLM self-repair.
pub(crate) fn validate_yaml(yaml: &str) -> Result<(), String> {
    Registry::builtin()
        .load(yaml)
        .map(|_| ())
        .map_err(|err| err.to_string())
}

/// Tokenizes a lowercased query into unique searchable terms.
fn extract_tokens(lower_query: &str) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for raw in lower_query.split(|c: char| !c.is_ascii_alphanumeric() && c != '_') {
        if raw.len() < 2 || STOP_WORDS.contains(&raw) {
            continue;
        }
        if seen.insert(raw) {
            out.push(raw.to_string());
        }
        // Also split snake_case identifiers into sub-tokens (e.g. `csv_file_input` -> `csv`, `input`).
        if raw.contains('_') {
            for part in raw.split('_') {
                if part.len() >= 2 && !STOP_WORDS.contains(&part) && seen.insert(part) {
                    out.push(part.to_string());
                }
            }
        }
    }
    out
}

/// Scores how relevant `step` is to `lower_query` and its extracted `tokens`.
fn score_step(step: &StepInfo, lower_query: &str, tokens: &[String]) -> usize {
    let mut score = 0usize;
    let id = step.type_id;
    if lower_query.contains(id) {
        score += 30;
    }

    let id_parts: Vec<&str> = id.split('_').collect();
    let category = format!("{:?}", step.category).to_ascii_lowercase();
    let desc_lower = step.description.to_ascii_lowercase();
    let example_lower = step.example.to_ascii_lowercase();

    for tok in tokens {
        if id_parts.contains(&tok.as_str()) {
            score += 10;
        } else if id.contains(tok.as_str()) {
            score += 6;
        }
        if category.contains(tok.as_str()) {
            score += 3;
        }
        if desc_lower.contains(tok.as_str()) {
            score += 2;
        }
        if example_lower.contains(tok.as_str()) {
            score += 1;
        }
    }
    score
}
