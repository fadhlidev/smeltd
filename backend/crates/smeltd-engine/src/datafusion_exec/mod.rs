//! DataFusion columnar execution and SQL pushdown mode.
//!
//! When a pipeline sets `executionMode: columnar` (or `executionMode: auto`
//! and is eligible), this module compiles linear transform chains
//! (`filter_records`, `select_values`, `formula`, `sort`, `group_by` /
//! `memory_group_by`) into a single ANSI SQL plan:
//!
//! - For `table_input` sources, the compiled SQL is pushed down directly into
//!   the database query (`SELECT ... FROM (<base_sql>) AS _smeltd_src ...`)
//!   so filtering, projection, sorting, and aggregation run inside the
//!   database engine before rows cross the wire.
//! - For `parquet_input`, `csv_file_input`, and `data_grid` sources, the
//!   source's Arrow [`RecordBatch`]es are registered into an embedded
//!   DataFusion [`SessionContext`], evaluated in vectorized columnar mode, and
//!   handed to the pipeline's sink node.

mod sql;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use arrow_array::RecordBatch;
use datafusion::prelude::{SessionConfig, SessionContext};
use smeltd_core::{Diagnostic, Diagnostics, Error, KeyPath, Result};
use smeltd_spec::{ExecutionMode, Link, LinkKind, Node as SpecNode, Pipeline};

use crate::nodes::filter_records::{FilterRecordsConfig, TRUE};
use crate::nodes::formula::FormulaConfig;
use crate::nodes::group_by::GroupConfig;
use crate::nodes::select_values::SelectValuesConfig;
use crate::nodes::sort::SortConfig;
use crate::observe::Observer;
use crate::pipeline::{self, Node, NodeEnv, NodeFuture, NodeIo};
use crate::report::{StepReport, StepStatus, throughput};
use crate::result::ResultIo;
use crate::vars::RunVars;

use sql::{TransformStep, compile_sql};

/// DataFusion setting that preserves exact field casing (`Price` stays `Price`).
const IDENT_NORMALIZATION: &str = "datafusion.sql_parser.enable_ident_normalization";

/// Supported source node kinds for columnar execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SourceKind {
    /// Relational database query (`table_input`) — eligible for SQL pushdown.
    TableInput,
    /// Parquet file (`parquet_input`) — evaluated in DataFusion.
    ParquetInput,
    /// CSV file (`csv_file_input`) — evaluated in DataFusion.
    CsvFileInput,
    /// Inline `data_grid` — registered as an in-memory Arrow table in DataFusion.
    DataGrid,
}

/// Validated linear plan eligible for DataFusion columnar execution or SQL pushdown.
#[derive(Debug)]
pub(crate) struct ColumnarPlan {
    /// Source node at the start of the chain.
    pub(crate) source: SpecNode,
    /// Classified source kind.
    pub(crate) source_kind: SourceKind,
    /// Sink node at the end of the chain.
    pub(crate) sink: SpecNode,
    /// Compiled SQL query (for `table_input` pushdown or DataFusion execution).
    pub(crate) compiled_sql: String,
}

/// Checks whether `p` is eligible for DataFusion columnar / SQL pushdown execution.
///
/// Returns a [`ColumnarPlan`] on success or a human-readable reason explaining
/// why the pipeline must fall back to streaming mode.
pub(crate) fn plan_eligible(p: &Pipeline) -> std::result::Result<ColumnarPlan, String> {
    if p.nodes.len() < 2 {
        return Err("columnar mode requires at least a source and a sink node".to_string());
    }

    for node in &p.nodes {
        if node.copies > 1 {
            return Err(format!(
                "node `{}` has `copies: {}`; columnar mode requires `copies: 1`",
                node.id, node.copies
            ));
        }
        if !node.partition_by.is_empty() {
            return Err(format!(
                "node `{}` uses `partition_by`; not supported in columnar mode",
                node.id
            ));
        }
    }

    let mut outgoing: HashMap<&str, Vec<&Link>> = HashMap::new();
    let mut incoming: HashMap<&str, Vec<&Link>> = HashMap::new();
    for link in &p.links {
        if link.kind != LinkKind::Main {
            return Err("error links are not supported in columnar mode".to_string());
        }
        if link.input.is_some() {
            return Err("info stream links are not supported in columnar mode".to_string());
        }
        outgoing.entry(link.from.as_str()).or_default().push(link);
        incoming.entry(link.to.as_str()).or_default().push(link);
    }

    let by_id: HashMap<&str, &SpecNode> = p.nodes.iter().map(|n| (n.id.as_str(), n)).collect();
    let roots: Vec<&SpecNode> = p
        .nodes
        .iter()
        .filter(|n| incoming.get(n.id.as_str()).is_none_or(Vec::is_empty))
        .collect();
    if roots.len() != 1 {
        return Err(format!(
            "columnar mode requires a single linear chain (found {} root nodes)",
            roots.len()
        ));
    }

    let mut chain: Vec<&SpecNode> = Vec::with_capacity(p.nodes.len());
    let mut current = roots[0];
    loop {
        chain.push(current);
        let outs = outgoing
            .get(current.id.as_str())
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        if outs.is_empty() {
            break;
        }
        if outs.len() > 1 {
            return Err(format!(
                "node `{}` branches to {} links; columnar mode supports linear chains only",
                current.id,
                outs.len()
            ));
        }
        let link = outs[0];
        if current.node_type == "filter_records" && link.port.as_deref() != Some(TRUE) {
            return Err(format!(
                "filter_records `{}` must link only its `true` port in columnar mode",
                current.id
            ));
        }
        let next = by_id
            .get(link.to.as_str())
            .ok_or_else(|| format!("unknown link target `{}`", link.to))?;
        if incoming.get(next.id.as_str()).is_some_and(|v| v.len() > 1) {
            return Err(format!(
                "node `{}` merges multiple inputs; columnar mode supports linear chains only",
                next.id
            ));
        }
        if chain.len() > p.nodes.len() {
            return Err("cycle detected in pipeline".to_string());
        }
        current = next;
    }

    if chain.len() != p.nodes.len() {
        return Err("disconnected nodes are not supported in columnar mode".to_string());
    }

    let source = chain[0];
    let sink = chain[chain.len() - 1];
    let middle = &chain[1..chain.len() - 1];

    let source_kind = classify_source(source)?;
    check_sink(sink)?;

    let mut transforms = Vec::with_capacity(middle.len());
    for node in middle {
        transforms.push(parse_transform(node)?);
    }

    let base_from = match source_kind {
        SourceKind::TableInput => {
            let base_sql = source
                .config
                .get("sql")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| "table_input missing `sql` for SQL pushdown".to_string())?;
            let cleaned = base_sql.trim_end_matches(';');
            format!("({cleaned}) AS _smeltd_src")
        }
        SourceKind::ParquetInput | SourceKind::CsvFileInput | SourceKind::DataGrid => {
            "_smeltd_src".to_string()
        }
    };

    let compiled_sql = compile_sql(&base_from, &transforms)?;

    Ok(ColumnarPlan {
        source: source.clone(),
        source_kind,
        sink: sink.clone(),
        compiled_sql,
    })
}

/// Classifies a source node and validates that its config is supported in columnar mode.
fn classify_source(node: &SpecNode) -> std::result::Result<SourceKind, String> {
    match node.node_type.as_str() {
        "table_input" => Ok(SourceKind::TableInput),
        "parquet_input" => Ok(SourceKind::ParquetInput),
        "csv_file_input" => Ok(SourceKind::CsvFileInput),
        "data_grid" => Ok(SourceKind::DataGrid),
        other => Err(format!(
            "source node `{other}` is not supported in columnar mode"
        )),
    }
}

/// Validates that `node` is a supported sink in columnar mode.
fn check_sink(node: &SpecNode) -> std::result::Result<(), String> {
    match node.node_type.as_str() {
        "parquet_output" | "text_file_output" | "json_output" | "to_result" | "dummy"
        | "table_output" => Ok(()),
        other => Err(format!(
            "sink node `{other}` is not supported in columnar mode"
        )),
    }
}

/// Parses a middle node's config into a [`TransformStep`].
fn parse_transform(node: &SpecNode) -> std::result::Result<TransformStep, String> {
    let value = serde_json::Value::Object(
        node.config
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
    );
    match node.node_type.as_str() {
        "filter_records" => {
            let cfg: FilterRecordsConfig = serde_json::from_value(value)
                .map_err(|e| format!("invalid filter_records config: {e}"))?;
            Ok(TransformStep::Filter(cfg.condition))
        }
        "select_values" => {
            let cfg: SelectValuesConfig = serde_json::from_value(value)
                .map_err(|e| format!("invalid select_values config: {e}"))?;
            Ok(TransformStep::Select(cfg))
        }
        "formula" => {
            let cfg: FormulaConfig = serde_json::from_value(value)
                .map_err(|e| format!("invalid formula config: {e}"))?;
            Ok(TransformStep::Formula(cfg))
        }
        "sort" => {
            let cfg: SortConfig =
                serde_json::from_value(value).map_err(|e| format!("invalid sort config: {e}"))?;
            Ok(TransformStep::Sort(cfg))
        }
        "group_by" | "memory_group_by" => {
            let cfg: GroupConfig = serde_json::from_value(value)
                .map_err(|e| format!("invalid group_by config: {e}"))?;
            Ok(TransformStep::GroupBy(cfg))
        }
        other => Err(format!(
            "transform node `{other}` is not supported in columnar mode"
        )),
    }
}

/// Attempts to execute `p` via DataFusion columnar / SQL pushdown mode.
///
/// - Returns `Ok(None)` when `execution_mode` is `Streaming`, or `Auto` and
///   the pipeline is not eligible (caller falls back to streaming).
/// - Returns `Ok(Some(reports))` when executed via columnar/pushdown mode.
/// - Returns `Err(Error::InvalidDefinition)` when `execution_mode` is
///   `Columnar` and the pipeline is not eligible.
pub(crate) async fn try_execute(
    p: &Pipeline,
    result: &Arc<ResultIo>,
    vars: &Arc<RunVars>,
    env: &Arc<NodeEnv>,
    obs: &dyn Observer,
) -> Result<Option<Vec<StepReport>>> {
    match p.execution_mode {
        ExecutionMode::Streaming => return Ok(None),
        ExecutionMode::Auto | ExecutionMode::Columnar => {}
    }

    let plan = match plan_eligible(p) {
        Ok(plan) => plan,
        Err(reason) => {
            if p.execution_mode == ExecutionMode::Auto {
                tracing::debug!(
                    pipeline = %p.name,
                    reason = %reason,
                    "auto execution_mode falling back to streaming"
                );
                return Ok(None);
            }
            let diag = Diagnostic::error(format!(
                "Pipeline `{}` cannot run in columnar mode: {reason}",
                p.name
            ))
            .under(&KeyPath::root().key("executionMode"));
            return Err(Error::InvalidDefinition(Diagnostics::from(diag)));
        }
    };

    tracing::info!(
        pipeline = %p.name,
        source = %plan.source.node_type,
        sql = %plan.compiled_sql,
        "executing pipeline in DataFusion columnar/pushdown mode"
    );

    let reports = match plan.source_kind {
        SourceKind::TableInput => execute_sql_pushdown(p, &plan, result, vars, env, obs).await?,
        SourceKind::ParquetInput | SourceKind::CsvFileInput | SourceKind::DataGrid => {
            execute_datafusion_local(p, &plan, result, vars, env, obs).await?
        }
    };

    Ok(Some(reports))
}

/// Builds a 2-node streaming [`Pipeline`] connecting `first` to `second`.
fn two_node_pipeline(original: &Pipeline, first: SpecNode, second: SpecNode) -> Pipeline {
    let from = first.id.clone();
    let to = second.id.clone();
    Pipeline {
        api_version: original.api_version.clone(),
        name: original.name.clone(),
        description: original.description.clone(),
        tags: original.tags.clone(),
        params: original.params.clone(),
        timeout: original.timeout,
        execution_mode: ExecutionMode::Streaming,
        nodes: vec![first, second],
        links: vec![Link {
            from,
            to,
            port: None,
            input: None,
            kind: LinkKind::Main,
        }],
        layout: Default::default(),
        notes: Vec::new(),
    }
}

/// Executes a `table_input` pipeline by pushing the compiled SQL directly into
/// `table_input` and running the compact `source -> sink` pipeline.
async fn execute_sql_pushdown(
    original: &Pipeline,
    plan: &ColumnarPlan,
    result: &Arc<ResultIo>,
    vars: &Arc<RunVars>,
    env: &Arc<NodeEnv>,
    obs: &dyn Observer,
) -> Result<Vec<StepReport>> {
    let mut pushed_source = plan.source.clone();
    pushed_source.config.insert(
        "sql".to_string(),
        serde_json::Value::String(plan.compiled_sql.clone()),
    );

    let compact = two_node_pipeline(original, pushed_source, plan.sink.clone());
    let compact_reports =
        pipeline::execute_streaming(&compact, result, vars, env, obs, None).await?;
    Ok(expand_reports(original, plan, compact_reports))
}

/// Executes a file (`parquet_input`, `csv_file_input`) or `data_grid` pipeline
/// by collecting the source's Arrow batches, evaluating the compiled SQL inside
/// DataFusion, and streaming the resulting batches into the real sink node.
async fn execute_datafusion_local(
    original: &Pipeline,
    plan: &ColumnarPlan,
    result: &Arc<ResultIo>,
    vars: &Arc<RunVars>,
    env: &Arc<NodeEnv>,
    obs: &dyn Observer,
) -> Result<Vec<StepReport>> {
    let started = Instant::now();

    // 1. Run the real source node to produce Arrow RecordBatches using the run's NodeEnv.
    let source_node = env
        .registry
        .build_node(&plan.source.id, &plan.source.node_type, &plan.source.config)
        .map_err(|d| Error::InvalidDefinition(Diagnostics::from(d)))?;
    let collected: Arc<Mutex<Vec<RecordBatch>>> = Arc::default();
    let collector_node: Box<dyn Node> = Box::new(BatchCollectorNode(Arc::clone(&collected)));

    let read_pipe = two_node_pipeline(original, plan.source.clone(), plan.sink.clone());
    let read_reports = pipeline::execute_built(
        &read_pipe,
        vec![vec![source_node], vec![collector_node]],
        result,
        vars,
        env,
        obs,
        None,
    )
    .await?;

    if let Some(failed) = read_reports
        .iter()
        .find(|r| r.status != StepStatus::Succeeded)
    {
        let msg = failed
            .error
            .as_ref()
            .map_or_else(|| "source failed".to_string(), |d| d.summary.clone());
        return Ok(failed_reports(original, &plan.source.id, msg, started));
    }

    let source_batches = std::mem::take(
        &mut *collected
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
    );

    // 2. Register into DataFusion and run the compiled columnar SQL plan.
    let cfg = SessionConfig::new().set_bool(IDENT_NORMALIZATION, false);
    let ctx = SessionContext::new_with_config(cfg);

    let input_batch = match concat_or_empty(source_batches) {
        Ok(b) => b,
        Err(err_msg) => return Ok(failed_reports(original, &plan.source.id, err_msg, started)),
    };
    if let Err(e) = ctx.register_batch("_smeltd_src", input_batch) {
        return Ok(failed_reports(
            original,
            &plan.source.id,
            format!("DataFusion failed to register source batch: {e}"),
            started,
        ));
    }

    let out_batches = match run_df_query(&ctx, &plan.compiled_sql).await {
        Ok(b) => b,
        Err(err_msg) => {
            return Ok(failed_reports(original, &plan.source.id, err_msg, started));
        }
    };

    let row_count: u64 = out_batches.iter().map(|b| b.num_rows() as u64).sum();
    let df_elapsed = started.elapsed();

    // 3. Feed DataFusion's output batches into the real sink node.
    let sink_node = env
        .registry
        .build_node(&plan.sink.id, &plan.sink.node_type, &plan.sink.config)
        .map_err(|d| Error::InvalidDefinition(Diagnostics::from(d)))?;
    let feed_node: Box<dyn Node> = Box::new(BatchFeedNode(out_batches));

    let write_pipe = two_node_pipeline(original, plan.source.clone(), plan.sink.clone());
    let mut compact_reports = pipeline::execute_built(
        &write_pipe,
        vec![vec![feed_node], vec![sink_node]],
        result,
        vars,
        env,
        obs,
        None,
    )
    .await?;

    if let Some(src_rep) = compact_reports.first_mut() {
        let total_ms = u64::try_from(df_elapsed.as_millis()).unwrap_or(u64::MAX);
        src_rep.duration_ms = src_rep.duration_ms.max(total_ms);
        src_rep.records_out = row_count;
        src_rep.records_per_sec = throughput(0, row_count, 0, df_elapsed);
    }

    Ok(expand_reports(original, plan, compact_reports))
}

/// Concatenates batches into one [`RecordBatch`] (or returns an empty batch).
fn concat_or_empty(batches: Vec<RecordBatch>) -> std::result::Result<RecordBatch, String> {
    if batches.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::new(
            arrow_schema::Schema::empty(),
        )));
    }
    if batches.len() == 1 {
        return Ok(batches
            .into_iter()
            .next()
            .unwrap_or_else(|| RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty()))));
    }
    let schema = batches[0].schema();
    arrow_select::concat::concat_batches(&schema, &batches)
        .map_err(|e| format!("failed to concatenate source batches: {e}"))
}

/// Executes `sql` in `ctx` and collects all output [`RecordBatch`]es.
async fn run_df_query(
    ctx: &SessionContext,
    sql: &str,
) -> std::result::Result<Vec<RecordBatch>, String> {
    let df = ctx
        .sql(sql)
        .await
        .map_err(|e| format!("DataFusion SQL plan error: {e}"))?;
    df.collect()
        .await
        .map_err(|e| format!("DataFusion execution error: {e}"))
}

/// Expands the 2 compact reports (`source`, `sink`) back into one [`StepReport`]
/// per node in `original.nodes` order.
fn expand_reports(
    original: &Pipeline,
    plan: &ColumnarPlan,
    compact_reports: Vec<StepReport>,
) -> Vec<StepReport> {
    let mut by_id: HashMap<String, StepReport> = compact_reports
        .into_iter()
        .map(|r| (r.id.clone(), r))
        .collect();

    let (source_status, source_rows) = by_id
        .get(&plan.source.id)
        .map_or((StepStatus::Succeeded, 0), |r| (r.status, r.records_out));

    original
        .nodes
        .iter()
        .map(|n| {
            if let Some(rep) = by_id.remove(&n.id) {
                rep
            } else {
                StepReport {
                    id: n.id.clone(),
                    step_type: n.node_type.clone(),
                    status: source_status,
                    records_in: source_rows,
                    records_out: source_rows,
                    records_error: 0,
                    records_per_sec: 0.0,
                    duration_ms: 0,
                    runs: None,
                    error: None,
                    retries: Vec::new(),
                    children: None,
                }
            }
        })
        .collect()
}

/// Builds a failed report set when DataFusion planning or execution fails before the sink runs.
fn failed_reports(
    original: &Pipeline,
    failed_id: &str,
    message: String,
    started: Instant,
) -> Vec<StepReport> {
    let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    original
        .nodes
        .iter()
        .map(|n| {
            let is_failed = n.id == failed_id;
            StepReport {
                id: n.id.clone(),
                step_type: n.node_type.clone(),
                status: if is_failed {
                    StepStatus::Failed
                } else {
                    StepStatus::Cancelled
                },
                records_in: 0,
                records_out: 0,
                records_error: 0,
                records_per_sec: 0.0,
                duration_ms: if is_failed { elapsed_ms } else { 0 },
                runs: None,
                error: is_failed.then(|| Diagnostic::error(message.clone())),
                retries: Vec::new(),
                children: None,
            }
        })
        .collect()
}

/// Internal collector sink used to capture Arrow batches from a source node.
struct BatchCollectorNode(Arc<Mutex<Vec<RecordBatch>>>);

impl Node for BatchCollectorNode {
    /// Collects every incoming batch into the shared vector.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        let BatchCollectorNode(buf) = *self;
        Box::pin(async move {
            while let Some(batch) = io.input.recv().await {
                if batch.num_rows() > 0 {
                    buf.lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .push(batch);
                }
            }
            Ok(())
        })
    }
}

/// Minimal internal source node that emits pre-computed DataFusion [`RecordBatch`]es.
struct BatchFeedNode(Vec<RecordBatch>);

impl Node for BatchFeedNode {
    /// Sends each pre-computed batch downstream.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        let BatchFeedNode(batches) = *self;
        Box::pin(async move {
            for batch in batches {
                if batch.num_rows() == 0 {
                    continue;
                }
                if !io.output.send(batch).await {
                    break;
                }
            }
            Ok(())
        })
    }
}
