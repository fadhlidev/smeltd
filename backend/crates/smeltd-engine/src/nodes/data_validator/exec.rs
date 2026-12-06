//! Execution of [`super::DataValidator`].

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Array as _, ArrayRef, BooleanArray, RecordBatch};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::{DataType, Schema};
use arrow_select::filter::filter_record_batch;
use smeltd_core::{Diagnostic, KeyPath};

use super::{Checked, CheckedRule};
use crate::nodes::file_read::arrow_problem;
use crate::nodes::keys::find as find_field;
use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo, Rejection};

/// Runnable `data_validator` node.
pub(super) struct Validator {
    /// Validated configuration.
    spec: Checked,
}

impl Validator {
    /// Creates a validator for `spec`.
    pub(super) fn new(spec: Checked) -> Self {
        Self { spec }
    }
}

impl Node for Validator {
    /// Evaluates rules on each batch, sending valid records on and rejecting failures.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut plans: PlanCache<Vec<usize>> = PlanCache::default();
            while let Some(batch) = io.input.recv().await {
                if batch.num_rows() == 0 {
                    continue;
                }
                let indices =
                    plans.get(batch.schema_ref(), |schema| resolve(&self.spec, schema))?;
                let (kept, rejections) = validate_batch(&self.spec, &batch, indices)?;
                if !rejections.is_empty() {
                    io.output.reject(&batch, &rejections).await?;
                }
                if kept.num_rows() > 0 && !io.output.send(kept).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

/// Resolves each rule's target column index against `schema`.
fn resolve(spec: &Checked, schema: &Schema) -> Result<Vec<usize>, Diagnostic> {
    spec.rules
        .iter()
        .enumerate()
        .map(|(i, r)| {
            find_field(
                schema,
                &r.field,
                KeyPath::root().key("rules").index(i).key("field"),
            )
        })
        .collect()
}

/// Evaluates all rules over `batch`, returning `(kept_batch, rejections)`.
fn validate_batch(
    spec: &Checked,
    batch: &RecordBatch,
    indices: &[usize],
) -> Result<(RecordBatch, Vec<Rejection>), Diagnostic> {
    let rows = batch.num_rows();
    let opts = FormatOptions::default();
    let formatters: Vec<ArrayFormatter<'_>> = indices
        .iter()
        .map(|&i| {
            ArrayFormatter::try_new(batch.column(i).as_ref(), &opts).map_err(|e| {
                Diagnostic::error("Could not format a column for validation.")
                    .with_detail(e.to_string())
            })
        })
        .collect::<Result<_, _>>()?;

    let mut keep = Vec::with_capacity(rows);
    let mut rejections = Vec::new();

    for row in 0..rows {
        let mut first_code: Option<&str> = None;
        let mut first_field: Option<&str> = None;
        let mut messages: Vec<String> = Vec::new();

        for ((rule, &col_idx), fmt) in spec.rules.iter().zip(indices).zip(&formatters) {
            let col = batch.column(col_idx);
            if let Some(msg) = check_cell(rule, col, fmt, row) {
                if first_code.is_none() {
                    first_code = Some(&rule.code);
                    first_field = Some(&rule.field);
                }
                messages.push(msg);
                if !spec.report_all_errors {
                    break;
                }
            }
        }

        if let Some(code) = first_code {
            keep.push(false);
            let mut rej = Rejection::new(row, code, messages.join("; "));
            if let Some(f) = first_field {
                rej = rej.on_field(f);
            }
            rejections.push(rej);
        } else {
            keep.push(true);
        }
    }

    if rejections.is_empty() {
        return Ok((batch.clone(), rejections));
    }
    let mask = BooleanArray::from(keep);
    let kept = filter_record_batch(batch, &mask).map_err(arrow_problem)?;
    Ok((kept, rejections))
}

/// Validates a single cell against `rule`, returning `Some(message)` on failure.
fn check_cell(
    rule: &CheckedRule,
    col: &ArrayRef,
    fmt: &ArrayFormatter<'_>,
    row: usize,
) -> Option<String> {
    let fail = |default: String| Some(rule.description.clone().unwrap_or(default));

    if col.is_null(row) {
        if !rule.null_allowed {
            return fail(format!("Field \"{}\" must not be null.", rule.field));
        }
        return None;
    }
    if rule.only_null_allowed {
        return fail(format!("Field \"{}\" must be null.", rule.field));
    }

    let text = fmt.value(row).to_string();

    if rule.only_numeric_allowed && (text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit())) {
        return fail(format!(
            "Field \"{}\" must contain only digits.",
            rule.field
        ));
    }
    if let Some(min_l) = rule.min_length
        && text.chars().count() < min_l
    {
        return fail(format!(
            "Field \"{}\" is shorter than minimum length {min_l}.",
            rule.field
        ));
    }
    if let Some(max_l) = rule.max_length
        && text.chars().count() > max_l
    {
        return fail(format!(
            "Field \"{}\" exceeds maximum length {max_l}.",
            rule.field
        ));
    }
    if rule.min_value.is_some() || rule.max_value.is_some() {
        let Some(num) = numeric_at(col, row, &text) else {
            return fail(format!("Field \"{}\" is not numeric.", rule.field));
        };
        if let Some(min_v) = rule.min_value
            && num < min_v
        {
            return fail(format!(
                "Field \"{}\" value {num} is below minimum {min_v}.",
                rule.field
            ));
        }
        if let Some(max_v) = rule.max_value
            && num > max_v
        {
            return fail(format!(
                "Field \"{}\" value {num} exceeds maximum {max_v}.",
                rule.field
            ));
        }
    }
    if let Some(ref p) = rule.start_string
        && !text.starts_with(p.as_str())
    {
        return fail(format!("Field \"{}\" must start with \"{p}\".", rule.field));
    }
    if let Some(ref s) = rule.end_string
        && !text.ends_with(s.as_str())
    {
        return fail(format!("Field \"{}\" must end with \"{s}\".", rule.field));
    }
    if let Some(ref p) = rule.start_string_not_allowed
        && text.starts_with(p.as_str())
    {
        return fail(format!(
            "Field \"{}\" must not start with \"{p}\".",
            rule.field
        ));
    }
    if let Some(ref s) = rule.end_string_not_allowed
        && text.ends_with(s.as_str())
    {
        return fail(format!(
            "Field \"{}\" must not end with \"{s}\".",
            rule.field
        ));
    }
    if let Some(ref re) = rule.regex_expected
        && !re.is_match(&text)
    {
        return fail(format!(
            "Field \"{}\" did not match expected pattern.",
            rule.field
        ));
    }
    if let Some(ref re) = rule.regex_not_allowed
        && re.is_match(&text)
    {
        return fail(format!(
            "Field \"{}\" matched a disallowed pattern.",
            rule.field
        ));
    }
    if let Some(ref allowed) = rule.allowed_values
        && !allowed.iter().any(|v| v == &text)
    {
        return fail(format!(
            "Field \"{}\" value \"{text}\" is not in allowed values.",
            rule.field
        ));
    }
    None
}

/// Extracts a numeric `f64` from `col` at `row`, falling back to parsing `text`.
fn numeric_at(col: &ArrayRef, row: usize, text: &str) -> Option<f64> {
    match col.data_type() {
        #[allow(clippy::cast_precision_loss)]
        DataType::Int64 => Some(col.as_primitive::<Int64Type>().value(row) as f64),
        DataType::Float64 => Some(col.as_primitive::<Float64Type>().value(row)),
        _ => text.trim().parse::<f64>().ok(),
    }
}
