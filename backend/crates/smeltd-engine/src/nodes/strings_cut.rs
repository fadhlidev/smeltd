//! `strings_cut`: extracts Unicode-safe substrings (`from..to`) from one or
//! more text columns, either replacing them in place or appending new columns.
//!
//! ```yaml
//! - id: cut_prefix
//!   type: strings_cut
//!   fields:
//!     - { in_field: sku, out_field: sku_prefix, from: 0, to: 3 }
//! ```

use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct StringsCut;

/// One substring extraction specification.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CutSpec {
    /// Input column name.
    pub in_field: String,
    /// Optional output column name (replaces `in_field` in place when omitted).
    #[serde(default)]
    pub out_field: Option<String>,
    /// 0-based inclusive start character index (default `0`).
    #[serde(default)]
    pub from: usize,
    /// Optional 0-based exclusive end character index (slices to end of string when omitted).
    #[serde(default)]
    pub to: Option<usize>,
}

/// Config of [`StringsCut`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StringsCutConfig {
    /// One or more substring cut rules.
    pub fields: Vec<CutSpec>,
}

impl NodeSpec for StringsCut {
    const TYPE: &'static str = "strings_cut";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "scissors";
    type Config = StringsCutConfig;
    const DESCRIPTION: &'static str = "Extracts Unicode-safe substrings from one or more text columns into new or existing fields.";
    const EXAMPLE: &'static str = r#"- id: cut_prefix
  type: strings_cut
  fields:
    - { in_field: sku, out_field: sku_prefix, from: 0, to: 3 }
"#;

    /// Validates non-empty `fields` and `from <= to`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.fields.is_empty() {
            return Err(
                Diagnostic::error("`fields` must contain at least one rule.")
                    .at_path(KeyPath::root().key("fields")),
            );
        }
        for (i, f) in config.fields.iter().enumerate() {
            if let Some(to) = f.to
                && to < f.from
            {
                return Err(
                    Diagnostic::error("`to` must be greater than or equal to `from`.")
                        .at_path(KeyPath::root().key("fields").index(i).key("to")),
                );
            }
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Slices `s` by Unicode character positions `from..to`.
fn cut_chars(s: &str, from: usize, to: Option<usize>) -> String {
    match to {
        Some(end) => s
            .chars()
            .skip(from)
            .take(end.saturating_sub(from))
            .collect(),
        None => s.chars().skip(from).collect(),
    }
}

/// Runnable `strings_cut` node.
struct Runner {
    /// Validated config.
    config: StringsCutConfig,
}

impl Node for Runner {
    /// Applies every substring cut rule across incoming batches.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
                let mut cols = batch.columns().to_vec();
                let rows = batch.num_rows();

                for spec in &self.config.fields {
                    let idx = schema.index_of(&spec.in_field).map_err(|_| {
                        Diagnostic::error(format!(
                            "Column \"{}\" not found in input.",
                            spec.in_field
                        ))
                    })?;
                    let src = batch.column(idx);
                    let mut b = StringBuilder::with_capacity(rows, rows * 8);
                    for row in 0..rows {
                        if src.is_null(row) {
                            b.append_null();
                        } else {
                            let s = array_value_to_string(src, row).unwrap_or_default();
                            b.append_value(cut_chars(&s, spec.from, spec.to));
                        }
                    }
                    let arr = Arc::new(b.finish()) as ArrayRef;

                    match &spec.out_field {
                        Some(out_name) if !out_name.trim().is_empty() => {
                            fields.push(Arc::new(Field::new(out_name, DataType::Utf8, true)));
                            cols.push(arr);
                        }
                        _ => {
                            fields[idx] =
                                Arc::new(Field::new(&spec.in_field, DataType::Utf8, true));
                            cols[idx] = arr;
                        }
                    }
                }

                let out =
                    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                        Diagnostic::error("Failed to build strings_cut batch.")
                            .with_detail(e.to_string())
                    })?;
                if !io.output.send(out).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Array, StringArray};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn cuts_unicode_substrings_in_place_and_into_new_column() {
        let schema = Arc::new(Schema::new(vec![Field::new("sku", DataType::Utf8, true)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![
                Some("PRD-12345"),
                Some("élan-99"),
                None,
            ]))],
        )
        .expect("batch");

        let cfg: StringsCutConfig = config(json!({
            "fields": [
                { "in_field": "sku", "out_field": "prefix", "from": 0, "to": 3 },
                { "in_field": "sku", "from": 4 }
            ]
        }));
        let out = collect(StringsCut::build(cfg).expect("build"), vec![batch])
            .await
            .expect("run");
        let rest = out[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        let prefix = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert_eq!(prefix.value(0), "PRD");
        assert_eq!(rest.value(0), "12345");
        assert_eq!(prefix.value(1), "éla");
        assert_eq!(rest.value(1), "-99");
        assert!(prefix.is_null(2));
        assert!(rest.is_null(2));
    }
}
