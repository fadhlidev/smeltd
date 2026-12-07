//! `xml_join`: inserts XML fragments from a `source` info stream before the
//! closing `target_tag` of an XML document column in the main stream.
//!
//! ```yaml
//! - id: merge_xml
//!   type: xml_join
//!   target_field: doc_xml
//!   source_field: item_xml
//!   target_tag: items
//!   result_field: merged_xml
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
pub struct XmlJoin;

/// Config of [`XmlJoin`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct XmlJoinConfig {
    /// Column in the main stream containing the target XML document.
    pub target_field: String,
    /// Column in the `source` info stream containing XML fragments to insert.
    pub source_field: String,
    /// Element tag name inside `target_field` where fragments are inserted before `</target_tag>`.
    pub target_tag: String,
    /// Output column name for the combined XML string (default `"result_xml"`).
    #[serde(default = "default_result_field")]
    pub result_field: String,
}

/// Default `result_field`.
fn default_result_field() -> String {
    "result_xml".to_string()
}

impl NodeSpec for XmlJoin {
    const TYPE: &'static str = "xml_join";
    const CATEGORY: Category = Category::Join;
    const ICON: &'static str = "code-xml";
    const INPUTS: &'static [&'static str] = &["source"];
    type Config = XmlJoinConfig;
    const DESCRIPTION: &'static str = "Joins XML fragments from a `source` info stream into a target XML document column before the closing `target_tag`.";
    const EXAMPLE: &'static str = r#"- id: merge_xml
  type: xml_join
  target_field: doc_xml
  source_field: item_xml
  target_tag: items
  result_field: merged_xml
"#;

    /// Validates non-blank field names and `target_tag`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        for (k, v) in [
            ("target_field", &config.target_field),
            ("source_field", &config.source_field),
            ("target_tag", &config.target_tag),
        ] {
            if v.trim().is_empty() {
                return Err(Diagnostic::error(format!("`{k}` must not be blank."))
                    .at_path(KeyPath::root().key(k)));
            }
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `xml_join` node.
struct Runner {
    /// Validated config.
    config: XmlJoinConfig,
}

impl Node for Runner {
    /// Collects XML fragments from `source`, then splices them into each target XML row.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut src_in = io.info.take("source");
            let mut joined_fragments = String::new();
            while let Some(sbatch) = src_in.recv().await {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                let s_idx = sbatch
                    .schema()
                    .index_of(&self.config.source_field)
                    .map_err(|_| {
                        Diagnostic::error(format!(
                            "Column \"{}\" not found in `source` stream.",
                            self.config.source_field
                        ))
                    })?;
                let col = sbatch.column(s_idx);
                for row in 0..sbatch.num_rows() {
                    if !col.is_null(row) {
                        joined_fragments
                            .push_str(&array_value_to_string(col, row).unwrap_or_default());
                    }
                }
            }

            let closing = format!("</{}>", self.config.target_tag);
            let self_closing = format!("<{}/>", self.config.target_tag);
            let replacement_open = format!("<{}>", self.config.target_tag);

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let t_idx = schema.index_of(&self.config.target_field).map_err(|_| {
                    Diagnostic::error(format!(
                        "Column \"{}\" not found in main stream.",
                        self.config.target_field
                    ))
                })?;
                let col = batch.column(t_idx);
                let mut res_b = StringBuilder::new();
                for row in 0..batch.num_rows() {
                    if col.is_null(row) {
                        res_b.append_null();
                        continue;
                    }
                    let doc = array_value_to_string(col, row).unwrap_or_default();
                    let merged = if let Some(pos) = doc.find(&closing) {
                        format!("{}{}{}", &doc[..pos], joined_fragments, &doc[pos..])
                    } else if let Some(pos) = doc.find(&self_closing) {
                        format!(
                            "{}{replacement_open}{joined_fragments}{closing}{}",
                            &doc[..pos],
                            &doc[pos + self_closing.len()..]
                        )
                    } else {
                        doc
                    };
                    res_b.append_value(merged);
                }

                let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
                fields.push(Arc::new(Field::new(
                    &self.config.result_field,
                    DataType::Utf8,
                    true,
                )));
                let mut cols = batch.columns().to_vec();
                cols.push(Arc::new(res_b.finish()) as ArrayRef);
                let out =
                    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                        Diagnostic::error("Failed to build xml_join batch.")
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
    use arrow_array::StringArray;
    use serde_json::json;
    use smeltd_spec::Movement;

    use super::*;
    use crate::nodes::testing::config;
    use crate::pipeline::{InfoInputs, Input, NodeIo, Output, Stats};

    #[tokio::test]
    async fn joins_xml_fragments_into_target_document() {
        let stats = Arc::new(Stats::default());
        let (mtx, mrx) = async_channel::bounded(4);
        let (stx, srx) = async_channel::bounded(4);
        let (otx, orx) = async_channel::bounded(4);

        let main_b = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("doc", DataType::Utf8, false)])),
            vec![Arc::new(StringArray::from(vec!["<order><items/></order>"]))],
        )
        .expect("main");
        let src_b = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("frag", DataType::Utf8, false)])),
            vec![Arc::new(StringArray::from(vec![
                "<i id=\"1\"/>",
                "<i id=\"2\"/>",
            ]))],
        )
        .expect("src");
        mtx.try_send(main_b).expect("send m");
        drop(mtx);
        stx.try_send(src_b).expect("send s");
        drop(stx);

        let mut output = Output::new(Movement::Copy, stats.clone());
        output.connect(None, otx);
        let io = NodeIo {
            step: "xj".into(),
            input: Input::new(Some(mrx), stats.clone()),
            streams: Vec::new(),
            info: InfoInputs::new(
                vec![("source".into(), Input::new(Some(srx), stats.clone()))],
                stats,
            ),
            output,
            result: Arc::default(),
            vars: Arc::default(),
            env: Arc::default(),
        };

        let cfg: XmlJoinConfig = config(json!({
            "target_field": "doc",
            "source_field": "frag",
            "target_tag": "items",
            "result_field": "out_xml"
        }));
        XmlJoin::build(cfg)
            .expect("build")
            .run(io)
            .await
            .expect("run");

        let out = orx.try_recv().expect("out");
        let merged = out
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert_eq!(
            merged.value(0),
            "<order><items><i id=\"1\"/><i id=\"2\"/></items></order>"
        );
    }
}
