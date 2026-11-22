//! `data_grid`: emits a fixed set of records written out in the definition,
//! row by row. Handy for tests, demos and small reference tables.
//!
//! Every value is read like text read by any other node: it goes through the
//! same [`Converter`] as `generate_records`, so masks and parsing match.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, StringArray};
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types::{self, BadValueOr, Converter, Format};

/// Node type marker.
pub struct DataGrid;

/// Config of [`DataGrid`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DataGridConfig {
    /// Fields of every record, in order.
    pub fields: Vec<GridField>,
    /// Records, each a list with one value per field (`null` for empty).
    #[serde(default)]
    pub rows: Vec<Vec<serde_json::Value>>,
}

/// One field of the grid.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GridField {
    /// Field name.
    pub name: String,
    /// Field type.
    #[serde(rename = "type", default = "string_type")]
    pub ty: ValueType,
    /// How text values are read, e.g. `mask: "%d/%m/%Y"` for dates.
    #[serde(default)]
    pub format: Format,
}

/// Default field type.
fn string_type() -> ValueType {
    ValueType::String
}

impl NodeSpec for DataGrid {
    const TYPE: &'static str = "data_grid";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "table-2";
    type Config = DataGridConfig;
    const DESCRIPTION: &'static str = "Emits a fixed set of records written out in the definition, row by row. Handy for tests, demos and small reference tables.";
    const EXAMPLE: &'static str = r#"- id: countries
  type: data_grid
  fields:
    - { name: code }
    - { name: population, type: integer }
  rows:
    - [ID, 281000000]
    - [SG, 6000000]
"#;

    /// Converts the whole grid up front, so every bad value is reported while
    /// the file is checked, at `rows[r][f]`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let width = config.fields.len();
        if width == 0 {
            return Err(Diagnostic::error("A data grid needs at least one field.")
                .at_path(KeyPath::root().key("fields")));
        }
        if let Some((r, row)) = config
            .rows
            .iter()
            .enumerate()
            .find(|(_, row)| row.len() != width)
        {
            return Err(Diagnostic::error(format!(
                "Row {} has {} value{}, but there {} {width} field{}.",
                r + 1,
                row.len(),
                plural(row.len()),
                if width == 1 { "is" } else { "are" },
                plural(width)
            ))
            .with_detail("use null for an empty value")
            .at_path(KeyPath::root().key("rows").index(r)));
        }
        let mut fields = Vec::with_capacity(width);
        let mut columns = Vec::with_capacity(width);
        for (i, f) in config.fields.iter().enumerate() {
            let (field, column) = column(f, i, &config.rows)?;
            fields.push(field);
            columns.push(column);
        }
        let options = RecordBatchOptions::new().with_row_count(Some(config.rows.len()));
        let batch =
            RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)
                .map_err(|e| {
                    Diagnostic::error("These fields can't be combined into records.")
                        .with_detail(e.to_string())
                        .at_path(KeyPath::root().key("fields"))
                })?;
        Ok(Box::new(Grid { batch }))
    }
}

/// `"s"` for counts other than one.
fn plural(n: usize) -> &'static str {
    if n == 1 { "" } else { "s" }
}

/// Field `i` of every row as one converted Arrow column, or the first value
/// that doesn't fit, pointed at `rows[r][i]`.
fn column(
    f: &GridField,
    i: usize,
    rows: &[Vec<serde_json::Value>],
) -> Result<(Field, ArrayRef), Diagnostic> {
    use serde_json::Value as J;
    let field_at = KeyPath::root().key("fields").index(i);
    let mut texts = Vec::with_capacity(rows.len());
    for (r, row) in rows.iter().enumerate() {
        texts.push(match &row[i] {
            J::Null => None,
            J::String(s) => Some(s.clone()),
            v @ (J::Number(_) | J::Bool(_)) => Some(v.to_string()),
            v if f.ty == ValueType::Json => Some(v.to_string()),
            _ => {
                return Err(Diagnostic::error(format!(
                    "The value of \"{}\" in row {} must be {}, not a list or mapping.",
                    f.name,
                    r + 1,
                    types::describe(f.ty)
                ))
                .at_path(KeyPath::root().key("rows").index(r).index(i)));
            }
        });
    }
    let source: ArrayRef = Arc::new(StringArray::from(texts));
    let converter =
        Converter::new(&DataType::Utf8, f.ty, None, &f.format).map_err(|d| d.under(&field_at))?;
    let column = match converter.convert(&source) {
        Ok(column) => column,
        Err(BadValueOr::Bad(bad)) => {
            return Err(bad
                .to_diagnostic(f.format.mask.as_deref())
                .with_detail(format!("field `{}`, row {}", f.name, bad.row + 1))
                .at_path(KeyPath::root().key("rows").index(bad.row).index(i)));
        }
        Err(BadValueOr::Other(d)) => return Err(d.under(&field_at)),
    };
    let meta = types::field(&f.name, f.ty, None);
    let field = Field::new(&f.name, column.data_type().clone(), true)
        .with_metadata(meta.metadata().clone());
    Ok((field, column))
}

/// Runnable [`DataGrid`].
struct Grid {
    /// Every record of the grid.
    batch: RecordBatch,
}

impl Node for Grid {
    /// Sends the grid in zero-copy slices of at most [`BATCH_ROWS`] records.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let rows = self.batch.num_rows();
            let mut at = 0;
            while at < rows {
                let len = BATCH_ROWS.min(rows - at);
                if !io.output.send(self.batch.slice(at, len)).await {
                    break;
                }
                at += len;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_cast::display::{ArrayFormatter, FormatOptions};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    /// Builds the node from a JSON config.
    fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
        DataGrid::build(config(v))
    }

    /// Value of column `c`, row `r`, as text (`null` for empty).
    fn text(b: &RecordBatch, c: usize, r: usize) -> String {
        ArrayFormatter::try_new(
            b.column(c).as_ref(),
            &FormatOptions::default().with_null("null"),
        )
        .expect("formatter")
        .value(r)
        .to_string()
    }

    /// `(summary, path)` of a build failure.
    fn problem(v: serde_json::Value) -> (String, String) {
        let d = build(v).err().expect("fails");
        (
            d.summary,
            d.location.path.map(|p| p.to_string()).unwrap_or_default(),
        )
    }

    /// Rows come out in order with typed columns; nulls stay empty.
    #[tokio::test]
    async fn emits_rows_typed() {
        let node = build(json!({
            "fields": [
                { "name": "id", "type": "integer" },
                { "name": "name" },
                { "name": "born", "type": "date", "format": { "mask": "%d/%m/%Y" } },
                { "name": "ok", "type": "boolean" },
                { "name": "price", "type": "number", "format": { "decimal": ",", "grouping": "." } },
                { "name": "doc", "type": "json" }
            ],
            "rows": [
                [1, "Ana", "01/02/2000", true, "1.234,5", { "a": 1 }],
                ["2", 7, null, false, null, null]
            ]
        }))
        .expect("build");
        let out = collect(node, Vec::new()).await.expect("run");
        assert_eq!(out.len(), 1);
        let b = &out[0];
        assert_eq!(b.num_rows(), 2);
        assert_eq!(b.column(0).data_type(), &DataType::Int64);
        let row = |r| (0..6).map(|c| text(b, c, r)).collect::<Vec<_>>();
        assert_eq!(
            row(0),
            ["1", "Ana", "2000-02-01", "true", "1234.5", r#"{"a":1}"#]
        );
        assert_eq!(row(1), ["2", "7", "null", "false", "null", "null"]);
        assert_eq!(
            types::value_type(b.schema().field(5)),
            Some(ValueType::Json)
        );
    }

    /// No rows: nothing is sent. Many rows: split into full batches.
    #[tokio::test]
    async fn splits_into_batches() {
        let empty = build(json!({ "fields": [{ "name": "a" }] })).expect("build");
        assert!(collect(empty, Vec::new()).await.expect("run").is_empty());
        let rows: Vec<_> = (0..BATCH_ROWS + 3).map(|i| json!([i])).collect();
        let node = build(json!({ "fields": [{ "name": "n", "type": "integer" }], "rows": rows }))
            .expect("build");
        let out = collect(node, Vec::new()).await.expect("run");
        let sizes: Vec<usize> = out.iter().map(RecordBatch::num_rows).collect();
        assert_eq!(sizes, [BATCH_ROWS, 3]);
        assert_eq!(text(&out[1], 0, 2), (BATCH_ROWS + 2).to_string());
    }

    /// Problems point at the field, the row, or the exact value.
    #[test]
    fn reports_where_the_problem_is() {
        assert_eq!(
            problem(json!({ "fields": [], "rows": [] })),
            (
                "A data grid needs at least one field.".into(),
                "fields".into()
            )
        );
        assert_eq!(
            problem(
                json!({ "fields": [{ "name": "a" }, { "name": "b" }], "rows": [["x", "y"], ["z"]] })
            ),
            (
                "Row 2 has 1 value, but there are 2 fields.".into(),
                "rows[1]".into()
            )
        );
        assert_eq!(
            problem(json!({ "fields": [{ "name": "a" }], "rows": [["x", "y"]] })),
            (
                "Row 1 has 2 values, but there is 1 field.".into(),
                "rows[0]".into()
            )
        );
        assert_eq!(
            problem(
                json!({ "fields": [{ "name": "s" }, { "name": "n", "type": "integer" }],
                            "rows": [["a", 1], ["b", "x"]] })
            ),
            ("\"x\" is not a whole number.".into(), "rows[1][1]".into())
        );
        assert_eq!(
            problem(json!({ "fields": [{ "name": "s" }], "rows": [[[1]]] })),
            (
                "The value of \"s\" in row 1 must be text, not a list or mapping.".into(),
                "rows[0][0]".into()
            )
        );
        let (_, path) = problem(json!({
            "fields": [{ "name": "a" }, { "name": "d", "type": "date", "format": { "mask": "%Q" } }],
            "rows": []
        }));
        assert_eq!(path, "fields[1].format.mask");
    }

    /// Stops early once nobody downstream listens.
    #[tokio::test]
    async fn stops_when_downstream_is_gone() {
        let rows: Vec<_> = (0..BATCH_ROWS * 3).map(|i| json!([i])).collect();
        let node = build(json!({ "fields": [{ "name": "n" }], "rows": rows })).expect("build");
        let (io, rx) = crate::nodes::testing::io(None);
        drop(rx);
        node.run(io).await.expect("run");
    }
}
