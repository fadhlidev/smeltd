//! `hierarchical_json_output`: writes incoming records as nested JSON objects
//! (supporting dot-separated field paths and `json` columns) to a file, an
//! `output_field`, or both, passing the records on.
//!
//! ```yaml
//! - id: build_json
//!   type: hierarchical_json_output
//!   file: out/customers.json
//!   pretty: true
//!   fields:
//!     - { name: id, path: "id" }
//!     - { name: name, path: "customer.name" }
//!     - { name: city, path: "customer.address.city" }
//! ```

use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{Array as _, ArrayRef, RecordBatch};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::{Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Map, Value};
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use super::file_write::{self, Charset, Pick, Plan, WriteOptions};
use super::json_output::{Compression, Layout};
use crate::nodes::file_read::arrow_problem;
use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types::{self, Format};

/// Node type marker.
pub struct HierarchicalJsonOutput;

/// One field placed into the nested JSON object.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HierJsonField {
    /// Incoming field name.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub name: String,
    /// Dot-separated target JSON path (e.g. `"customer.address.city"`). Defaults to `name`.
    #[serde(default)]
    pub path: Option<String>,
    /// Optional value format (writes the formatted value as a JSON string).
    #[serde(default)]
    pub format: Option<Format>,
}

/// Config of [`HierarchicalJsonOutput`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HierarchicalJsonOutputConfig {
    /// Optional file to write (local path or VFS URL).
    #[serde(default)]
    pub file: Option<String>,
    /// Optional login for remote files (`storages/<name>.yaml`).
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
    /// Optional new `json` field holding each record's nested JSON string.
    #[serde(default)]
    pub output_field: Option<String>,
    /// File layout: `array` (default) or `lines` (JSON Lines).
    #[serde(default)]
    pub layout: Layout,
    /// Optional wrapper key around the array (`array` layout only).
    #[serde(default)]
    pub block: Option<String>,
    /// Pretty-print JSON with indentation (`array` layout or `output_field`).
    #[serde(default)]
    pub pretty: bool,
    /// Include null fields as JSON `null` (default `true`; `false` omits nulls).
    #[serde(default = "yes")]
    pub nulls: bool,
    /// Character set of the file (default `"UTF-8"`).
    #[serde(default = "utf8")]
    pub encoding: String,
    /// Compression of the file (`none` or `gzip`).
    #[serde(default)]
    pub compression: Compression,
    /// Append to an existing file (`lines` layout only).
    #[serde(default)]
    pub append: bool,
    /// Fields and their dot-separated target paths. Leave out for every incoming field.
    #[serde(default)]
    pub fields: Option<Vec<HierJsonField>>,
}

/// Default `true`.
fn yes() -> bool {
    true
}

/// Default character set.
fn utf8() -> String {
    "UTF-8".to_owned()
}

impl NodeSpec for HierarchicalJsonOutput {
    const TYPE: &'static str = "hierarchical_json_output";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "braces";
    type Config = HierarchicalJsonOutputConfig;
    const DESCRIPTION: &'static str = "Converts incoming records into nested hierarchical JSON objects using dot-separated paths and writes them to a file, a `json` field, or both.";
    const EXAMPLE: &'static str = r#"- id: build_json
  type: hierarchical_json_output
  file: out/customers.json
  pretty: true
  fields:
    - { name: id, path: "id" }
    - { name: name, path: "customer.name" }
    - { name: city, path: "customer.address.city" }
"#;
    const SINGLE_COPY: bool = true;

    /// Validates target, layout, paths, encoding, and fields.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Writer {
            spec: check(config)?,
        }))
    }
}

/// Checked runtime spec.
struct Checked {
    /// Optional target file.
    file: Option<String>,
    /// Optional remote storage.
    storage: Option<crate::vfs::StorageRef>,
    /// Optional added `json` field name.
    output_field: Option<String>,
    /// Array vs JSON Lines.
    layout: Layout,
    /// Optional wrapper key for `array`.
    block: Option<String>,
    /// Indented JSON.
    pretty: bool,
    /// Emit nulls.
    nulls: bool,
    /// Charset for file writing.
    charset: Charset,
    /// Gzip compression.
    gzip: bool,
    /// Append mode (`lines` only).
    append: bool,
    /// Optional configured picks and split dot-paths.
    fields: Option<(Vec<Pick>, Vec<Vec<String>>)>,
}

/// Validates config and rejects conflicting dot-paths (e.g. `a` and `a.b`).
fn check(c: HierarchicalJsonOutputConfig) -> Result<Checked, Diagnostic> {
    if c.file.is_none() && c.output_field.is_none() {
        return Err(
            Diagnostic::error("Set \"file\", \"output_field\", or both.")
                .at_path(KeyPath::root().key("file")),
        );
    }
    if let Some(ref f) = c.file {
        if f.trim().is_empty() {
            return Err(
                Diagnostic::error("\"file\" can't be empty.").at_path(KeyPath::root().key("file"))
            );
        }
        crate::vfs::check_name(f, KeyPath::root().key("file"))?;
    }
    if let Some(ref of) = c.output_field
        && of.trim().is_empty()
    {
        return Err(Diagnostic::error("\"output_field\" can't be empty.")
            .at_path(KeyPath::root().key("output_field")));
    }
    if c.block.is_some() && c.layout != Layout::Array {
        return Err(
            Diagnostic::error("\"block\" can only be used with \"layout: array\".")
                .at_path(KeyPath::root().key("block")),
        );
    }
    if c.append && c.layout != Layout::Lines {
        return Err(
            Diagnostic::error("\"append\" can only be used with \"layout: lines\".")
                .at_path(KeyPath::root().key("append")),
        );
    }
    if c.pretty && c.layout == Layout::Lines && c.file.is_some() {
        return Err(
            Diagnostic::error("\"pretty\" can't be used with \"layout: lines\".")
                .at_path(KeyPath::root().key("pretty")),
        );
    }
    let charset = Charset::parse(&c.encoding)?;
    let fields = if let Some(list) = c.fields {
        let mut picks = Vec::with_capacity(list.len());
        let mut paths: Vec<Vec<String>> = Vec::with_capacity(list.len());
        for (i, f) in list.into_iter().enumerate() {
            let base = KeyPath::root().key("fields").index(i);
            let raw_path = f.path.unwrap_or_else(|| f.name.clone());
            let segs: Vec<String> = raw_path.split('.').map(str::to_owned).collect();
            if segs.iter().any(|s| s.trim().is_empty()) {
                return Err(Diagnostic::error(format!(
                    "\"{raw_path}\" has an empty path segment."
                ))
                .at_path(base.key("path")));
            }
            for prev in &paths {
                let min = prev.len().min(segs.len());
                if prev[..min] == segs[..min] {
                    return Err(Diagnostic::error(format!(
                        "Path \"{raw_path}\" conflicts with \"{}\".",
                        prev.join(".")
                    ))
                    .at_path(base.key("path")));
                }
            }
            picks.push(Pick {
                name: f.name,
                key: Some(raw_path),
                format: f.format,
            });
            paths.push(segs);
        }
        file_write::check_fields(&picks)?;
        Some((picks, paths))
    } else {
        None
    };
    Ok(Checked {
        file: c.file,
        storage: c.storage,
        output_field: c.output_field,
        layout: c.layout,
        block: c.block,
        pretty: c.pretty,
        nulls: c.nulls,
        charset,
        gzip: c.compression == Compression::Gzip,
        append: c.append,
        fields,
    })
}

/// Runnable [`HierarchicalJsonOutput`].
struct Writer {
    /// Checked spec.
    spec: Checked,
}

/// Cached per-schema projection plan, target JSON paths, and field value types.
struct BatchPlan {
    /// Column projection and formatting plan.
    plan: Plan,
    /// Split JSON path segments per projected column.
    paths: Vec<Vec<String>>,
    /// Logical value type per projected column (`None` if untyped).
    vtypes: Vec<Option<ValueType>>,
}

impl Node for Writer {
    /// Encodes every record as nested JSON, writing to file and/or `output_field`.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut sink = match &self.spec.file {
                Some(file) => {
                    let place = io.vars.place(file, self.spec.storage.as_ref())?;
                    let (mut s, _) = file_write::create(
                        file,
                        &place,
                        WriteOptions {
                            charset: self.spec.charset,
                            gzip: self.spec.gzip,
                            append: self.spec.append,
                        },
                    )
                    .await?;
                    if self.spec.layout == Layout::Array {
                        if let Some(ref b) = self.spec.block {
                            let key = serde_json::to_string(b).unwrap_or_default();
                            s.write(&format!("{{{key}:[")).await?;
                        } else {
                            s.write("[").await?;
                        }
                        if self.spec.pretty {
                            s.write("\n").await?;
                        }
                    }
                    Some(s)
                }
                None => None,
            };

            let mut plans: PlanCache<BatchPlan> = PlanCache::default();
            let mut wrote_any = false;
            let mut file_buf = String::with_capacity(64 * 1024);

            while let Some(batch) = io.input.recv().await {
                if let Some(ref of) = self.spec.output_field
                    && batch.schema().field_with_name(of).is_ok()
                {
                    return Err(Diagnostic::error(format!(
                        "The records already have a field \"{of}\". Pick another \"output_field\"."
                    ))
                    .at_path(KeyPath::root().key("output_field")));
                }
                let BatchPlan {
                    plan,
                    paths,
                    vtypes,
                } = plans.get(batch.schema_ref(), |schema| {
                    let (picks_slice, paths): (Option<&[Pick]>, Vec<Vec<String>>) =
                        match &self.spec.fields {
                            Some((p, segs)) => (Some(p.as_slice()), segs.clone()),
                            None => (
                                None,
                                schema
                                    .fields()
                                    .iter()
                                    .map(|f| vec![f.name().clone()])
                                    .collect(),
                            ),
                        };
                    let plan = Plan::new(picks_slice, schema)?;
                    let vtypes = match &self.spec.fields {
                        Some((p, _)) => p
                            .iter()
                            .map(|pick| {
                                if pick.format.is_some() {
                                    Some(ValueType::String)
                                } else {
                                    schema
                                        .field_with_name(&pick.name)
                                        .ok()
                                        .and_then(types::value_type)
                                }
                            })
                            .collect(),
                        None => schema
                            .fields()
                            .iter()
                            .map(|f| types::value_type(f))
                            .collect(),
                    };
                    Ok(BatchPlan {
                        plan,
                        paths,
                        vtypes,
                    })
                })?;

                let projected = plan.apply(&batch)?;
                let mut field_out =
                    self.spec.output_field.as_ref().map(|_| {
                        StringBuilder::with_capacity(batch.num_rows(), batch.num_rows() * 64)
                    });
                file_buf.clear();
                {
                    let opts = FormatOptions::default();
                    let formatters: Vec<ArrayFormatter<'_>> = projected
                        .columns()
                        .iter()
                        .map(|c| {
                            ArrayFormatter::try_new(c.as_ref(), &opts).map_err(|e| {
                                Diagnostic::error("Could not format a column for JSON.")
                                    .with_detail(e.to_string())
                            })
                        })
                        .collect::<Result<_, _>>()?;

                    for row in 0..projected.num_rows() {
                        let mut root = Map::new();
                        for (((col, fmt), segs), vtype) in projected
                            .columns()
                            .iter()
                            .zip(&formatters)
                            .zip(paths.iter())
                            .zip(vtypes.iter())
                        {
                            let val = if !col.is_valid(row) {
                                if !self.spec.nulls {
                                    continue;
                                }
                                Value::Null
                            } else {
                                let text = fmt.value(row).to_string();
                                parse_typed(&text, *vtype)
                            };
                            insert_path(&mut root, segs, val);
                        }
                        let obj = Value::Object(root);
                        let json_str = if self.spec.pretty {
                            serde_json::to_string_pretty(&obj).unwrap_or_else(|_| "{}".to_owned())
                        } else {
                            serde_json::to_string(&obj).unwrap_or_else(|_| "{}".to_owned())
                        };
                        if let Some(ref mut sb) = field_out {
                            sb.append_value(&json_str);
                        }
                        if sink.is_some() {
                            match self.spec.layout {
                                Layout::Array => {
                                    if wrote_any {
                                        file_buf.push(',');
                                        if self.spec.pretty {
                                            file_buf.push('\n');
                                        }
                                    }
                                    file_buf.push_str(&json_str);
                                }
                                Layout::Lines => {
                                    file_buf.push_str(&json_str);
                                    file_buf.push('\n');
                                }
                            }
                            wrote_any = true;
                        }
                    }
                }

                if let Some(ref mut s) = sink {
                    s.write(&file_buf).await?;
                }
                let out_batch =
                    if let (Some(name), Some(mut sb)) = (&self.spec.output_field, field_out) {
                        let mut fields: Vec<Field> = batch
                            .schema()
                            .fields()
                            .iter()
                            .map(|f| f.as_ref().clone())
                            .collect();
                        fields.push(types::field(name, ValueType::Json, None));
                        let mut cols = batch.columns().to_vec();
                        cols.push(Arc::new(sb.finish()) as ArrayRef);
                        RecordBatch::try_new(
                            Arc::new(Schema::new_with_metadata(
                                fields,
                                batch.schema().metadata().clone(),
                            )),
                            cols,
                        )
                        .map_err(arrow_problem)?
                    } else {
                        batch
                    };
                if !io.output.send(out_batch).await {
                    break;
                }
            }

            if let Some(mut s) = sink {
                if self.spec.layout == Layout::Array {
                    if self.spec.pretty && wrote_any {
                        s.write("\n").await?;
                    }
                    if self.spec.block.is_some() {
                        s.write("]}").await?;
                    } else {
                        s.write("]").await?;
                    }
                }
                s.finish().await?;
            }
            Ok(())
        })
    }
}

/// Converts a formatted cell string into the appropriate `serde_json::Value`.
fn parse_typed(text: &str, vtype: Option<ValueType>) -> Value {
    match vtype {
        Some(ValueType::Integer) => text
            .parse::<i64>()
            .map(Value::from)
            .unwrap_or_else(|_| Value::String(text.to_owned())),
        Some(ValueType::Number) => text
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map(Value::Number)
            .unwrap_or_else(|| Value::String(text.to_owned())),
        Some(ValueType::Boolean) => match text {
            "true" => Value::Bool(true),
            "false" => Value::Bool(false),
            _ => Value::String(text.to_owned()),
        },
        Some(ValueType::Json) => {
            serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_owned()))
        }
        _ => Value::String(text.to_owned()),
    }
}

/// Inserts `val` into nested JSON object `map` following `segs`.
fn insert_path(map: &mut Map<String, Value>, segs: &[String], val: Value) {
    let Some((first, rest)) = segs.split_first() else {
        return;
    };
    if rest.is_empty() {
        map.insert(first.clone(), val);
        return;
    }
    let entry = map
        .entry(first.clone())
        .or_insert_with(|| Value::Object(Map::new()));
    if let Value::Object(child) = entry {
        insert_path(child, rest, val);
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray as _;
    use arrow_array::{Int64Array, StringArray};
    use serde_json::json;

    use super::*;
    use crate::nodes::file_read::tests::{temp_dir, text};
    use crate::nodes::testing::config;
    use crate::pipeline::run_detached;

    /// Builds nested JSON objects via dot-paths into both a file and `output_field`.
    #[tokio::test]
    async fn writes_nested_json_to_file_and_field() {
        let dir = temp_dir("hjson-out");
        let path = dir.join("out.json");
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
            (
                "city",
                Arc::new(StringArray::from(vec!["Jakarta"])) as ArrayRef,
            ),
        ])
        .expect("batch");
        let node = HierarchicalJsonOutput::build(config(json!({
            "file": text(&path),
            "output_field": "doc",
            "fields": [
                { "name": "id", "path": "id" },
                { "name": "city", "path": "customer.address.city" }
            ]
        })))
        .expect("build");
        let d = run_detached(node, Some(vec![batch]), &[])
            .await
            .expect("runs");
        assert_eq!(d.rows(), 1);
        let doc_str = d.batches[0]
            .column_by_name("doc")
            .expect("doc")
            .as_string::<i32>()
            .value(0);
        let parsed: Value = serde_json::from_str(doc_str).expect("json");
        assert_eq!(parsed["id"], 1);
        assert_eq!(parsed["customer"]["address"]["city"], "Jakarta");

        let file_val: Value =
            serde_json::from_str(&std::fs::read_to_string(&path).expect("read")).expect("json");
        assert_eq!(file_val[0], parsed);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Validates conflicting paths, missing targets, and layout constraints.
    #[test]
    fn checks_config() {
        assert!(HierarchicalJsonOutput::build(config(json!({}))).is_err());
        assert!(
            HierarchicalJsonOutput::build(config(json!({
                "file": "a.json", "layout": "lines", "block": "x"
            })))
            .is_err()
        );
        assert!(
            HierarchicalJsonOutput::build(config(json!({
                "file": "a.json",
                "fields": [
                    { "name": "a", "path": "x" },
                    { "name": "b", "path": "x.y" }
                ]
            })))
            .is_err()
        );
        assert!(
            serde_json::from_value::<HierarchicalJsonOutputConfig>(json!({
                "file": "a.json", "nope": 1
            }))
            .is_err()
        );
    }
}
