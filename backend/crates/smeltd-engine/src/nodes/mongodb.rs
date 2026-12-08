//! `mongodb_output`, `mongodb_input`, and `mongodb_execute`: official MongoDB
//! Rust driver connectors for writing collections, querying documents, and
//! running database commands.

use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use futures_util::TryStreamExt as _;
use mongodb::Client;
use mongodb::bson::{Bson, Document};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Converts one Arrow cell into a [`Bson`] value.
fn cell_to_bson(col: &dyn Array, row: usize) -> Bson {
    if col.is_null(row) {
        return Bson::Null;
    }
    if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        return Bson::Int64(a.value(row));
    }
    if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
        return Bson::Double(a.value(row));
    }
    if let Some(a) = col.as_any().downcast_ref::<BooleanArray>() {
        return Bson::Boolean(a.value(row));
    }
    Bson::String(array_value_to_string(col, row).unwrap_or_default())
}

/// `mongodb_output` node type marker.
pub struct MongodbOutput;

/// Config of [`MongodbOutput`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MongodbOutputConfig {
    /// MongoDB connection URI (e.g. `mongodb://127.0.0.1:27017`).
    pub uri: String,
    /// Target database name.
    pub database: String,
    /// Target collection name.
    pub collection: String,
    /// Truncate (drop) the collection before inserting (default `false`).
    #[serde(default)]
    pub truncate: bool,
}

impl NodeSpec for MongodbOutput {
    const TYPE: &'static str = "mongodb_output";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "database";
    type Config = MongodbOutputConfig;
    const DESCRIPTION: &'static str =
        "Inserts incoming records as BSON documents into a MongoDB collection.";
    const EXAMPLE: &'static str = r#"- id: write_mongo
  type: mongodb_output
  uri: mongodb://127.0.0.1:27017
  database: analytics
  collection: orders
"#;

    /// Validates non-blank `uri`, `database`, and `collection`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        for (k, v) in [
            ("uri", &config.uri),
            ("database", &config.database),
            ("collection", &config.collection),
        ] {
            if v.trim().is_empty() {
                return Err(Diagnostic::error(format!("`{k}` must not be blank."))
                    .at_path(KeyPath::root().key(k)));
            }
        }
        Ok(Box::new(MongodbOutputRunner { config }))
    }
}

/// Runnable `mongodb_output` node.
struct MongodbOutputRunner {
    /// Validated config.
    config: MongodbOutputConfig,
}

impl Node for MongodbOutputRunner {
    /// Inserts each incoming batch into the target MongoDB collection.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let client = Client::with_uri_str(&self.config.uri)
                .await
                .map_err(|e| Diagnostic::error(format!("MongoDB connect failed: {e}")))?;
            let coll = client
                .database(&self.config.database)
                .collection::<Document>(&self.config.collection);

            if self.config.truncate {
                coll.drop()
                    .await
                    .map_err(|e| Diagnostic::error(format!("MongoDB drop failed: {e}")))?;
            }

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let mut docs = Vec::with_capacity(batch.num_rows());
                for row in 0..batch.num_rows() {
                    let mut doc = Document::new();
                    for (ci, f) in schema.fields().iter().enumerate() {
                        doc.insert(
                            f.name().clone(),
                            cell_to_bson(batch.column(ci).as_ref(), row),
                        );
                    }
                    docs.push(doc);
                }
                if !docs.is_empty() {
                    coll.insert_many(docs).await.map_err(|e| {
                        Diagnostic::error(format!("MongoDB insert_many failed: {e}"))
                    })?;
                }
                let _ = io.output.send(batch).await;
            }
            Ok(())
        })
    }
}

/// `mongodb_input` node type marker.
pub struct MongodbInput;

/// Config of [`MongodbInput`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MongodbInputConfig {
    /// MongoDB connection URI (e.g. `mongodb://127.0.0.1:27017`).
    pub uri: String,
    /// Source database name.
    pub database: String,
    /// Source collection name.
    pub collection: String,
    /// Optional JSON filter document (e.g. `{"status": "active"}`).
    #[serde(default)]
    pub filter: Option<String>,
    /// Output column name receiving each document serialized as JSON (default `"document"`).
    #[serde(default = "default_document_field")]
    pub document_field: String,
    /// Optional maximum number of documents to emit.
    #[serde(default)]
    pub limit: Option<i64>,
}

/// Default `document_field`.
fn default_document_field() -> String {
    "document".to_string()
}

impl NodeSpec for MongodbInput {
    const TYPE: &'static str = "mongodb_input";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "database";
    type Config = MongodbInputConfig;
    const DESCRIPTION: &'static str = "Reads documents from a MongoDB collection (with optional JSON filter and limit) and emits them as JSON text.";
    const EXAMPLE: &'static str = r#"- id: read_mongo
  type: mongodb_input
  uri: mongodb://127.0.0.1:27017
  database: analytics
  collection: orders
"#;

    /// Validates non-blank `uri`, `database`, `collection`, and optional JSON `filter`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        for (k, v) in [
            ("uri", &config.uri),
            ("database", &config.database),
            ("collection", &config.collection),
        ] {
            if v.trim().is_empty() {
                return Err(Diagnostic::error(format!("`{k}` must not be blank."))
                    .at_path(KeyPath::root().key(k)));
            }
        }
        if let Some(f) = &config.filter
            && !f.trim().is_empty()
            && serde_json::from_str::<Document>(f).is_err()
        {
            return Err(Diagnostic::error("`filter` must be a valid JSON object.")
                .at_path(KeyPath::root().key("filter")));
        }
        Ok(Box::new(MongodbInputRunner { config }))
    }
}

/// Runnable `mongodb_input` node.
struct MongodbInputRunner {
    /// Validated config.
    config: MongodbInputConfig,
}

impl Node for MongodbInputRunner {
    /// Queries the collection and emits each document serialized as JSON text.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let client = Client::with_uri_str(&self.config.uri)
                .await
                .map_err(|e| Diagnostic::error(format!("MongoDB connect failed: {e}")))?;
            let coll = client
                .database(&self.config.database)
                .collection::<Document>(&self.config.collection);

            let filter_doc: Document = match &self.config.filter {
                Some(f) if !f.trim().is_empty() => serde_json::from_str(f)
                    .map_err(|e| Diagnostic::error(format!("Invalid filter JSON: {e}")))?,
                _ => Document::new(),
            };
            let mut find = coll.find(filter_doc);
            if let Some(lim) = self.config.limit {
                find = find.limit(lim);
            }
            let mut cursor = find
                .await
                .map_err(|e| Diagnostic::error(format!("MongoDB find failed: {e}")))?;

            let mut doc_b = StringBuilder::new();
            let mut count = 0usize;
            while let Some(doc) = cursor
                .try_next()
                .await
                .map_err(|e| Diagnostic::error(format!("MongoDB cursor error: {e}")))?
            {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                let json_str = serde_json::to_string(&doc).unwrap_or_default();
                doc_b.append_value(json_str);
                count += 1;
            }
            if count > 0 {
                let schema = Arc::new(Schema::new(vec![Field::new(
                    &self.config.document_field,
                    DataType::Utf8,
                    false,
                )]));
                let batch =
                    RecordBatch::try_new(schema, vec![Arc::new(doc_b.finish()) as ArrayRef])
                        .map_err(|e| {
                            Diagnostic::error("Failed building MongoDB batch.")
                                .with_detail(e.to_string())
                        })?;
                let _ = io.output.send(batch).await;
            }
            Ok(())
        })
    }
}

/// `mongodb_execute` node type marker.
pub struct MongodbExecute;

/// Config of [`MongodbExecute`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MongodbExecuteConfig {
    /// MongoDB connection URI (e.g. `mongodb://127.0.0.1:27017`).
    pub uri: String,
    /// Target database name.
    pub database: String,
    /// JSON command document to run (e.g. `{"ping": 1}`).
    pub command: String,
    /// Output column name receiving the JSON command response (default `"result"`).
    #[serde(default = "default_result_field")]
    pub result_field: String,
}

/// Default `result_field`.
fn default_result_field() -> String {
    "result".to_string()
}

impl NodeSpec for MongodbExecute {
    const TYPE: &'static str = "mongodb_execute";
    const CATEGORY: Category = Category::Scripting;
    const ICON: &'static str = "terminal";
    type Config = MongodbExecuteConfig;
    const DESCRIPTION: &'static str = "Executes a MongoDB database command document (e.g. `{\"ping\": 1}`) and emits the JSON response.";
    const EXAMPLE: &'static str = r#"- id: mongo_cmd
  type: mongodb_execute
  uri: mongodb://127.0.0.1:27017
  database: analytics
  command: '{"ping": 1}'
"#;

    /// Validates non-blank `uri`, `database`, and JSON `command`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.uri.trim().is_empty() {
            return Err(
                Diagnostic::error("`uri` must not be blank.").at_path(KeyPath::root().key("uri"))
            );
        }
        if config.database.trim().is_empty() {
            return Err(Diagnostic::error("`database` must not be blank.")
                .at_path(KeyPath::root().key("database")));
        }
        if serde_json::from_str::<Document>(&config.command).is_err() {
            return Err(Diagnostic::error("`command` must be a valid JSON object.")
                .at_path(KeyPath::root().key("command")));
        }
        Ok(Box::new(MongodbExecuteRunner { config }))
    }
}

/// Runnable `mongodb_execute` node.
struct MongodbExecuteRunner {
    /// Validated config.
    config: MongodbExecuteConfig,
}

impl Node for MongodbExecuteRunner {
    /// Runs `command` against `database` and emits one row with the JSON response.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let client = Client::with_uri_str(&self.config.uri)
                .await
                .map_err(|e| Diagnostic::error(format!("MongoDB connect failed: {e}")))?;
            let cmd_doc: Document = serde_json::from_str(&self.config.command)
                .map_err(|e| Diagnostic::error(format!("Invalid command JSON: {e}")))?;
            let resp = client
                .database(&self.config.database)
                .run_command(cmd_doc)
                .await
                .map_err(|e| Diagnostic::error(format!("MongoDB run_command failed: {e}")))?;

            let mut res_b = StringBuilder::new();
            res_b.append_value(serde_json::to_string(&resp).unwrap_or_default());
            let schema = Arc::new(Schema::new(vec![Field::new(
                &self.config.result_field,
                DataType::Utf8,
                false,
            )]));
            let batch = RecordBatch::try_new(schema, vec![Arc::new(res_b.finish()) as ArrayRef])
                .map_err(|e| {
                    Diagnostic::error("Failed building MongoDB execute batch.")
                        .with_detail(e.to_string())
                })?;
            let _ = io.output.send(batch).await;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::StringArray;
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[test]
    fn validates_mongodb_configs() {
        let bad_in: MongodbInputConfig = config(json!({
            "uri": "mongodb://localhost:27017",
            "database": "db",
            "collection": "c",
            "filter": "not-json"
        }));
        assert!(MongodbInput::build(bad_in).is_err());

        let bad_ex: MongodbExecuteConfig = config(json!({
            "uri": "mongodb://localhost:27017",
            "database": "db",
            "command": "not-json"
        }));
        assert!(MongodbExecute::build(bad_ex).is_err());
    }

    /// End-to-end MongoDB 7 testcontainer test (run with `--ignored` against Podman/Docker).
    #[tokio::test]
    #[ignore = "requires container runtime (Podman/Docker)"]
    async fn mongodb_testcontainer_output_input_execute_e2e() {
        use std::time::Duration;
        use testcontainers::core::{IntoContainerPort as _, WaitFor};
        use testcontainers::runners::AsyncRunner as _;
        use testcontainers::{GenericImage, ImageExt as _};

        let container = GenericImage::new("docker.io/library/mongo", "7")
            .with_exposed_port(27017.tcp())
            .with_wait_for(WaitFor::message_on_stdout("Waiting for connections"))
            .with_startup_timeout(Duration::from_secs(60))
            .start()
            .await
            .expect("start mongo");
        let port = container.get_host_port_ipv4(27017).await.expect("port");
        let uri = format!("mongodb://127.0.0.1:{port}");

        let schema = Arc::new(Schema::new(vec![
            Field::new("sku", DataType::Utf8, false),
            Field::new("qty", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["A1", "B2"])),
                Arc::new(Int64Array::from(vec![5, 10])),
            ],
        )
        .expect("batch");

        let out_cfg: MongodbOutputConfig = config(json!({
            "uri": uri,
            "database": "smeltd_test",
            "collection": "items"
        }));
        collect(
            MongodbOutput::build(out_cfg).expect("build out"),
            vec![batch],
        )
        .await
        .expect("write");

        let in_cfg: MongodbInputConfig = config(json!({
            "uri": uri,
            "database": "smeltd_test",
            "collection": "items",
            "filter": "{\"sku\": \"B2\"}"
        }));
        let read = collect(MongodbInput::build(in_cfg).expect("build in"), vec![])
            .await
            .expect("read");
        assert_eq!(read[0].num_rows(), 1);
        let doc = read[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str")
            .value(0);
        assert!(doc.contains("\"sku\":\"B2\""));

        let ex_cfg: MongodbExecuteConfig = config(json!({
            "uri": uri,
            "database": "smeltd_test",
            "command": "{\"ping\": 1}"
        }));
        let ping = collect(MongodbExecute::build(ex_cfg).expect("build ex"), vec![])
            .await
            .expect("exec");
        let ping_json = ping[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str")
            .value(0);
        assert!(ping_json.contains("\"ok\""));
    }
}
