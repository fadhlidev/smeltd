//! `get_files_from_result`: sends one record per file the previous workflow
//! task handed on (found with `files_exist`, written, or set with
//! `set_files_in_result`), as a source at the start of a pipeline.
//!
//! ```yaml
//! - id: files
//!   type: get_files_from_result
//! ```
//!
//! Each record has three text fields: `path` (the full name), `name` (the
//! file name without its folder) and `folder` (the folder it sits in). Files
//! come in the order the previous task listed them. Outside a workflow, or
//! after a task that handed on no file, the node sends nothing.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{Schema, SchemaRef};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, ValueType};

use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types::field;
use crate::vfs::Place;

/// Node type marker.
pub struct GetFilesFromResult;

/// Config of [`GetFilesFromResult`]: no keys.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GetFilesFromResultConfig {}

impl NodeSpec for GetFilesFromResult {
    const TYPE: &'static str = "get_files_from_result";
    const CATEGORY: Category = Category::Workflow;
    const ICON: &'static str = "folder-open";
    type Config = GetFilesFromResultConfig;
    const DESCRIPTION: &'static str = "Sends one record per file the previous workflow task handed on, with its `path`, `name` and `folder`, as a source at the start of a pipeline.";
    const EXAMPLE: &'static str = r"- id: files
  type: get_files_from_result
";

    /// Nothing to check.
    fn build(_: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Lister))
    }
}

/// Runnable [`GetFilesFromResult`].
struct Lister;

/// Schema of the records sent: `path`, `name`, `folder`, all text.
fn schema() -> SchemaRef {
    Arc::new(Schema::new(
        ["path", "name", "folder"]
            .map(|n| field(n, ValueType::String, None))
            .to_vec(),
    ))
}

/// The file name and folder of `path`, as handed between tasks: local
/// paths split by the operating system, remote names and archive entries
/// at their last `/` (an entry's folder is the archive plus any folders
/// inside it).
fn split(path: &Path) -> (String, String) {
    let shown = path.display().to_string();
    let place = Place::from_shown(&shown);
    if let Place::Local(p) = &place {
        let name = p.file_name().map(|n| n.to_string_lossy().into_owned());
        let folder = p.parent().map(|d| d.display().to_string());
        return (name.unwrap_or_default(), folder.unwrap_or_default());
    }
    let name = place.name().unwrap_or_default().to_owned();
    let folder = shown
        .strip_suffix(name.as_str())
        .unwrap_or(&shown)
        .trim_end_matches(['/', '!'])
        .to_owned();
    (name, folder)
}

/// The batch for `files`.
///
/// # Errors
/// Only if Arrow rejects the columns, which can't happen.
fn batch(schema: &SchemaRef, files: &[PathBuf]) -> Result<RecordBatch, Diagnostic> {
    let mut path = Vec::with_capacity(files.len());
    let mut name = Vec::with_capacity(files.len());
    let mut folder = Vec::with_capacity(files.len());
    for f in files {
        let (n, d) = split(f);
        path.push(f.display().to_string());
        name.push(n);
        folder.push(d);
    }
    let columns: Vec<ArrayRef> = [path, name, folder]
        .into_iter()
        .map(|c| Arc::new(StringArray::from(c)) as ArrayRef)
        .collect();
    RecordBatch::try_new(Arc::clone(schema), columns).map_err(|e| {
        Diagnostic::error("The previous result's files could not be listed.")
            .with_detail(e.to_string())
    })
}

impl Node for Lister {
    /// Sends the previous task's files in batches of at most
    /// [`BATCH_ROWS`] records, until done or nobody listens.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let result = Arc::clone(&io.result);
            let schema = schema();
            for chunk in result.previous_files().chunks(BATCH_ROWS) {
                if !io.output.send(batch(&schema, chunk)?).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray;
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{config, io};
    use crate::result::{ResultIo, TaskResult};

    /// Runs the node with `files` as the previous task's files.
    async fn run(files: &[&str]) -> Vec<RecordBatch> {
        let node = GetFilesFromResult::build(config(json!({}))).expect("build");
        let (mut io, out) = io(None);
        io.result = Arc::new(ResultIo::new(Arc::new(TaskResult {
            files: files.iter().map(PathBuf::from).collect(),
            ..TaskResult::default()
        })));
        node.run(io).await.expect("run");
        std::iter::from_fn(|| out.try_recv().ok()).collect()
    }

    /// Every record as `[path, name, folder]`.
    fn rows(batches: &[RecordBatch]) -> Vec<[String; 3]> {
        batches
            .iter()
            .flat_map(|b| {
                (0..b.num_rows()).map(move |r| {
                    [0, 1, 2].map(|c| b.column(c).as_string::<i32>().value(r).to_owned())
                })
            })
            .collect()
    }

    /// One record per file, in order, split into name and folder.
    #[tokio::test]
    async fn lists_previous_files() {
        let out = run(&["/data/in/a.csv", "s3://bucket/dir/b.json", "c.txt"]).await;
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].schema(), schema());
        let want = [
            ["/data/in/a.csv", "a.csv", "/data/in"],
            ["s3://bucket/dir/b.json", "b.json", "s3://bucket/dir"],
            ["c.txt", "c.txt", ""],
        ];
        assert_eq!(rows(&out), want.map(|r| r.map(str::to_owned)));
    }

    /// Files inside an archive keep the archive in their folder.
    #[tokio::test]
    async fn splits_archive_entries() {
        let out = run(&["/x/a.zip!sub/b.csv", "/x/a.zip!c.csv"]).await;
        let want = [
            ["/x/a.zip!sub/b.csv", "b.csv", "/x/a.zip!sub"],
            ["/x/a.zip!c.csv", "c.csv", "/x/a.zip"],
        ];
        assert_eq!(rows(&out), want.map(|r| r.map(str::to_owned)));
    }

    /// No previous files: nothing is sent.
    #[tokio::test]
    async fn no_files_sends_nothing() {
        assert!(run(&[]).await.is_empty());
    }

    /// Many files go out in full batches.
    #[tokio::test]
    async fn sends_in_batches() {
        let names: Vec<String> = (0..BATCH_ROWS + 2).map(|i| format!("/f/{i}")).collect();
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let out = run(&refs).await;
        let sizes: Vec<_> = out.iter().map(RecordBatch::num_rows).collect();
        assert_eq!(sizes, [BATCH_ROWS, 2]);
        assert_eq!(rows(&out)[BATCH_ROWS + 1][1], (BATCH_ROWS + 1).to_string());
    }

    /// Stops when nobody listens.
    #[tokio::test]
    async fn stops_when_nobody_listens() {
        let node = GetFilesFromResult::build(config(json!({}))).expect("build");
        let (mut io, out) = io(None);
        drop(out);
        io.result = Arc::new(ResultIo::new(Arc::new(TaskResult {
            files: vec!["/a".into(), "/b".into()],
            ..TaskResult::default()
        })));
        node.run(io).await.expect("run");
    }

    /// Unknown keys are rejected.
    #[test]
    fn rejects_unknown_keys() {
        let r = crate::registry::Registry::builtin();
        let cfg = serde_json::from_value(json!({ "field": "x" })).expect("map");
        assert!(
            r.check_node_config("t", "get_files_from_result", &cfg)
                .is_err()
        );
    }
}
