//! `join_records_cartesian_product`: pairs every record of the main input
//! with every record of the `other` input.
//!
//! ```yaml
//! - id: every_size_per_product
//!   type: join_records_cartesian_product
//!   other_prefix: "s_"            # optional: renames every other field
//!   memory_mb: 256                # optional: most the other records may take
//! ```
//!
//! The link carrying the other records is marked `input: other`; the main
//! records come on the main input. The whole `other` stream is held in
//! memory, so keep it the smaller side; holding more than `memory_mb`
//! fails the node. Main records are sent as they come, each followed by
//! all other records in arrival order. The output holds the main fields,
//! then the other ones; an other field named like a main one needs
//! `other_prefix`. With no records on one side nothing is paired: one
//! empty batch still carries the joined fields when both sides' fields are
//! known. Filter the pairs afterwards with `filter_records`.
//!
//! Main records arriving before the other stream ends are held too, up to
//! another `memory_mb`, then they wait; so one node feeding both inputs
//! doesn't stall the run unless its main records outgrow that.

mod plan;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::{Schema, SchemaRef};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::plan_cache::PlanCache;
use super::spool::{check_memory, default_memory_mb};
use crate::pipeline::{Input, Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use plan::{Plan, rename};

/// Input name of the side held in memory.
const OTHER: &str = "other";

/// Node type marker.
pub struct JoinRecordsCartesianProduct;

/// Config of [`JoinRecordsCartesianProduct`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CartesianConfig {
    /// Put in front of every field name of the `other` input, to keep names
    /// apart.
    #[serde(default)]
    pub other_prefix: Option<String>,
    /// Memory in MiB the `other` records may take. Main records arriving
    /// before the other stream ends are held within the same amount again.
    #[serde(default = "default_memory_mb")]
    pub memory_mb: u32,
}

impl NodeSpec for JoinRecordsCartesianProduct {
    const TYPE: &'static str = "join_records_cartesian_product";
    const CATEGORY: Category = Category::Join;
    const ICON: &'static str = "grid-3x3";
    type Config = CartesianConfig;
    const DESCRIPTION: &'static str = "Pairs every record of the main input with every record of the `other` input, which is held in memory.";
    const EXAMPLE: &'static str = r#"- id: every_size_per_product
  type: join_records_cartesian_product   # the `other` link sets `input: other`
  other_prefix: "s_"                     # optional: renames every other field
"#;
    const INPUTS: &'static [&'static str] = &[OTHER];
    // Every copy would get the whole other input and pair it again.
    const SINGLE_COPY: bool = true;

    /// Checks the prefix and the memory limit; field names are checked
    /// once both sides' fields are known.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.other_prefix.as_deref() == Some("") {
            return Err(Diagnostic::error(
                "\"other_prefix\" can't be empty. Leave it out instead.",
            )
            .at_path(KeyPath::root().key("other_prefix")));
        }
        check_memory(config.memory_mb)?;
        let limit = usize::try_from(config.memory_mb)
            .unwrap_or(usize::MAX)
            .saturating_mul(1024 * 1024);
        Ok(Box::new(Pairer { config, limit }))
    }
}

/// Runnable [`JoinRecordsCartesianProduct`].
struct Pairer {
    /// Checked config.
    config: CartesianConfig,
    /// Bytes the held records may take.
    limit: usize,
}

impl Node for Pairer {
    /// Holds the other stream, then pairs each main batch with it.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let prefix = self.config.other_prefix.as_deref();
            let mut other_in = io.info.take(OTHER);
            let (other, early) = hold(&mut io.input, &mut other_in, self.limit).await?;
            let other = other.map(|o| rename(&o, prefix)).transpose()?;
            let mut plans = PlanCache::default();
            let mut sent = false;
            let mut early = early.into_iter();
            loop {
                let main = match early.next() {
                    Some(b) => b,
                    None => match io.input.recv().await {
                        Some(b) => b,
                        None => break,
                    },
                };
                let Some(other) = &other else {
                    // No other fields: nothing to pair, but every main record
                    // is still read so the sender isn't left waiting.
                    continue;
                };
                let plan = plans.get(main.schema_ref(), |s| {
                    Plan::new(s, &other.schema(), prefix.is_some())
                })?;
                for range in Plan::chunks(&main, other) {
                    sent = true;
                    if !io.output.send(plan.pairs(&main, other, range)?).await {
                        return Ok(());
                    }
                }
                if !sent {
                    sent = true;
                    if !io
                        .output
                        .send(RecordBatch::new_empty(plan.schema().clone()))
                        .await
                    {
                        return Ok(());
                    }
                }
            }
            Ok(())
        })
    }
}

/// Reads the whole `other` stream into one batch (`None` when no batch came
/// at all), reading main batches meanwhile while they take less than
/// `limit`, so a node feeding both sides doesn't stall. Returns the held
/// main batches too, in arrival order.
///
/// # Errors
/// The other records change fields or outgrow `limit`.
async fn hold(
    main: &mut Input,
    other: &mut Input,
    limit: usize,
) -> Result<(Option<RecordBatch>, Vec<RecordBatch>), Diagnostic> {
    let mut parts: Vec<RecordBatch> = Vec::new();
    let mut early = Vec::new();
    let (mut held, mut early_held, mut main_open) = (0_usize, 0_usize, true);
    loop {
        tokio::select! {
            b = other.recv() => match b {
                Some(b) => {
                    held = held.saturating_add(b.get_array_memory_size());
                    if held > limit {
                        return Err(too_big());
                    }
                    if let Some(first) = parts.first() {
                        check_fields(first.schema_ref(), b.schema_ref())?;
                    }
                    parts.push(b);
                }
                None => break,
            },
            b = main.recv(), if main_open && early_held < limit => match b {
                Some(b) => {
                    early_held = early_held.saturating_add(b.get_array_memory_size());
                    early.push(b);
                }
                None => main_open = false,
            },
        }
    }
    let Some(first) = parts.first() else {
        return Ok((None, early));
    };
    // Batches may differ in nullability only; nullable fields hold them all.
    let fields: Vec<_> = first
        .schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone().with_nullable(true))
        .collect();
    let schema = Arc::new(Schema::new_with_metadata(
        fields,
        first.schema().metadata().clone(),
    ));
    let parts: Vec<RecordBatch> = parts
        .iter()
        .map(|b| {
            RecordBatch::try_new_with_options(
                schema.clone(),
                b.columns().to_vec(),
                &RecordBatchOptions::new().with_row_count(Some(b.num_rows())),
            )
        })
        .collect::<Result<_, _>>()
        .map_err(gather_failed)?;
    let all = arrow_select::concat::concat_batches(&schema, &parts).map_err(gather_failed)?;
    Ok((Some(all), early))
}

/// Fails when `b` doesn't have the names and types of `first`.
fn check_fields(first: &SchemaRef, b: &SchemaRef) -> Result<(), Diagnostic> {
    let same = first.fields().len() == b.fields().len()
        && first
            .fields()
            .iter()
            .zip(b.fields())
            .all(|(x, y)| x.name() == y.name() && x.data_type() == y.data_type());
    if same {
        return Ok(());
    }
    Err(Diagnostic::error(
        "The \"other\" records changed fields midway. Every other record must have the same fields.",
    ))
}

/// The other records outgrew the memory limit.
fn too_big() -> Diagnostic {
    Diagnostic::error(
        "The \"other\" records don't fit in \"memory_mb\". Raise it, or feed the smaller stream to \"other\".",
    )
    .at_path(KeyPath::root().key("memory_mb"))
}

/// Arrow refusing to gather the other records; not expected after the
/// field check.
fn gather_failed(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("The \"other\" records could not be gathered.").with_detail(e.to_string())
}
