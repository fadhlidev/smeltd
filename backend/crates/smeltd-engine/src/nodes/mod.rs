//! Built-in pipeline node types, one file each (config, implementation, tests).
//! [`register`] adds them all to a registry.

pub mod generate_records;
pub mod write_to_log;

use crate::registry::Registry;

/// Adds every built-in node type to `r`.
pub(crate) fn register(r: &mut Registry) {
    r.register_node::<generate_records::GenerateRecords>()
        .register_node::<write_to_log::WriteToLog>();
}

/// Helpers shared by node tests: build configs, run a node on given batches.
#[cfg(test)]
pub(crate) mod testing {
    use std::sync::Arc;

    use arrow_array::RecordBatch;
    use serde::de::DeserializeOwned;
    use smeltd_core::Diagnostic;
    use tokio::sync::mpsc;

    use crate::pipeline::{Input, Node, NodeIo, Output, Stats};

    /// Reads a config struct from JSON, panicking on bad fixtures.
    pub fn config<C: DeserializeOwned>(v: serde_json::Value) -> C {
        serde_json::from_value(v).expect("fixture config")
    }

    /// Node io whose output feeds the returned receiver. `input` is the
    /// receiver the node reads from, if any.
    pub fn io(input: Option<mpsc::Receiver<RecordBatch>>) -> (NodeIo, mpsc::Receiver<RecordBatch>) {
        let stats = Arc::new(Stats::default());
        let (tx, rx) = mpsc::channel(1024);
        let mut output = Output::new(stats.clone());
        output.connect(None, tx);
        let io = NodeIo {
            step: "test".into(),
            input: Input::new(input, stats),
            output,
        };
        (io, rx)
    }

    /// Runs `node` with `input` as its incoming batches and returns what it sent.
    /// With no input batches the node runs as a source.
    pub async fn collect(
        node: Box<dyn Node>,
        input: Vec<RecordBatch>,
    ) -> Result<Vec<RecordBatch>, Diagnostic> {
        let rx = (!input.is_empty()).then(|| {
            let (tx, rx) = mpsc::channel(input.len());
            for b in input {
                tx.try_send(b).expect("capacity fits");
            }
            rx
        });
        let (io, mut out) = io(rx);
        node.run(io).await?;
        let mut batches = Vec::new();
        while let Ok(b) = out.try_recv() {
            batches.push(b);
        }
        Ok(batches)
    }
}
