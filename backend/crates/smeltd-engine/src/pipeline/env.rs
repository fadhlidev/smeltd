//! What a running node can reach beyond its links: the step types, the run
//! context and the run's cancel token. Nodes that run other definitions
//! (sub-pipelines, executors) need all three.

use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::RecordBatch;
use async_channel::{Receiver, Sender};
use tokio_util::sync::CancellationToken;

use super::finished::Finished;
use crate::registry::Registry;
use crate::vars::RunContext;

/// Shared by every node of one pipeline run.
#[derive(Clone)]
pub struct NodeEnv {
    /// Step types, to build the nodes of a child definition.
    pub registry: Arc<Registry>,
    /// The run context (values, secrets, folders, files being run).
    pub run: Arc<RunContext>,
    /// Cancelled when the run stops; a child run takes a child of it.
    pub cancel: CancellationToken,
    /// Set when this pipeline runs as a sub-pipeline: where its
    /// `sub_pipeline_input` reads and its `sub_pipeline_output` writes.
    pub sub: Option<Arc<SubPorts>>,
    /// Which nodes of this pipeline finished; set by the executor for each
    /// pipeline it runs.
    pub finished: Arc<Finished>,
}

/// The channels between a `sub_pipeline` node and the pipeline it runs.
#[derive(Debug)]
pub struct SubPorts {
    /// Records the calling node feeds in; taken once by the input node.
    input: Mutex<Option<Receiver<RecordBatch>>>,
    /// Where output nodes send records back to the calling node.
    output: Sender<RecordBatch>,
}

impl SubPorts {
    /// Ports reading from `input` and writing to `output`.
    pub fn new(input: Receiver<RecordBatch>, output: Sender<RecordBatch>) -> Self {
        Self {
            input: Mutex::new(Some(input)),
            output,
        }
    }

    /// The input channel, the first time only: a second input node gets
    /// `None`. Taken once at node start, so the lock is never on a hot path.
    pub fn take_input(&self) -> Option<Receiver<RecordBatch>> {
        self.input
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }

    /// A sender back to the calling node.
    pub fn output(&self) -> Sender<RecordBatch> {
        self.output.clone()
    }
}

impl NodeEnv {
    /// Environment of a run of `registry` types under `run`, stopped by `cancel`.
    pub fn new(registry: Arc<Registry>, run: Arc<RunContext>, cancel: CancellationToken) -> Self {
        Self {
            registry,
            run,
            cancel,
            sub: None,
            finished: Arc::default(),
        }
    }

    /// This environment with `finished` as the finish signals of its nodes.
    #[must_use]
    pub(crate) fn with_finished(mut self, finished: Finished) -> Self {
        self.finished = Arc::new(finished);
        self
    }

    /// This environment with `sub` as its sub-pipeline ports.
    #[must_use]
    pub fn with_sub(mut self, sub: SubPorts) -> Self {
        self.sub = Some(Arc::new(sub));
        self
    }
}

impl Default for NodeEnv {
    /// Built-in step types, a fresh run context reading nothing from the
    /// process, and a token nobody cancels. For nodes run on their own.
    fn default() -> Self {
        /// Built once: detached nodes (benchmarks, tests) make many envs.
        static BUILTIN: std::sync::LazyLock<Arc<Registry>> =
            std::sync::LazyLock::new(|| Arc::new(Registry::builtin()));
        Self::new(
            Arc::clone(&BUILTIN),
            Arc::new(RunContext::new().with_process_env(std::iter::empty::<(String, String)>())),
            CancellationToken::new(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The default env knows the built-in types and is not cancelled.
    #[test]
    fn default_env() {
        let env = NodeEnv::default();
        assert!(env.registry.node_types().any(|t| t == "dummy"));
        assert!(!env.cancel.is_cancelled());
        assert_eq!(env.run.depth(), 0);
        assert!(env.sub.is_none());
    }

    /// The input is handed out once; the output can be cloned.
    #[test]
    fn sub_ports() {
        let (in_tx, in_rx) = async_channel::bounded(1);
        let (out_tx, out_rx) = async_channel::bounded(1);
        let env = NodeEnv::default().with_sub(SubPorts::new(in_rx, out_tx));
        let sub = env.sub.as_ref().expect("sub");
        assert!(sub.take_input().is_some());
        assert!(sub.take_input().is_none());
        let b = RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty()));
        sub.output().try_send(b).expect("send");
        assert_eq!(out_rx.len(), 1);
        drop(in_tx);
    }
}
