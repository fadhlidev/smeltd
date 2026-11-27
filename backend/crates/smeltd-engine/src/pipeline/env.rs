//! What a running node can reach beyond its links: the step types, the run
//! context and the run's cancel token. Nodes that run other definitions
//! (sub-pipelines, executors) need all three.

use std::sync::Arc;

use tokio_util::sync::CancellationToken;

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
}

impl NodeEnv {
    /// Environment of a run of `registry` types under `run`, stopped by `cancel`.
    pub fn new(registry: Arc<Registry>, run: Arc<RunContext>, cancel: CancellationToken) -> Self {
        Self {
            registry,
            run,
            cancel,
        }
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
    }
}
