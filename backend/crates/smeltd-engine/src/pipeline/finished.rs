//! Which nodes of a pipeline run have finished, so a node can wait for
//! others before it reads its input (`wait_for_nodes`).
//!
//! The executor marks a node finished once its last copy returns. Waiting
//! on a node that gets records, directly or not, from the waiting node is
//! refused: both would wait forever.

use smeltd_core::Diagnostic;
use smeltd_spec::Pipeline;
use tokio::sync::watch;

/// Finish signals of every node of one pipeline run, in file order.
#[derive(Debug, Default)]
pub struct Finished {
    /// Node ids, in file order.
    ids: Vec<Box<str>>,
    /// One signal per node, `true` once it finished.
    signals: Vec<watch::Sender<bool>>,
    /// Per node, every node its records reach (itself included).
    reach: Vec<Vec<bool>>,
}

impl Finished {
    /// Signals for the nodes of `p`, none finished yet.
    pub(crate) fn new(p: &Pipeline) -> Self {
        let ids: Vec<Box<str>> = p.nodes.iter().map(|n| n.id.as_str().into()).collect();
        let index = |id: &str| ids.iter().position(|n| &**n == id);
        let mut next: Vec<Vec<usize>> = vec![Vec::new(); ids.len()];
        for l in &p.links {
            if let (Some(from), Some(to)) = (index(&l.from), index(&l.to)) {
                next[from].push(to);
            }
        }
        let reach = (0..ids.len())
            .map(|start| {
                let mut seen = vec![false; ids.len()];
                let mut todo = vec![start];
                while let Some(i) = todo.pop() {
                    if !std::mem::replace(&mut seen[i], true) {
                        todo.extend(&next[i]);
                    }
                }
                seen
            })
            .collect();
        Self {
            signals: ids.iter().map(|_| watch::Sender::new(false)).collect(),
            ids,
            reach,
        }
    }

    /// Marks node number `i` (file order) finished.
    pub(crate) fn finish(&self, i: usize) {
        if let Some(s) = self.signals.get(i) {
            s.send_replace(true);
        }
    }

    /// Positions of `ids`, checked for node `step` to wait on. Outside a
    /// pipeline (a node run on its own) there are no nodes, so nothing to
    /// wait for.
    ///
    /// # Errors
    /// An id names no node, or a node that gets records from `step`.
    pub fn check(&self, step: &str, ids: &[String]) -> Result<Vec<usize>, Diagnostic> {
        if self.ids.is_empty() {
            return Ok(Vec::new());
        }
        let me = self.position(step);
        ids.iter()
            .map(|id| {
                let Some(i) = self.position(id) else {
                    return Err(Diagnostic::error(format!(
                        "There is no node \"{id}\" to wait for."
                    )));
                };
                if me.is_some_and(|m| self.reach[m][i]) {
                    return Err(Diagnostic::error(format!(
                        "Node \"{id}\" gets records from this node, so waiting for it would never end."
                    )));
                }
                Ok(i)
            })
            .collect()
    }

    /// Waits until every node at `at` (from [`Finished::check`]) finished.
    pub async fn wait(&self, at: &[usize]) {
        for &i in at {
            // The sender lives as long as `self`, so the wait can't fail.
            let _ = self.signals[i].subscribe().wait_for(|done| *done).await;
        }
    }

    /// File position of node `id`.
    fn position(&self, id: &str) -> Option<usize> {
        self.ids.iter().position(|n| &**n == id)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    /// `a -> b -> c`, plus `d` on its own.
    fn line() -> Finished {
        let def = smeltd_spec::Definition::parse(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - { id: a, type: dummy }\n  - { id: b, type: dummy }\n  - { id: c, type: dummy }\n  - { id: d, type: dummy }\nlinks: [{ from: a, to: b }, { from: b, to: c }]\n",
        )
        .expect("parses");
        let smeltd_spec::Definition::Pipeline(p) = def else {
            unreachable!()
        };
        Finished::new(&p)
    }

    /// Upstream and unrelated nodes can be waited for; downstream ones,
    /// the node itself and unknown ids can't.
    #[test]
    fn checks_ids() {
        let f = line();
        assert_eq!(f.check("b", &["a".into(), "d".into()]).expect("ok"), [0, 3]);
        let e = f.check("b", &["c".into()]).expect_err("downstream");
        assert!(e.summary.contains("would never end"), "{e:?}");
        assert!(f.check("b", &["b".into()]).is_err());
        let e = f.check("b", &["x".into()]).expect_err("unknown");
        assert_eq!(e.summary, "There is no node \"x\" to wait for.");
        assert!(f.check("b", &[]).expect("empty").is_empty());
        let alone = Finished::default().check("b", &["a".into()]);
        assert!(alone.expect("no pipeline").is_empty());
    }

    /// A wait ends once every node finished, and at once for finished ones.
    #[tokio::test]
    async fn waits_for_finish() {
        let f = std::sync::Arc::new(line());
        let w = std::sync::Arc::clone(&f);
        let waiting = tokio::spawn(async move { w.wait(&[0, 3]).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiting.is_finished());
        f.finish(0);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiting.is_finished());
        f.finish(3);
        f.finish(99);
        tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .expect("ends")
            .expect("joins");
        f.wait(&[0]).await;
        f.wait(&[]).await;
    }
}
