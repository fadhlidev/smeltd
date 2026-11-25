//! Running a prepared run on this process for a worker: same engine call
//! as a run of the server, with its events going to a [`Live`] that the
//! worker forwards to the server.

use std::sync::Arc;

use smeltd_engine::RunReport;
use tokio_util::sync::CancellationToken;

use super::live::Live;
use super::request::{Exec, Prepared};
use super::{logs, registry::METRICS_EVERY};

/// Runs `p` until it ends or `cancel` fires, telling `live` about its
/// steps, log lines and record counters (about once a second). Its report,
/// or why the engine couldn't run it.
pub async fn execute(
    p: Prepared,
    cancel: &CancellationToken,
    live: &Arc<Live>,
) -> Result<RunReport, String> {
    let Exec::Here(local) = p.exec else {
        return Err("This run has labels; only a server hands it to a worker.".to_owned());
    };
    let _logs = logs::register(&p.run_id, live);
    let going = local
        .ready
        .run_debugged(&local.registry, &local.ctx, cancel, &**live, None);
    tokio::pin!(going);
    let mut tick = tokio::time::interval(METRICS_EVERY);
    tick.tick().await; // the first tick is immediate
    let report = loop {
        tokio::select! {
            report = &mut going => break report,
            _ = tick.tick() => live.metrics(),
        }
    };
    live.metrics();
    report.map_err(|e| e.to_string())
}
