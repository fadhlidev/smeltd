//! Cluster HA control-plane status endpoint (`GET /api/v1/cluster/status`).

pub mod leader;

use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::runs::Runs;
pub use leader::{ClusterRole, LeaderElector, LeaseSnapshot};

/// Shared state for `/api/v1/cluster/*` endpoints.
#[derive(Clone)]
pub struct ClusterState {
    /// HA leader elector for this control-plane replica.
    pub elector: Arc<LeaderElector>,
    /// Run registry (used to report connected workers).
    pub runs: Arc<Runs>,
    /// Optional Arrow Flight gRPC endpoint advertised by this node.
    pub flight_endpoint: Option<String>,
}

/// Response body of `GET /api/v1/cluster/status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ClusterStatus {
    /// Unique identifier of this control-plane replica.
    pub node_id: String,
    /// Current HA role (`standalone`, `leader`, or `standby`).
    pub role: ClusterRole,
    /// Node ID currently holding leadership.
    pub leader_id: String,
    /// RFC 3339 UTC timestamp when the active lease expires, if HA is enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_expires_at: Option<String>,
    /// Total registered remote workers.
    pub workers_total: usize,
    /// Number of currently active runs across the cluster.
    pub active_runs: usize,
    /// Advertised Arrow Flight gRPC endpoint for distributed remote links, if configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flight_endpoint: Option<String>,
}

/// Returns the `/cluster` routes for mounting under `/api/v1`.
pub fn routes(state: ClusterState) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(status))
        .with_state(state)
}

/// `GET /api/v1/cluster/status` — HA leader election state, connected worker
/// count, and Arrow Flight endpoint.
#[utoipa::path(
    get,
    path = "/cluster/status",
    tag = "cluster",
    responses(
        (status = 200, description = "Cluster HA status", body = ClusterStatus),
    )
)]
async fn status(State(st): State<ClusterState>) -> Json<ClusterStatus> {
    let snap = st.elector.current();
    let workers_total = st.runs.workers().len();
    let active_runs = st.runs.going().len();
    Json(ClusterStatus {
        node_id: snap.node_id,
        role: snap.role,
        leader_id: snap.leader_id,
        lease_expires_at: snap.lease_expires_at,
        workers_total,
        active_runs,
        flight_endpoint: st.flight_endpoint.clone(),
    })
}

#[cfg(test)]
mod tests;
