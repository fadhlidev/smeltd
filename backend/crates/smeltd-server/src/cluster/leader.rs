//! Control-plane HA leader election backed by PostgreSQL lease rows (with a
//! zero-dependency standalone fallback when no cluster database is configured).

use std::sync::RwLock;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row};
use utoipa::ToSchema;

/// Role of this control-plane replica inside a Smeltd cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ClusterRole {
    /// Single-node deployment (no shared cluster database configured).
    Standalone,
    /// Active leader owning schedulers and alert evaluation.
    Leader,
    /// Passive standby serving stateless HTTP traffic and ready for failover.
    Standby,
}

/// Snapshot of the current cluster leadership lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct LeaseSnapshot {
    /// Unique identifier of this control-plane replica.
    pub node_id: String,
    /// Current role of this replica.
    pub role: ClusterRole,
    /// Node ID currently holding the active leader lease.
    pub leader_id: String,
    /// RFC 3339 UTC timestamp when the current lease expires (absent in standalone mode).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_expires_at: Option<String>,
}

/// Default lease key in `smeltd_cluster_leases`.
const DEFAULT_CLUSTER_KEY: &str = "smeltd-control-plane";

/// Backend implementation for [`LeaderElector`].
enum Backend {
    /// Single-node mode: always leader.
    Standalone,
    /// PostgreSQL atomic lease table for multi-replica HA failover.
    Postgres {
        /// Shared connection pool to the cluster metadata database.
        pool: PgPool,
        /// Lease key name.
        cluster_key: String,
        /// Lease time-to-live duration.
        ttl: Duration,
    },
}

/// Control-plane HA leader elector.
pub struct LeaderElector {
    /// Unique replica identifier.
    node_id: String,
    /// Lease storage backend.
    backend: Backend,
    /// Cached latest snapshot for lock-free reads by `/api/v1/cluster/status`.
    snapshot: RwLock<LeaseSnapshot>,
}

impl LeaderElector {
    /// Creates a standalone elector (single control plane, always active).
    pub fn standalone(node_id: impl Into<String>) -> Self {
        let id = node_id.into();
        let snap = LeaseSnapshot {
            node_id: id.clone(),
            role: ClusterRole::Standalone,
            leader_id: id.clone(),
            lease_expires_at: None,
        };
        Self {
            node_id: id,
            backend: Backend::Standalone,
            snapshot: RwLock::new(snap),
        }
    }

    /// Creates a PostgreSQL-backed HA leader elector and ensures the lease table exists.
    ///
    /// # Errors
    /// Returns an error string if the `smeltd_cluster_leases` table cannot be created.
    pub async fn postgres(
        pool: PgPool,
        node_id: impl Into<String>,
        ttl: Duration,
    ) -> Result<Self, String> {
        Self::postgres_with_key(pool, node_id, DEFAULT_CLUSTER_KEY, ttl).await
    }

    /// Like [`Self::postgres`] with a custom `cluster_key` (useful for isolated tests).
    ///
    /// # Errors
    /// Returns an error string if the lease table cannot be initialized.
    pub async fn postgres_with_key(
        pool: PgPool,
        node_id: impl Into<String>,
        cluster_key: impl Into<String>,
        ttl: Duration,
    ) -> Result<Self, String> {
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS smeltd_cluster_leases (
                cluster_key TEXT PRIMARY KEY,
                leader_id TEXT NOT NULL,
                acquired_at TIMESTAMPTZ NOT NULL,
                expires_at TIMESTAMPTZ NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .map_err(|e| format!("failed to initialize cluster lease table: {e}"))?;

        let id = node_id.into();
        let snap = LeaseSnapshot {
            node_id: id.clone(),
            role: ClusterRole::Standby,
            leader_id: String::new(),
            lease_expires_at: None,
        };
        Ok(Self {
            node_id: id,
            backend: Backend::Postgres {
                pool,
                cluster_key: cluster_key.into(),
                ttl,
            },
            snapshot: RwLock::new(snap),
        })
    }

    /// Returns the most recently observed [`LeaseSnapshot`].
    pub fn current(&self) -> LeaseSnapshot {
        self.snapshot
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Returns `true` when this replica should run singleton control-plane loops
    /// (schedules, alert evaluation).
    pub fn is_leader(&self) -> bool {
        matches!(
            self.current().role,
            ClusterRole::Leader | ClusterRole::Standalone
        )
    }

    /// Attempts to acquire or renew the leader lease and refreshes the cached snapshot.
    ///
    /// # Errors
    /// Returns an error string if PostgreSQL is unreachable.
    pub async fn try_acquire_or_renew(&self) -> Result<LeaseSnapshot, String> {
        let snap = match &self.backend {
            Backend::Standalone => LeaseSnapshot {
                node_id: self.node_id.clone(),
                role: ClusterRole::Standalone,
                leader_id: self.node_id.clone(),
                lease_expires_at: None,
            },
            Backend::Postgres {
                pool,
                cluster_key,
                ttl,
            } => {
                let ttl_secs = ttl.as_secs_f64().max(1.0);
                // Atomically insert or take over if we already hold the lease or it expired.
                sqlx::query(
                    "INSERT INTO smeltd_cluster_leases (cluster_key, leader_id, acquired_at, expires_at)
                     VALUES ($1, $2, NOW(), NOW() + make_interval(secs => $3))
                     ON CONFLICT (cluster_key) DO UPDATE
                     SET leader_id = EXCLUDED.leader_id,
                         acquired_at = CASE
                             WHEN smeltd_cluster_leases.leader_id = EXCLUDED.leader_id
                             THEN smeltd_cluster_leases.acquired_at
                             ELSE EXCLUDED.acquired_at
                         END,
                         expires_at = EXCLUDED.expires_at
                     WHERE smeltd_cluster_leases.leader_id = EXCLUDED.leader_id
                        OR smeltd_cluster_leases.expires_at <= NOW()",
                )
                .bind(cluster_key)
                .bind(&self.node_id)
                .bind(ttl_secs)
                .execute(pool)
                .await
                .map_err(|e| format!("failed to acquire/renew cluster lease: {e}"))?;

                let row = sqlx::query(
                    "SELECT leader_id, expires_at FROM smeltd_cluster_leases WHERE cluster_key = $1",
                )
                .bind(cluster_key)
                .fetch_one(pool)
                .await
                .map_err(|e| format!("failed to read cluster lease: {e}"))?;

                let leader_id: String = row.try_get("leader_id").unwrap_or_default();
                let expires_at: DateTime<Utc> =
                    row.try_get("expires_at").unwrap_or_else(|_| Utc::now());
                let role = if leader_id == self.node_id {
                    ClusterRole::Leader
                } else {
                    ClusterRole::Standby
                };
                LeaseSnapshot {
                    node_id: self.node_id.clone(),
                    role,
                    leader_id,
                    lease_expires_at: Some(expires_at.to_rfc3339()),
                }
            }
        };

        *self
            .snapshot
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = snap.clone();
        Ok(snap)
    }

    /// Releases leadership immediately on graceful shutdown so a standby replica
    /// can take over without waiting for TTL expiry.
    ///
    /// # Errors
    /// Returns an error string if the delete query fails.
    pub async fn release(&self) -> Result<(), String> {
        if let Backend::Postgres {
            pool, cluster_key, ..
        } = &self.backend
        {
            sqlx::query(
                "DELETE FROM smeltd_cluster_leases WHERE cluster_key = $1 AND leader_id = $2",
            )
            .bind(cluster_key)
            .bind(&self.node_id)
            .execute(pool)
            .await
            .map_err(|e| format!("failed to release cluster lease: {e}"))?;
        }
        let mut guard = self
            .snapshot
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.role == ClusterRole::Leader {
            guard.role = ClusterRole::Standby;
            guard.leader_id.clear();
            guard.lease_expires_at = None;
        }
        Ok(())
    }
}
