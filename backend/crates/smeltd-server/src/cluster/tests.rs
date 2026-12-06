//! Unit, gRPC Arrow Flight, and PostgreSQL HA failover E2E tests for cluster mode.

use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use smeltd_engine::pipeline::run_detached;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

use crate::flight::{FlightLinkClient, FlightSinkNode, FlightSourceNode, SmeltdFlightService};
use crate::runs::Runs;

use super::{ClusterRole, ClusterState, ClusterStatus, LeaderElector, routes};

#[tokio::test]
async fn standalone_cluster_status_endpoint_returns_200() {
    let elector = Arc::new(LeaderElector::standalone("cp-local"));
    assert!(elector.is_leader());
    let snap = elector.try_acquire_or_renew().await.expect("renew");
    assert_eq!(snap.role, ClusterRole::Standalone);
    assert_eq!(snap.leader_id, "cp-local");

    let state = ClusterState {
        elector,
        runs: Arc::new(Runs::default()),
        flight_endpoint: Some("http://127.0.0.1:50051".to_string()),
    };
    let (app, _) = routes(state).split_for_parts();

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/cluster/status")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.expect("body").to_bytes();
    let status: ClusterStatus = serde_json::from_slice(&body).expect("parse status");
    assert_eq!(status.node_id, "cp-local");
    assert_eq!(status.role, ClusterRole::Standalone);
    assert_eq!(status.leader_id, "cp-local");
    assert_eq!(
        status.flight_endpoint.as_deref(),
        Some("http://127.0.0.1:50051")
    );
}

/// Real gRPC Arrow Flight E2E: Worker A pushes Arrow RecordBatches via `FlightSinkNode`
/// (`DoPut`) while Worker B streams them concurrently via `FlightSourceNode` (`DoGet`).
#[tokio::test]
async fn arrow_flight_remote_link_distributed_nodes_e2e() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind flight port");
    let addr = listener.local_addr().expect("local addr");
    let endpoint = format!("http://127.0.0.1:{}", addr.port());

    let shutdown = CancellationToken::new();
    let srv_shutdown = shutdown.clone();
    let service = SmeltdFlightService::new();
    let server_task = tokio::spawn(async move {
        let _ = service
            .serve_on_listener(listener, async move {
                srv_shutdown.cancelled().await;
            })
            .await;
    });

    // Build an Arrow RecordBatch representing Worker A's output.
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("city", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["Jakarta", "Bandung", "Surabaya"])),
        ],
    )
    .expect("batch");

    let channel_key = format!("run-{}/stage_a_to_b", uuid::Uuid::now_v7());

    // Worker B starts pulling concurrently before Worker A finishes pushing.
    let ep_b = endpoint.clone();
    let key_b = channel_key.clone();
    let worker_b = tokio::spawn(async move {
        let source = Box::new(FlightSourceNode {
            endpoint: ep_b,
            channel_key: key_b,
        });
        run_detached(source, None, &[]).await.expect("worker B run")
    });

    // Worker A pushes batches via FlightSinkNode.
    let sink = Box::new(FlightSinkNode {
        endpoint: endpoint.clone(),
        channel_key: channel_key.clone(),
    });
    run_detached(sink, Some(vec![batch.clone()]), &[])
        .await
        .expect("worker A run");

    let received = tokio::time::timeout(Duration::from_secs(10), worker_b)
        .await
        .expect("worker B timed out")
        .expect("worker B join");

    assert_eq!(received.rows(), 3);
    assert_eq!(received.batches.len(), 1);
    let out = &received.batches[0];
    let ids = out
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("id col");
    let cities = out
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("city col");
    assert_eq!(ids.values(), &[1, 2, 3]);
    assert_eq!(cities.value(0), "Jakarta");
    assert_eq!(cities.value(1), "Bandung");
    assert_eq!(cities.value(2), "Surabaya");

    // Also verify direct FlightLinkClient push/pull round-trip.
    let mut client = FlightLinkClient::connect(&endpoint).await.expect("connect");
    let direct_key = "direct-link/test";
    let sent = client
        .push_batches(direct_key, vec![batch])
        .await
        .expect("push");
    assert_eq!(sent, 3);
    let pulled = client.pull_batches(direct_key).await.expect("pull");
    assert_eq!(pulled.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);

    shutdown.cancel();
    let _ = server_task.await;
}

/// Real PostgreSQL 17 Podman testcontainer E2E: two control-plane replicas compete
/// for the HA leader lease, verify graceful handover on release, and verify
/// automatic failover after lease TTL expiry.
#[tokio::test]
#[ignore = "requires podman/docker for postgres HA testcontainer"]
async fn postgres_ha_leader_election_and_failover_testcontainer_e2e() {
    use sqlx::postgres::PgPoolOptions;
    use testcontainers::core::IntoContainerPort;
    use testcontainers::runners::AsyncRunner;
    use testcontainers::{GenericImage, ImageExt};

    let container = GenericImage::new("docker.io/library/postgres", "17-alpine")
        .with_exposed_port(5432.tcp())
        .with_env_var("POSTGRES_PASSWORD", "testpass")
        .with_env_var("POSTGRES_DB", "clusterdb")
        .start()
        .await
        .expect("start postgres container");

    let port = container.get_host_port_ipv4(5432).await.expect("pg port");
    let url = format!("postgres://postgres:testpass@127.0.0.1:{port}/clusterdb");

    let mut pool_opt = None;
    for _ in 0..40 {
        if let Ok(p) = PgPoolOptions::new().max_connections(4).connect(&url).await {
            pool_opt = Some(p);
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let pool = pool_opt.expect("connect postgres");

    let key = format!("ha-test-{}", uuid::Uuid::now_v7());
    let cp1 = LeaderElector::postgres_with_key(pool.clone(), "cp-1", &key, Duration::from_secs(2))
        .await
        .expect("cp1");
    let cp2 = LeaderElector::postgres_with_key(pool.clone(), "cp-2", &key, Duration::from_secs(2))
        .await
        .expect("cp2");

    // 1. cp-1 acquires leader; cp-2 observes standby.
    let s1 = cp1.try_acquire_or_renew().await.expect("cp1 acquire");
    assert_eq!(s1.role, ClusterRole::Leader);
    assert_eq!(s1.leader_id, "cp-1");
    assert!(cp1.is_leader());

    let s2 = cp2.try_acquire_or_renew().await.expect("cp2 try");
    assert_eq!(s2.role, ClusterRole::Standby);
    assert_eq!(s2.leader_id, "cp-1");
    assert!(!cp2.is_leader());

    // 2. Graceful handover: cp-1 releases -> cp-2 immediately takes over.
    cp1.release().await.expect("cp1 release");
    assert!(!cp1.is_leader());

    let s2_lead = cp2.try_acquire_or_renew().await.expect("cp2 acquire");
    assert_eq!(s2_lead.role, ClusterRole::Leader);
    assert_eq!(s2_lead.leader_id, "cp-2");

    // 3. TTL expiry failover: cp-2 stops renewing -> after >2s, cp-1 takes over automatically.
    tokio::time::sleep(Duration::from_millis(2300)).await;
    let s1_reclaim = cp1.try_acquire_or_renew().await.expect("cp1 reclaim");
    assert_eq!(s1_reclaim.role, ClusterRole::Leader);
    assert_eq!(s1_reclaim.leader_id, "cp-1");

    pool.close().await;
    drop(container);
}
