//! Unit, loopback, and real Jaeger (`docker.io/jaegertracing/all-in-one:1.63.0`)
//! testcontainer E2E tests for OTLP traces and metrics export.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::Value;
use smeltd_engine::{StepReport, StepStatus};
use testcontainers::core::{IntoContainerPort as _, WaitFor};
use testcontainers::runners::AsyncRunner as _;
use testcontainers::{GenericImage, ImageExt as _, ReuseDirective};
use tokio::sync::OnceCell;

use super::*;
use crate::runs::{Asked, Summary};

/// Builds a realistic finished pipeline [`Detail`] for OTLP export tests.
fn sample_detail(run_id: &str) -> Detail {
    let now = chrono::Utc::now();
    let started = (now - chrono::Duration::milliseconds(250))
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let finished = now.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    Detail {
        summary: Summary {
            run_id: run_id.to_owned(),
            name: "orders_etl".to_owned(),
            kind: "pipeline".to_owned(),
            status: "succeeded".to_owned(),
            started_at: started,
            queued_ms: None,
            finished_at: Some(finished),
            duration_ms: Some(250),
            path: Some("orders.pipeline.yaml".to_owned()),
            schedule: None,
            worker: None,
        },
        asked: Asked {
            env: Some("prod".to_owned()),
            ..Default::default()
        },
        steps: vec![
            StepReport {
                id: "read_csv".to_owned(),
                step_type: "csv_file_input".to_owned(),
                status: StepStatus::Succeeded,
                records_in: 0,
                records_out: 500,
                records_error: 0,
                duration_ms: 100,
                records_per_sec: 5000.0,
                runs: Some(1),
                retries: Vec::new(),
                error: None,
                children: None,
            },
            StepReport {
                id: "load_db".to_owned(),
                step_type: "table_output".to_owned(),
                status: StepStatus::Succeeded,
                records_in: 500,
                records_out: 500,
                records_error: 0,
                duration_ms: 150,
                records_per_sec: 3333.0,
                runs: Some(1),
                retries: Vec::new(),
                error: None,
                children: None,
            },
        ],
        error: None,
        paused: None,
    }
}

/// Starts or reuses `docker.io/jaegertracing/all-in-one:1.63.0`: `(host, otlp_http_port, query_port)`.
async fn jaeger_container() -> &'static (String, u16, u16) {
    static S: OnceCell<(String, u16, u16)> = OnceCell::const_new();
    S.get_or_init(|| async {
        let c = GenericImage::new("docker.io/jaegertracing/all-in-one", "1.63.0")
            .with_exposed_port(4318.tcp())
            .with_exposed_port(16686.tcp())
            .with_wait_for(WaitFor::Nothing)
            .with_env_var("COLLECTOR_OTLP_ENABLED", "true")
            .with_container_name("smeltd-test-jaeger")
            .with_reuse(ReuseDirective::Always)
            .start()
            .await
            .expect("start Jaeger testcontainer (is DOCKER_HOST set?)");
        let host = c.get_host().await.expect("jaeger host").to_string();
        let otlp = c.get_host_port_ipv4(4318).await.expect("otlp port");
        let query = c.get_host_port_ipv4(16686).await.expect("query port");
        std::mem::forget(c);
        // Wait until Jaeger query API answers.
        let client = reqwest::Client::new();
        let probe = format!("http://{host}:{query}/api/services");
        let start = std::time::Instant::now();
        while client.get(&probe).send().await.is_err() {
            assert!(start.elapsed().as_secs() < 60, "Jaeger query API not ready");
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        (host, otlp, query)
    })
    .await
}

/// Verifies OTLP traces & metrics payloads, header redaction, and delivery to a
/// loopback OTLP HTTP collector.
#[tokio::test]
async fn otlp_traces_and_metrics_loopback_e2e() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let received = Arc::new(std::sync::Mutex::new(Vec::<(String, Value)>::new()));
    let rx_clone = Arc::clone(&received);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let srv = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let rx = Arc::clone(&rx_clone);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 32768];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let text = String::from_utf8_lossy(&buf[..n]);
                let path = text
                    .lines()
                    .next()
                    .and_then(|l| l.split_whitespace().nth(1))
                    .unwrap_or("")
                    .to_owned();
                if let Some((_, body)) = text.split_once("\r\n\r\n")
                    && let Ok(val) = serde_json::from_str::<Value>(body)
                {
                    rx.lock().expect("lock").push((path, val));
                }
                let _ = sock
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                    )
                    .await;
            });
        }
    });

    let exporter = OtlpExporter::new(OtlpConfig {
        endpoint: format!("http://{addr}"),
        service_name: "smeltd-test".into(),
        headers: BTreeMap::from([("Authorization".into(), "Bearer super-secret-tok".into())]),
    });
    assert!(!format!("{exporter:?}").contains("super-secret-tok"));

    let detail = sample_detail("run-loopback-1");
    exporter.export_run(&detail).await.expect("export");

    let got = received.lock().expect("lock");
    assert_eq!(got.len(), 2);
    let traces = got.iter().find(|(p, _)| p == "/v1/traces").expect("traces");
    let spans = traces.1["resourceSpans"][0]["scopeSpans"][0]["spans"]
        .as_array()
        .expect("spans");
    assert_eq!(spans.len(), 3); // 1 root + 2 child steps
    assert_eq!(spans[1]["parentSpanId"], spans[0]["spanId"]);
    assert_eq!(spans[2]["parentSpanId"], spans[0]["spanId"]);

    let metrics = got
        .iter()
        .find(|(p, _)| p == "/v1/metrics")
        .expect("metrics");
    let ms = metrics.1["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]
        .as_array()
        .expect("metrics");
    assert_eq!(ms.len(), 3);
    srv.abort();
}

/// Real Jaeger (`docker.io/jaegertracing/all-in-one:1.63.0`) testcontainer E2E:
/// exports OTLP traces over HTTP `:4318` and verifies Jaeger indexed the root
/// run span + child node spans via Jaeger's Query API `:16686`.
#[tokio::test]
async fn jaeger_testcontainer_e2e() {
    let (host, otlp_port, query_port) = jaeger_container().await;
    let service = format!("smeltd-e2e-{}", uuid::Uuid::now_v7().simple());
    let run_id = uuid::Uuid::now_v7().to_string();

    let exporter = OtlpExporter::new(OtlpConfig {
        endpoint: format!("http://{host}:{otlp_port}"),
        service_name: service.clone(),
        headers: BTreeMap::new(),
    });
    let detail = sample_detail(&run_id);
    exporter
        .export_traces(&detail)
        .await
        .expect("export to jaeger");

    // Poll Jaeger Query API briefly for the indexed trace.
    let client = reqwest::Client::new();
    let query_url = format!("http://{host}:{query_port}/api/traces?service={service}");
    let mut found_spans = 0usize;
    for _ in 0..20 {
        if let Ok(resp) = client.get(&query_url).send().await
            && let Ok(body) = resp.json::<Value>().await
            && let Some(traces) = body["data"].as_array()
            && let Some(first) = traces.first()
            && let Some(spans) = first["spans"].as_array()
        {
            found_spans = spans.len();
            if found_spans == 3 {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert_eq!(
        found_spans, 3,
        "expected Jaeger to index 1 root run span + 2 child step spans"
    );
}
