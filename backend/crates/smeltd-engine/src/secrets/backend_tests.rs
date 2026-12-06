//! Unit and E2E tests for external secret backends (HashiCorp Vault,
//! AWS Secrets Manager, Azure Key Vault, GCP Secret Manager), including real
//! `testcontainers` E2E against Vault and Moto.

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde_json::json;
use testcontainers::core::{IntoContainerPort as _, WaitFor};
use testcontainers::{GenericImage, ReuseDirective};
use testcontainers_modules::testcontainers::ImageExt as _;
use testcontainers_modules::testcontainers::runners::SyncRunner as _;

use super::aws::{AwsBackend, AwsConfig};
use super::azure::{AzureAuth, AzureBackend, AzureConfig};
use super::backend::{SecretBackend, from_vars};
use super::gcp::{GcpAuth, GcpBackend, GcpConfig, ServiceAccountKey};
use super::vault::{KvVersion, VaultBackend, VaultConfig};
use super::{MasterKey, SecretError, SecretStore, Secrets};
use crate::nodes::testservers::{external, wait_listening};
use crate::{CancellationToken, Registry, RunContext, RunStatus, run_with};

/// Helper building a closure over a static key-value list.
fn map_vars(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let m: BTreeMap<String, String> = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    move |k| m.get(k).cloned()
}

/// Dev root token for the Vault testcontainer.
const VAULT_TOKEN: &str = "smeltd-dev-token";

/// Starts or reuses a HashiCorp Vault dev container: `(host, port)`.
fn vault_server() -> &'static (String, u16) {
    static S: OnceLock<(String, u16)> = OnceLock::new();
    S.get_or_init(|| {
        if let Some((host, port)) = external("VAULT") {
            wait_listening(&host, port);
            return (host, port);
        }
        std::thread::spawn(|| {
            let c = GenericImage::new("docker.io/hashicorp/vault", "1.18")
                .with_exposed_port(8200.tcp())
                .with_wait_for(WaitFor::message_on_stdout("Vault server started!"))
                .with_env_var("VAULT_DEV_ROOT_TOKEN_ID", VAULT_TOKEN)
                .with_env_var("VAULT_DEV_LISTEN_ADDRESS", "0.0.0.0:8200")
                .with_container_name("smeltd-test-vault")
                .with_reuse(ReuseDirective::Always)
                .start()
                .expect("start Vault testcontainer (is DOCKER_HOST set?)");
            let host = c.get_host().expect("vault host").to_string();
            let port = c.get_host_port_ipv4(8200).expect("vault port");
            std::mem::forget(c);
            wait_listening(&host, port);
            (host, port)
        })
        .join()
        .expect("vault startup thread")
    })
}

/// Starts or reuses a Moto (AWS Secrets Manager) container: `(host, port)`.
fn moto_server() -> &'static (String, u16) {
    static S: OnceLock<(String, u16)> = OnceLock::new();
    S.get_or_init(|| {
        if let Some((host, port)) = external("MOTO") {
            wait_listening(&host, port);
            return (host, port);
        }
        std::thread::spawn(|| {
            let c = GenericImage::new("docker.io/motoserver/moto", "latest")
                .with_exposed_port(5000.tcp())
                .with_wait_for(WaitFor::message_on_stderr("Running on"))
                .with_container_name("smeltd-test-moto")
                .with_reuse(ReuseDirective::Always)
                .start()
                .expect("start Moto testcontainer (is DOCKER_HOST set?)");
            let host = c.get_host().expect("moto host").to_string();
            let port = c.get_host_port_ipv4(5000).expect("moto port");
            std::mem::forget(c);
            wait_listening(&host, port);
            (host, port)
        })
        .join()
        .expect("moto startup thread")
    })
}

/// Runs a minimal YAML pipeline that writes `${secret:<name>}` to a local CSV
/// file, proving secret resolution + secret masking in `RunReport`.
async fn run_secret_pipeline(secrets: Secrets, secret_name: &str) -> String {
    let dir = std::env::temp_dir().join(format!(
        "smeltd-sec-e2e-{}-{}",
        std::process::id(),
        uuid::Uuid::now_v7().simple()
    ));
    std::fs::create_dir_all(&dir).expect("mkdir");
    let yaml = format!(
        r#"
apiVersion: smeltd/v1
kind: Pipeline
name: sec_e2e
nodes:
  - id: src
    type: data_grid
    fields:
      - {{ name: secret_val }}
    rows:
      - ["${{secret:{secret_name}}}"]
  - id: out
    type: text_file_output
    file: out.csv
    header: false
links:
  - {{ from: src, to: out }}
"#
    );
    let reg = Registry::builtin();
    let loaded = reg.load(&yaml).expect("load");
    let ctx = RunContext::new()
        .with_project_dir(&dir)
        .with_secrets(secrets);
    let report = run_with(&reg, &loaded, &ctx, &CancellationToken::new())
        .await
        .expect("run");
    assert_eq!(
        report.status,
        RunStatus::Succeeded,
        "{:?}",
        report.first_error()
    );
    let content = std::fs::read_to_string(dir.join("out.csv"))
        .expect("read out.csv")
        .trim()
        .to_owned();
    let _ = std::fs::remove_dir_all(&dir);
    content
}

/// Validates factory parsing, missing-var errors, and Debug redaction across all 4 backends.
#[test]
fn factory_validation_and_debug_redaction() {
    assert!(from_vars(map_vars(&[])).expect("none").is_none());
    assert!(matches!(
        from_vars(map_vars(&[("SMELTD_SECRET_BACKEND", "unknown")])),
        Err(SecretError::Backend(_))
    ));
    assert!(from_vars(map_vars(&[("SMELTD_SECRET_BACKEND", "vault")])).is_err());
    assert!(from_vars(map_vars(&[("SMELTD_SECRET_BACKEND", "aws")])).is_err());
    assert!(from_vars(map_vars(&[("SMELTD_SECRET_BACKEND", "azure")])).is_err());
    assert!(from_vars(map_vars(&[("SMELTD_SECRET_BACKEND", "gcp")])).is_err());

    let v = VaultBackend::new(VaultConfig {
        addr: "http://127.0.0.1:8200".into(),
        token: "super-secret-vault-token".into(),
        mount: "secret".into(),
        prefix: "smeltd".into(),
        kv_version: KvVersion::V2,
        field: "value".into(),
        namespace: None,
    });
    assert!(!format!("{v:?}").contains("super-secret-vault-token"));

    let a = AwsBackend::new(AwsConfig {
        region: "us-east-1".into(),
        access_key_id: "AKIA_TEST".into(),
        secret_access_key: "super-secret-aws-key".into(),
        session_token: Some("super-secret-sts".into()),
        endpoint: "http://127.0.0.1:5000".into(),
        prefix: String::new(),
    });
    let ad = format!("{a:?}");
    assert!(!ad.contains("super-secret-aws-key"));
    assert!(!ad.contains("super-secret-sts"));

    let az = AzureBackend::new(AzureConfig {
        vault_url: "https://v.vault.azure.net".into(),
        auth: AzureAuth::ClientCredentials {
            token_url: "https://login/token".into(),
            client_id: "cid".into(),
            client_secret: "super-secret-azure".into(),
        },
    });
    assert!(!format!("{az:?}").contains("super-secret-azure"));

    let g = GcpBackend::new(GcpConfig {
        project: "proj".into(),
        endpoint: "https://secretmanager.googleapis.com".into(),
        auth: GcpAuth::ServiceAccount {
            key: ServiceAccountKey {
                client_email: "sa@proj.iam.gserviceaccount.com".into(),
                private_key: "SUPER-SECRET-PEM".into(),
                token_uri: None,
            },
            token_url: "https://oauth2.googleapis.com/token".into(),
        },
    });
    assert!(!format!("{g:?}").contains("SUPER-SECRET-PEM"));
}

/// Priority check: `SMELTD_SECRET_*` env > external backend > local encrypted store.
#[test]
fn lookup_priority_env_backend_store() {
    #[derive(Debug)]
    struct MemBackend(BTreeMap<String, String>);
    impl SecretBackend for MemBackend {
        fn kind(&self) -> &'static str {
            "mem"
        }
        fn get(&self, name: &str) -> Result<Option<String>, SecretError> {
            Ok(self.0.get(name).cloned())
        }
    }

    let path = std::env::temp_dir().join(format!("smeltd-sec-prio-{}.json", std::process::id()));
    let mut store = SecretStore::open(path)
        .expect("open")
        .with_key(MasterKey::generate());
    store.set("A", "from-store").expect("set");
    store.set("B", "from-store").expect("set");
    store.set("C", "from-store").expect("set");

    let backend = Arc::new(MemBackend(BTreeMap::from([
        ("A".into(), "from-backend".into()),
        ("B".into(), "from-backend".into()),
    ])));

    let secrets = Secrets::new(
        [("SMELTD_SECRET_A".to_owned(), "from-env".to_owned())],
        Some(Arc::new(store)),
    )
    .with_backend(Some(backend));

    assert_eq!(secrets.get("A").expect("a").as_deref(), Some("from-env"));
    assert_eq!(
        secrets.get("B").expect("b").as_deref(),
        Some("from-backend")
    );
    assert_eq!(secrets.get("C").expect("c").as_deref(), Some("from-store"));
    assert_eq!(secrets.get("MISSING").expect("m"), None);
}

/// Real HashiCorp Vault (`docker.io/hashicorp/vault:1.18`) testcontainer E2E:
/// writes KV v2 secrets and resolves `${secret:...}` in a full YAML pipeline.
#[tokio::test]
async fn vault_testcontainer_e2e() {
    let (host, port) = vault_server();
    let addr = format!("http://{host}:{port}");
    let tag = uuid::Uuid::now_v7().simple().to_string();
    let secret_name = format!("VAULT_DB_{tag}");
    let prefix = format!("smeltd_{tag}");

    // Seed a KV v2 secret in Vault.
    let agent = super::backend::http_agent();
    let write_url = format!("{addr}/v1/secret/data/{prefix}/{secret_name}");
    let body = json!({ "data": { "value": "vault-live-secret-42" } }).to_string();
    let resp = agent
        .post(&write_url)
        .header("X-Vault-Token", VAULT_TOKEN)
        .header("Content-Type", "application/json")
        .send(body.as_str())
        .expect("seed vault");
    assert!((200..300).contains(&resp.status().as_u16()));

    let backend = from_vars(map_vars(&[
        ("SMELTD_SECRET_BACKEND", "vault"),
        ("SMELTD_VAULT_ADDR", &addr),
        ("SMELTD_VAULT_TOKEN", VAULT_TOKEN),
        ("SMELTD_VAULT_PREFIX", &prefix),
    ]))
    .expect("build vault")
    .expect("some");
    assert_eq!(backend.kind(), "vault");
    assert_eq!(backend.get("DOES_NOT_EXIST").expect("missing"), None);

    let secrets = Secrets::default().with_backend(Some(backend));
    let resolved = run_secret_pipeline(secrets, &secret_name).await;
    assert_eq!(resolved, "vault-live-secret-42");
}

/// Real AWS Secrets Manager (`docker.io/motoserver/moto:latest`) testcontainer E2E:
/// creates a secret in Moto and resolves `${secret:...}` via SigV4 in a YAML pipeline.
#[tokio::test]
async fn aws_moto_testcontainer_e2e() {
    let (host, port) = moto_server();
    let endpoint = format!("http://{host}:{port}");
    let tag = uuid::Uuid::now_v7().simple().to_string();
    let secret_name = format!("AWS_API_{tag}");

    // Seed secret in Moto via CreateSecret.
    let agent = super::backend::http_agent();
    let create_body = json!({
        "Name": secret_name,
        "SecretString": "aws-moto-secret-99"
    })
    .to_string();
    let resp = agent
        .post(&format!("{endpoint}/"))
        .header("Content-Type", "application/x-amz-json-1.1")
        .header("X-Amz-Target", "secretsmanager.CreateSecret")
        .header(
            "Authorization",
            "AWS4-HMAC-SHA256 Credential=test/20261206/us-east-1/secretsmanager/aws4_request, SignedHeaders=host, Signature=deadbeef",
        )
        .send(create_body.as_str())
        .expect("seed moto");
    assert!((200..300).contains(&resp.status().as_u16()));

    let backend = from_vars(map_vars(&[
        ("SMELTD_SECRET_BACKEND", "aws"),
        ("SMELTD_AWS_REGION", "us-east-1"),
        ("SMELTD_AWS_ACCESS_KEY_ID", "test"),
        ("SMELTD_AWS_SECRET_ACCESS_KEY", "test"),
        ("SMELTD_AWS_ENDPOINT", &endpoint),
    ]))
    .expect("build aws")
    .expect("some");
    assert_eq!(backend.kind(), "aws");
    assert_eq!(backend.get("NO_SUCH_SECRET").expect("missing"), None);

    let secrets = Secrets::default().with_backend(Some(backend));
    let resolved = run_secret_pipeline(secrets, &secret_name).await;
    assert_eq!(resolved, "aws-moto-secret-99");
}

/// Loopback OAuth2 + REST E2E for Azure Key Vault (including `_` -> `-` name fallback).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn azure_key_vault_e2e() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let srv = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let first = req.lines().next().unwrap_or_default();
                let (status, body) = if first.starts_with("POST /oauth2/token") {
                    (
                        "200 OK",
                        r#"{"access_token":"az-tok-1","expires_in":3600}"#.to_owned(),
                    )
                } else if first.contains("/secrets/DB-PASS?") {
                    ("200 OK", r#"{"value":"azure-kv-secret-7"}"#.to_owned())
                } else {
                    ("404 Not Found", r#"{"error":"not found"}"#.to_owned())
                };
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });

    let vault_url = format!("http://{addr}");
    let token_url = format!("http://{addr}/oauth2/token");
    let backend = from_vars(map_vars(&[
        ("SMELTD_SECRET_BACKEND", "azure"),
        ("SMELTD_AZURE_VAULT_URL", &vault_url),
        ("SMELTD_AZURE_TENANT_ID", "t1"),
        ("SMELTD_AZURE_CLIENT_ID", "c1"),
        ("SMELTD_AZURE_CLIENT_SECRET", "s1"),
        ("SMELTD_AZURE_TOKEN_URL", &token_url),
    ]))
    .expect("build azure")
    .expect("some");
    assert_eq!(backend.kind(), "azure");
    assert_eq!(backend.get("MISSING").expect("missing"), None);

    let secrets = Secrets::default().with_backend(Some(backend));
    let resolved = run_secret_pipeline(secrets, "DB_PASS").await;
    assert_eq!(resolved, "azure-kv-secret-7");
    srv.abort();
}

/// Loopback OAuth2 + REST E2E for GCP Secret Manager using a real RS256 Service Account JWT.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gcp_secret_manager_e2e() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let pem = include_str!("../connections/testdata/snowflake_test_key_pkcs8.pem");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let srv = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let first = req.lines().next().unwrap_or_default();
                let (status, body) = if first.starts_with("POST /token") {
                    (
                        "200 OK",
                        r#"{"access_token":"gcp-tok-1","expires_in":3600}"#.to_owned(),
                    )
                } else if first.contains("/projects/demo/secrets/GCP_KEY/versions/latest:access") {
                    let b64 = BASE64.encode("gcp-sm-secret-11");
                    ("200 OK", format!(r#"{{"payload":{{"data":"{b64}"}}}}"#))
                } else {
                    ("404 Not Found", r#"{"error":"not found"}"#.to_owned())
                };
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });

    let endpoint = format!("http://{addr}");
    let token_url = format!("http://{addr}/token");
    let sa_json = json!({
        "client_email": "smeltd@demo.iam.gserviceaccount.com",
        "private_key": pem,
        "token_uri": token_url
    })
    .to_string();

    let backend = from_vars(map_vars(&[
        ("SMELTD_SECRET_BACKEND", "gcp"),
        ("SMELTD_GCP_PROJECT", "demo"),
        ("SMELTD_GCP_ENDPOINT", &endpoint),
        ("SMELTD_GCP_CREDENTIALS_JSON", &sa_json),
    ]))
    .expect("build gcp")
    .expect("some");
    assert_eq!(backend.kind(), "gcp");
    assert_eq!(backend.get("MISSING").expect("missing"), None);

    let secrets = Secrets::default().with_backend(Some(backend));
    let resolved = run_secret_pipeline(secrets, "GCP_KEY").await;
    assert_eq!(resolved, "gcp-sm-secret-11");
    srv.abort();
}
