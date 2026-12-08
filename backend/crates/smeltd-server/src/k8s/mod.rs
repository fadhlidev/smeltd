//! Kubernetes Job-per-run executor (`batch/v1 Job`).
//!
//! When enabled (`SMELTD_K8S_JOB_RUNNER=true`), runs can be launched as
//! isolated ephemeral Kubernetes `batch/v1` Jobs executing `smeltd run ...`,
//! with automatic cleanup via `ttlSecondsAfterFinished`.

use std::collections::BTreeMap;
use std::time::Duration;

use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

/// Default in-cluster Kubernetes API server URL.
pub const DEFAULT_API_SERVER: &str = "https://kubernetes.default.svc";
/// Standard in-cluster service account token path.
pub const IN_CLUSTER_TOKEN_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/token";
/// Default container image for Job-per-run pods (fully-qualified OCI name).
pub const DEFAULT_JOB_IMAGE: &str = "docker.io/fadhlidev/smeltd:latest";

/// Runtime configuration for [`K8sJobRunner`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct K8sJobConfig {
    /// Kubernetes API server base URL (e.g. `https://kubernetes.default.svc`).
    pub api_server: String,
    /// Target namespace for spawned Jobs.
    pub namespace: String,
    /// Optional Bearer token (service account JWT).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bearer_token: Option<String>,
    /// Container image executing `smeltd run`.
    pub image: String,
    /// Kubernetes `imagePullPolicy` (`IfNotPresent`, `Always`, `Never`).
    pub image_pull_policy: String,
    /// Optional `serviceAccountName` for Job pods.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_account: Option<String>,
    /// Seconds after Job completion before Kubernetes garbage-collects it.
    pub ttl_seconds_after_finished: i32,
    /// Optional maximum execution duration in seconds (`activeDeadlineSeconds`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_deadline_seconds: Option<i64>,
    /// Optional CPU limit (e.g. `"2"` or `"500m"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_limit: Option<String>,
    /// Optional memory limit (e.g. `"2Gi"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_limit: Option<String>,
}

impl Default for K8sJobConfig {
    /// Sensible in-cluster defaults.
    fn default() -> Self {
        Self {
            api_server: DEFAULT_API_SERVER.to_string(),
            namespace: "default".to_string(),
            bearer_token: None,
            image: DEFAULT_JOB_IMAGE.to_string(),
            image_pull_policy: "IfNotPresent".to_string(),
            service_account: None,
            ttl_seconds_after_finished: 300,
            active_deadline_seconds: Some(3600),
            cpu_limit: None,
            memory_limit: None,
        }
    }
}

impl K8sJobConfig {
    /// Loads [`K8sJobConfig`] from `SMELTD_K8S_*` environment variables and the
    /// in-cluster service account token when available.
    pub fn from_env() -> Option<Self> {
        let enabled = std::env::var("SMELTD_K8S_JOB_RUNNER")
            .ok()
            .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
        if !enabled {
            return None;
        }
        let mut cfg = Self::default();
        if let Ok(v) = std::env::var("SMELTD_K8S_API_SERVER")
            && !v.is_empty()
        {
            cfg.api_server = v;
        }
        if let Ok(v) = std::env::var("SMELTD_K8S_NAMESPACE")
            && !v.is_empty()
        {
            cfg.namespace = v;
        }
        cfg.bearer_token = std::env::var("SMELTD_K8S_TOKEN")
            .ok()
            .filter(|v| !v.is_empty())
            .or_else(|| {
                std::fs::read_to_string(IN_CLUSTER_TOKEN_PATH)
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
            });
        if let Ok(v) = std::env::var("SMELTD_K8S_JOB_IMAGE")
            && !v.is_empty()
        {
            cfg.image = v;
        }
        cfg.service_account = std::env::var("SMELTD_K8S_SERVICE_ACCOUNT")
            .ok()
            .filter(|v| !v.is_empty());
        Some(cfg)
    }
}

/// Parameters describing one Smeltd run to launch as a Kubernetes Job.
#[derive(Debug, Clone)]
pub struct K8sJobSpec {
    /// Unique Smeltd run ID.
    pub run_id: String,
    /// Path to the pipeline or workflow definition inside the project volume.
    pub definition_path: String,
    /// Optional environment name (`--env`).
    pub env: Option<String>,
    /// Optional run parameters (`--param key=value`).
    pub params: BTreeMap<String, String>,
    /// Extra Kubernetes labels attached to the Job and Pod.
    pub labels: BTreeMap<String, String>,
}

/// Observed lifecycle state of a Kubernetes `batch/v1 Job`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum K8sJobState {
    /// Job accepted, no active/succeeded/failed pods yet.
    Pending,
    /// At least one pod is actively running.
    Running,
    /// Job completed successfully (`status.succeeded >= 1`).
    Succeeded,
    /// Job failed (`status.failed >= 1` or `Failed` condition).
    Failed(String),
}

/// Sanitizes a run ID into a valid DNS-1123 Kubernetes Job name (<= 63 chars,
/// lowercase alphanumeric and `-`).
pub fn job_name_for_run(run_id: &str) -> String {
    let mut suffix: String = run_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    suffix = suffix.trim_matches('-').to_string();
    if suffix.is_empty() {
        suffix = "run".to_string();
    }
    let full = format!("smeltd-run-{suffix}");
    if full.len() <= 63 {
        full
    } else {
        full[..63].trim_end_matches('-').to_string()
    }
}

/// Builds a compliant Kubernetes `batch/v1` `Job` JSON manifest for `spec`.
pub fn build_job_manifest(cfg: &K8sJobConfig, spec: &K8sJobSpec) -> Value {
    let name = job_name_for_run(&spec.run_id);

    let mut labels = BTreeMap::new();
    labels.insert("app.kubernetes.io/name".to_string(), "smeltd".to_string());
    labels.insert(
        "app.kubernetes.io/component".to_string(),
        "run-job".to_string(),
    );
    labels.insert(
        "app.kubernetes.io/managed-by".to_string(),
        "smeltd".to_string(),
    );
    labels.insert("smeltd.io/run-id".to_string(), spec.run_id.clone());
    for (k, v) in &spec.labels {
        labels.insert(k.clone(), v.clone());
    }

    let mut args = vec!["run".to_string(), spec.definition_path.clone()];
    if let Some(env_name) = &spec.env {
        args.push("--env".to_string());
        args.push(env_name.clone());
    }
    for (k, v) in &spec.params {
        args.push("--param".to_string());
        args.push(format!("{k}={v}"));
    }

    let mut container = json!({
        "name": "smeltd-run",
        "image": cfg.image,
        "imagePullPolicy": cfg.image_pull_policy,
        "args": args,
        "env": [
            { "name": "SMELTD_RUN_ID", "value": spec.run_id }
        ],
        "securityContext": {
            "runAsNonRoot": true,
            "runAsUser": 10001,
            "allowPrivilegeEscalation": false,
            "readOnlyRootFilesystem": true
        }
    });

    if cfg.cpu_limit.is_some() || cfg.memory_limit.is_some() {
        let mut limits = serde_json::Map::new();
        if let Some(cpu) = &cfg.cpu_limit {
            limits.insert("cpu".to_string(), Value::String(cpu.clone()));
        }
        if let Some(mem) = &cfg.memory_limit {
            limits.insert("memory".to_string(), Value::String(mem.clone()));
        }
        container["resources"] = json!({ "limits": limits });
    }

    let mut pod_spec = json!({
        "restartPolicy": "Never",
        "containers": [container]
    });
    if let Some(sa) = &cfg.service_account {
        pod_spec["serviceAccountName"] = Value::String(sa.clone());
    }

    let mut job_spec = json!({
        "backoffLimit": 0,
        "ttlSecondsAfterFinished": cfg.ttl_seconds_after_finished,
        "template": {
            "metadata": { "labels": labels },
            "spec": pod_spec
        }
    });
    if let Some(deadline) = cfg.active_deadline_seconds {
        job_spec["activeDeadlineSeconds"] = json!(deadline);
    }

    json!({
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": name,
            "namespace": cfg.namespace,
            "labels": labels
        },
        "spec": job_spec
    })
}

/// HTTP client for managing Kubernetes `batch/v1` Jobs.
pub struct K8sJobRunner {
    /// Runner configuration.
    cfg: K8sJobConfig,
    /// Shared async HTTP client.
    http: reqwest::Client,
}

impl K8sJobRunner {
    /// Creates a new [`K8sJobRunner`] from `cfg`.
    ///
    /// # Errors
    /// Returns an error string if the HTTP client cannot be initialized.
    pub fn new(cfg: K8sJobConfig) -> Result<Self, String> {
        let mut headers = HeaderMap::new();
        if let Some(token) = &cfg.bearer_token {
            let val = HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|e| format!("invalid Kubernetes bearer token: {e}"))?;
            headers.insert(AUTHORIZATION, val);
        }
        let http = reqwest::Client::builder()
            .default_headers(headers)
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| format!("failed to build Kubernetes HTTP client: {e}"))?;
        Ok(Self { cfg, http })
    }

    /// Submits a new `batch/v1` Job to the Kubernetes API and returns the Job name.
    ///
    /// # Errors
    /// Returns an error string if the Kubernetes API rejects or fails the request.
    pub async fn submit_job(&self, spec: &K8sJobSpec) -> Result<String, String> {
        let manifest = build_job_manifest(&self.cfg, spec);
        let name = manifest["metadata"]["name"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        let url = format!(
            "{}/apis/batch/v1/namespaces/{}/jobs",
            self.cfg.api_server.trim_end_matches('/'),
            self.cfg.namespace
        );
        let resp = self
            .http
            .post(&url)
            .json(&manifest)
            .send()
            .await
            .map_err(|e| format!("Kubernetes submit_job request failed: {e}"))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(format!("Kubernetes submit_job failed ({status}): {body}"));
        }
        Ok(name)
    }

    /// Queries the current status of `job_name`.
    ///
    /// # Errors
    /// Returns an error string if the status request fails.
    pub async fn get_job_status(&self, job_name: &str) -> Result<K8sJobState, String> {
        let url = format!(
            "{}/apis/batch/v1/namespaces/{}/jobs/{}",
            self.cfg.api_server.trim_end_matches('/'),
            self.cfg.namespace,
            job_name
        );
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| format!("Kubernetes get_job_status request failed: {e}"))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(format!(
                "Kubernetes get_job_status failed ({status}): {body}"
            ));
        }
        let body: Value = resp
            .json()
            .await
            .map_err(|e| format!("invalid Kubernetes Job JSON: {e}"))?;
        Ok(parse_job_state(&body))
    }

    /// Polls `job_name` until it reaches [`K8sJobState::Succeeded`] or
    /// [`K8sJobState::Failed`], or until `cancel` is triggered.
    ///
    /// # Errors
    /// Returns an error string if polling fails.
    pub async fn wait_for_completion(
        &self,
        job_name: &str,
        poll_interval: Duration,
        cancel: &CancellationToken,
    ) -> Result<K8sJobState, String> {
        loop {
            let state = self.get_job_status(job_name).await?;
            match state {
                K8sJobState::Succeeded | K8sJobState::Failed(_) => return Ok(state),
                K8sJobState::Pending | K8sJobState::Running => {
                    tokio::select! {
                        () = cancel.cancelled() => return Ok(K8sJobState::Failed("cancelled".to_string())),
                        () = tokio::time::sleep(poll_interval) => {}
                    }
                }
            }
        }
    }

    /// Deletes `job_name` with background propagation so pods are cleaned up.
    ///
    /// # Errors
    /// Returns an error string if deletion fails with a non-404 status.
    pub async fn delete_job(&self, job_name: &str) -> Result<(), String> {
        let url = format!(
            "{}/apis/batch/v1/namespaces/{}/jobs/{}?propagationPolicy=Background",
            self.cfg.api_server.trim_end_matches('/'),
            self.cfg.namespace,
            job_name
        );
        let resp = self
            .http
            .delete(&url)
            .send()
            .await
            .map_err(|e| format!("Kubernetes delete_job request failed: {e}"))?;
        if resp.status().is_success() || resp.status() == reqwest::StatusCode::NOT_FOUND {
            Ok(())
        } else {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            Err(format!("Kubernetes delete_job failed ({status}): {body}"))
        }
    }
}

/// Parses a Kubernetes `batch/v1` Job JSON object into [`K8sJobState`].
pub(crate) fn parse_job_state(job: &Value) -> K8sJobState {
    let status = &job["status"];
    if status["succeeded"].as_i64().unwrap_or(0) >= 1 {
        return K8sJobState::Succeeded;
    }
    if status["failed"].as_i64().unwrap_or(0) >= 1 {
        let reason = status["conditions"]
            .as_array()
            .and_then(|arr| {
                arr.iter().find_map(|c| {
                    (c["type"].as_str() == Some("Failed") && c["status"].as_str() == Some("True"))
                        .then(|| {
                            c["message"]
                                .as_str()
                                .or_else(|| c["reason"].as_str())
                                .unwrap_or("job failed")
                                .to_string()
                        })
                })
            })
            .unwrap_or_else(|| "job pod failed".to_string());
        return K8sJobState::Failed(reason);
    }
    if status["active"].as_i64().unwrap_or(0) >= 1 {
        return K8sJobState::Running;
    }
    K8sJobState::Pending
}

#[cfg(test)]
mod tests;
