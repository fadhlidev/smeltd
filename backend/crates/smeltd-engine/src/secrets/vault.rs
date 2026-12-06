//! HashiCorp Vault KV (v2 and v1) secret backend.
//!
//! Configuration environment variables:
//! - `SMELTD_VAULT_ADDR` (or `VAULT_ADDR`): Vault base URL (e.g. `http://127.0.0.1:8200`)
//! - `SMELTD_VAULT_TOKEN` (or `VAULT_TOKEN`): Vault authentication token
//! - `SMELTD_VAULT_MOUNT`: KV mount point (default `"secret"`)
//! - `SMELTD_VAULT_PREFIX`: path prefix under the mount (default `"smeltd"`)
//! - `SMELTD_VAULT_KV_VERSION`: `"2"` (default) or `"1"`
//! - `SMELTD_VAULT_FIELD`: key name inside per-secret maps (default `"value"`)
//! - `SMELTD_VAULT_NAMESPACE` (or `VAULT_NAMESPACE`): optional Vault Enterprise namespace

use std::fmt;

use serde_json::Value;

use super::SecretError;
use super::backend::{SecretBackend, http_agent, opt_var};

/// KV engine version supported by [`VaultBackend`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KvVersion {
    /// Vault KV version 1 (`/v1/{mount}/{path}`).
    V1,
    /// Vault KV version 2 (`/v1/{mount}/data/{path}`).
    V2,
}

/// Configuration for [`VaultBackend`]. `Debug` redacts `token`.
#[derive(Clone)]
pub struct VaultConfig {
    /// Base URL of the Vault server (no trailing slash).
    pub addr: String,
    /// Vault bearer / `X-Vault-Token` token.
    pub token: String,
    /// KV secrets engine mount name (default `"secret"`).
    pub mount: String,
    /// Path prefix inside the mount (default `"smeltd"`).
    pub prefix: String,
    /// KV version (default [`KvVersion::V2`]).
    pub kv_version: KvVersion,
    /// Field name extracted from per-secret JSON maps (default `"value"`).
    pub field: String,
    /// Optional Vault Enterprise namespace (`X-Vault-Namespace`).
    pub namespace: Option<String>,
}

impl fmt::Debug for VaultConfig {
    /// Masks `token` so it never appears in logs or error traces.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VaultConfig")
            .field("addr", &self.addr)
            .field("token", &"***")
            .field("mount", &self.mount)
            .field("prefix", &self.prefix)
            .field("kv_version", &self.kv_version)
            .field("field", &self.field)
            .field("namespace", &self.namespace)
            .finish()
    }
}

/// HashiCorp Vault secret backend.
pub struct VaultBackend {
    /// Validated configuration.
    config: VaultConfig,
    /// Reusable blocking HTTP client.
    agent: ureq::Agent,
}

impl fmt::Debug for VaultBackend {
    /// Delegates to [`VaultConfig`]'s redacted `Debug` impl.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VaultBackend")
            .field("config", &self.config)
            .finish()
    }
}

impl VaultBackend {
    /// Creates a Vault backend from explicit [`VaultConfig`].
    pub fn new(mut config: VaultConfig) -> Self {
        config.addr = config.addr.trim_end_matches('/').to_owned();
        config.mount = config.mount.trim_matches('/').to_owned();
        config.prefix = config.prefix.trim_matches('/').to_owned();
        Self {
            config,
            agent: http_agent(),
        }
    }

    /// Builds a Vault backend from environment variables.
    ///
    /// # Errors
    /// Missing `SMELTD_VAULT_ADDR`/`VAULT_ADDR`, `SMELTD_VAULT_TOKEN`/`VAULT_TOKEN`,
    /// or invalid `SMELTD_VAULT_KV_VERSION`.
    pub fn from_vars(var: &impl Fn(&str) -> Option<String>) -> Result<Self, SecretError> {
        let addr = opt_var(var, "SMELTD_VAULT_ADDR")
            .or_else(|| opt_var(var, "VAULT_ADDR"))
            .ok_or_else(|| {
                SecretError::Backend(
                    "vault secret backend requires `SMELTD_VAULT_ADDR` (or `VAULT_ADDR`)".into(),
                )
            })?;
        let token = opt_var(var, "SMELTD_VAULT_TOKEN")
            .or_else(|| opt_var(var, "VAULT_TOKEN"))
            .ok_or_else(|| {
                SecretError::Backend(
                    "vault secret backend requires `SMELTD_VAULT_TOKEN` (or `VAULT_TOKEN`)".into(),
                )
            })?;
        let mount = opt_var(var, "SMELTD_VAULT_MOUNT").unwrap_or_else(|| "secret".to_owned());
        let prefix = opt_var(var, "SMELTD_VAULT_PREFIX").unwrap_or_else(|| "smeltd".to_owned());
        let field = opt_var(var, "SMELTD_VAULT_FIELD").unwrap_or_else(|| "value".to_owned());
        let namespace =
            opt_var(var, "SMELTD_VAULT_NAMESPACE").or_else(|| opt_var(var, "VAULT_NAMESPACE"));
        let kv_version = match opt_var(var, "SMELTD_VAULT_KV_VERSION").as_deref() {
            None | Some("2" | "v2") => KvVersion::V2,
            Some("1" | "v1") => KvVersion::V1,
            Some(other) => {
                return Err(SecretError::Backend(format!(
                    "invalid SMELTD_VAULT_KV_VERSION `{other}` (expected 1 or 2)"
                )));
            }
        };
        Ok(Self::new(VaultConfig {
            addr,
            token,
            mount,
            prefix,
            kv_version,
            field,
            namespace,
        }))
    }

    /// Builds the Vault KV URL for relative `path`.
    fn url_for(&self, path: &str) -> String {
        let trimmed = path.trim_matches('/');
        match self.config.kv_version {
            KvVersion::V2 => format!(
                "{}/v1/{}/data/{}",
                self.config.addr, self.config.mount, trimmed
            ),
            KvVersion::V1 => format!("{}/v1/{}/{}", self.config.addr, self.config.mount, trimmed),
        }
    }

    /// Fetches the JSON data map at `path`, returning `Ok(None)` on 404.
    fn fetch_map(&self, path: &str) -> Result<Option<serde_json::Map<String, Value>>, SecretError> {
        let url = self.url_for(path);
        let mut req = self
            .agent
            .get(&url)
            .header("X-Vault-Token", self.config.token.as_str());
        if let Some(ns) = &self.config.namespace {
            req = req.header("X-Vault-Namespace", ns.as_str());
        }
        let mut resp = req
            .call()
            .map_err(|e| SecretError::Backend(format!("vault request failed: {e}")))?;
        let status = resp.status().as_u16();
        if status == 404 {
            return Ok(None);
        }
        if !(200..300).contains(&status) {
            return Err(SecretError::Backend(format!(
                "vault returned HTTP {status} for path `{path}`"
            )));
        }
        let body = resp
            .body_mut()
            .read_to_string()
            .map_err(|e| SecretError::Backend(format!("vault response read failed: {e}")))?;
        let json: Value = serde_json::from_str(&body)
            .map_err(|e| SecretError::Backend(format!("vault response is not valid JSON: {e}")))?;
        let map_val = match self.config.kv_version {
            KvVersion::V2 => json.get("data").and_then(|d| d.get("data")),
            KvVersion::V1 => json.get("data"),
        };
        Ok(map_val.and_then(Value::as_object).cloned())
    }
}

impl SecretBackend for VaultBackend {
    /// Returns `"vault"`.
    fn kind(&self) -> &'static str {
        "vault"
    }

    /// Looks up `name` at `{prefix}/{name}` (extracting `field` or a single
    /// string entry), falling back to key `name` inside the shared map at
    /// `{prefix}`.
    fn get(&self, name: &str) -> Result<Option<String>, SecretError> {
        let item_path = if self.config.prefix.is_empty() {
            name.to_owned()
        } else {
            format!("{}/{name}", self.config.prefix)
        };
        if let Some(map) = self.fetch_map(&item_path)? {
            if let Some(v) = map.get(&self.config.field).and_then(value_to_string) {
                return Ok(Some(v));
            }
            if let Some(v) = map.get(name).and_then(value_to_string) {
                return Ok(Some(v));
            }
            if map.len() == 1
                && let Some(v) = map.values().next().and_then(value_to_string)
            {
                return Ok(Some(v));
            }
        }
        if !self.config.prefix.is_empty()
            && let Some(map) = self.fetch_map(&self.config.prefix)?
            && let Some(v) = map.get(name).and_then(value_to_string)
        {
            return Ok(Some(v));
        }
        Ok(None)
    }
}

/// Converts a scalar Vault JSON value into a string secret.
fn value_to_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}
