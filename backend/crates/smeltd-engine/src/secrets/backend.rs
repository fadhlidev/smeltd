//! Pluggable external secret backend trait and environment factory.
//!
//! Supported providers (selected via `SMELTD_SECRET_BACKEND`):
//! - `vault`: HashiCorp Vault KV v2 / v1 ([`super::vault::VaultBackend`])
//! - `aws`: AWS Secrets Manager ([`super::aws::AwsBackend`])
//! - `azure`: Azure Key Vault ([`super::azure::AzureBackend`])
//! - `gcp`: Google Cloud Secret Manager ([`super::gcp::GcpBackend`])

use std::sync::Arc;
use std::time::Duration;

use super::SecretError;
use super::aws::AwsBackend;
use super::azure::AzureBackend;
use super::gcp::GcpBackend;
use super::vault::VaultBackend;

/// Env var selecting the external secret backend (`vault`, `aws`, `azure`, `gcp`).
pub const BACKEND_ENV: &str = "SMELTD_SECRET_BACKEND";

/// Default HTTP request timeout for external secret backends.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(15);

/// An external secret provider queried before the local encrypted store.
///
/// Implementations must never include secret values, tokens, or private keys
/// in `Debug` output or [`SecretError`] messages.
pub trait SecretBackend: Send + Sync + std::fmt::Debug {
    /// Short provider identifier (e.g. `"vault"`, `"aws"`, `"azure"`, `"gcp"`).
    fn kind(&self) -> &'static str;

    /// Fetches the plaintext value of secret `name`, or `Ok(None)` when the
    /// secret does not exist in this backend.
    ///
    /// # Errors
    /// Network, authentication, or response-decoding failures.
    fn get(&self, name: &str) -> Result<Option<String>, SecretError>;
}

/// Builds a blocking [`ureq::Agent`] configured with Smeltd's standard
/// timeout and non-throwing HTTP status handling so backends can map 404 to
/// `Ok(None)` cleanly.
pub(super) fn http_agent() -> ureq::Agent {
    ureq::Agent::config_builder()
        .timeout_global(Some(DEFAULT_TIMEOUT))
        .http_status_as_error(false)
        .build()
        .into()
}

/// Reads an optional non-empty variable from `var`.
pub(super) fn opt_var(var: &impl Fn(&str) -> Option<String>, key: &str) -> Option<String> {
    var(key)
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
}

/// Reads a required non-empty variable from `var`, returning a clear
/// [`SecretError::Backend`] when missing.
pub(super) fn req_var(
    provider: &str,
    var: &impl Fn(&str) -> Option<String>,
    key: &str,
) -> Result<String, SecretError> {
    opt_var(var, key).ok_or_else(|| {
        SecretError::Backend(format!(
            "{provider} secret backend requires environment variable `{key}`"
        ))
    })
}

/// Constructs the configured external [`SecretBackend`] from `var`, or
/// `Ok(None)` when `SMELTD_SECRET_BACKEND` is unset or empty.
///
/// # Errors
/// Unknown backend name or missing required provider variables.
pub fn from_vars(
    var: impl Fn(&str) -> Option<String>,
) -> Result<Option<Arc<dyn SecretBackend>>, SecretError> {
    let Some(raw) = opt_var(&var, BACKEND_ENV) else {
        return Ok(None);
    };
    let backend: Arc<dyn SecretBackend> = match raw.to_ascii_lowercase().as_str() {
        "vault" | "hashicorp_vault" => Arc::new(VaultBackend::from_vars(&var)?),
        "aws" | "aws_secrets_manager" => Arc::new(AwsBackend::from_vars(&var)?),
        "azure" | "azure_key_vault" => Arc::new(AzureBackend::from_vars(&var)?),
        "gcp" | "gcp_secret_manager" => Arc::new(GcpBackend::from_vars(&var)?),
        other => {
            return Err(SecretError::Backend(format!(
                "unknown secret backend `{other}` in {BACKEND_ENV} (expected vault, aws, azure, or gcp)"
            )));
        }
    };
    Ok(Some(backend))
}
