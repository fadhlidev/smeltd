//! Azure Key Vault secret backend.
//!
//! Configuration environment variables:
//! - `SMELTD_AZURE_VAULT_URL`: Key Vault base URL (e.g. `https://my-vault.vault.azure.net`)
//! - Either `SMELTD_AZURE_ACCESS_TOKEN` (pre-minted bearer token), or service
//!   principal client credentials:
//!   - `SMELTD_AZURE_TENANT_ID` (or `AZURE_TENANT_ID`)
//!   - `SMELTD_AZURE_CLIENT_ID` (or `AZURE_CLIENT_ID`)
//!   - `SMELTD_AZURE_CLIENT_SECRET` (or `AZURE_CLIENT_SECRET`)
//! - `SMELTD_AZURE_TOKEN_URL`: optional OAuth2 token URL override (for testing)

use std::fmt;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde_json::Value;

use super::SecretError;
use super::backend::{SecretBackend, http_agent, opt_var, req_var};

/// Cached OAuth2 bearer token with its refresh deadline.
struct CachedToken {
    /// Bearer token text.
    value: String,
    /// Instant after which the token should be refreshed.
    expires_at: Instant,
}

/// Authentication strategy for [`AzureBackend`].
#[derive(Clone)]
pub enum AzureAuth {
    /// Pre-supplied bearer access token.
    AccessToken(String),
    /// OAuth2 client-credentials flow against Microsoft Entra ID.
    ClientCredentials {
        /// Token endpoint URL.
        token_url: String,
        /// Application (client) ID.
        client_id: String,
        /// Application client secret.
        client_secret: String,
    },
}

impl fmt::Debug for AzureAuth {
    /// Masks secrets and access tokens.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AccessToken(_) => f.write_str("AccessToken(***)"),
            Self::ClientCredentials {
                token_url,
                client_id,
                ..
            } => f
                .debug_struct("ClientCredentials")
                .field("token_url", token_url)
                .field("client_id", client_id)
                .field("client_secret", &"***")
                .finish(),
        }
    }
}

/// Configuration for [`AzureBackend`].
#[derive(Debug, Clone)]
pub struct AzureConfig {
    /// Key Vault base URL (no trailing slash).
    pub vault_url: String,
    /// Authentication method.
    pub auth: AzureAuth,
}

/// Azure Key Vault secret backend.
pub struct AzureBackend {
    /// Validated configuration.
    config: AzureConfig,
    /// Reusable blocking HTTP client.
    agent: ureq::Agent,
    /// Cached bearer token for client-credentials auth.
    token_cache: Mutex<Option<CachedToken>>,
}

impl fmt::Debug for AzureBackend {
    /// Delegates to [`AzureConfig`]'s redacted `Debug` impl.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AzureBackend")
            .field("config", &self.config)
            .finish()
    }
}

impl AzureBackend {
    /// Creates an Azure Key Vault backend from explicit [`AzureConfig`].
    pub fn new(mut config: AzureConfig) -> Self {
        config.vault_url = config.vault_url.trim_end_matches('/').to_owned();
        Self {
            config,
            agent: http_agent(),
            token_cache: Mutex::new(None),
        }
    }

    /// Builds an Azure Key Vault backend from environment variables.
    ///
    /// # Errors
    /// Missing `SMELTD_AZURE_VAULT_URL` or auth credentials.
    pub fn from_vars(var: &impl Fn(&str) -> Option<String>) -> Result<Self, SecretError> {
        let vault_url = req_var("azure", var, "SMELTD_AZURE_VAULT_URL")?;
        let auth = if let Some(tok) = opt_var(var, "SMELTD_AZURE_ACCESS_TOKEN") {
            AzureAuth::AccessToken(tok)
        } else {
            let tenant = opt_var(var, "SMELTD_AZURE_TENANT_ID")
                .or_else(|| opt_var(var, "AZURE_TENANT_ID"))
                .ok_or_else(|| {
                    SecretError::Backend(
                        "azure secret backend requires `SMELTD_AZURE_TENANT_ID` (or `AZURE_TENANT_ID`)"
                            .into(),
                    )
                })?;
            let client_id = opt_var(var, "SMELTD_AZURE_CLIENT_ID")
                .or_else(|| opt_var(var, "AZURE_CLIENT_ID"))
                .ok_or_else(|| {
                    SecretError::Backend(
                        "azure secret backend requires `SMELTD_AZURE_CLIENT_ID` (or `AZURE_CLIENT_ID`)"
                            .into(),
                    )
                })?;
            let client_secret = opt_var(var, "SMELTD_AZURE_CLIENT_SECRET")
                .or_else(|| opt_var(var, "AZURE_CLIENT_SECRET"))
                .ok_or_else(|| {
                    SecretError::Backend(
                        "azure secret backend requires `SMELTD_AZURE_CLIENT_SECRET` (or `AZURE_CLIENT_SECRET`)"
                            .into(),
                    )
                })?;
            let token_url = opt_var(var, "SMELTD_AZURE_TOKEN_URL").unwrap_or_else(|| {
                format!("https://login.microsoftonline.com/{tenant}/oauth2/v2.0/token")
            });
            AzureAuth::ClientCredentials {
                token_url,
                client_id,
                client_secret,
            }
        };
        Ok(Self::new(AzureConfig { vault_url, auth }))
    }

    /// Returns a valid bearer access token, refreshing when expired.
    fn bearer_token(&self) -> Result<String, SecretError> {
        match &self.config.auth {
            AzureAuth::AccessToken(t) => Ok(t.clone()),
            AzureAuth::ClientCredentials {
                token_url,
                client_id,
                client_secret,
            } => {
                if let Ok(guard) = self.token_cache.lock()
                    && let Some(cached) = guard.as_ref()
                    && Instant::now() < cached.expires_at
                {
                    return Ok(cached.value.clone());
                }
                let form = [
                    ("grant_type", "client_credentials"),
                    ("client_id", client_id.as_str()),
                    ("client_secret", client_secret.as_str()),
                    ("scope", "https://vault.azure.net/.default"),
                ];
                let mut resp = self
                    .agent
                    .post(token_url.as_str())
                    .send_form(form)
                    .map_err(|e| {
                        SecretError::Backend(format!("azure token request failed: {e}"))
                    })?;
                let status = resp.status().as_u16();
                if !(200..300).contains(&status) {
                    return Err(SecretError::Backend(format!(
                        "azure token endpoint returned HTTP {status}"
                    )));
                }
                let body = resp.body_mut().read_to_string().map_err(|e| {
                    SecretError::Backend(format!("azure token response read failed: {e}"))
                })?;
                let json: Value = serde_json::from_str(&body).map_err(|e| {
                    SecretError::Backend(format!("azure token response is not JSON: {e}"))
                })?;
                let token = json
                    .get("access_token")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        SecretError::Backend("azure token response missing `access_token`".into())
                    })?
                    .to_owned();
                let ttl = json
                    .get("expires_in")
                    .and_then(Value::as_u64)
                    .unwrap_or(300)
                    .saturating_sub(30);
                if let Ok(mut guard) = self.token_cache.lock() {
                    *guard = Some(CachedToken {
                        value: token.clone(),
                        expires_at: Instant::now() + Duration::from_secs(ttl),
                    });
                }
                Ok(token)
            }
        }
    }

    /// Fetches secret `key` from Azure Key Vault, returning `Ok(None)` on 404.
    fn fetch_key(&self, key: &str, token: &str) -> Result<Option<String>, SecretError> {
        let url = format!("{}/secrets/{key}?api-version=7.4", self.config.vault_url);
        let mut resp = self
            .agent
            .get(&url)
            .header("Authorization", &format!("Bearer {token}"))
            .call()
            .map_err(|e| SecretError::Backend(format!("azure key vault request failed: {e}")))?;
        let status = resp.status().as_u16();
        if status == 404 {
            return Ok(None);
        }
        if !(200..300).contains(&status) {
            return Err(SecretError::Backend(format!(
                "azure key vault returned HTTP {status} for `{key}`"
            )));
        }
        let body = resp.body_mut().read_to_string().map_err(|e| {
            SecretError::Backend(format!("azure key vault response read failed: {e}"))
        })?;
        let json: Value = serde_json::from_str(&body).map_err(|e| {
            SecretError::Backend(format!("azure key vault response is not JSON: {e}"))
        })?;
        Ok(json.get("value").and_then(Value::as_str).map(str::to_owned))
    }
}

impl SecretBackend for AzureBackend {
    /// Returns `"azure"`.
    fn kind(&self) -> &'static str {
        "azure"
    }

    /// Fetches `name` from Azure Key Vault; if `name` contains `_` and isn't
    /// found, retries with `-` (Azure Key Vault secret names disallow `_`).
    fn get(&self, name: &str) -> Result<Option<String>, SecretError> {
        let token = self.bearer_token()?;
        if let Some(v) = self.fetch_key(name, &token)? {
            return Ok(Some(v));
        }
        if name.contains('_') {
            let dashed = name.replace('_', "-");
            return self.fetch_key(&dashed, &token);
        }
        Ok(None)
    }
}
