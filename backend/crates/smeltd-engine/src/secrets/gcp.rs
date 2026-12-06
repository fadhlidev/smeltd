//! Google Cloud Secret Manager backend.
//!
//! Configuration environment variables:
//! - `SMELTD_GCP_PROJECT` (or `GOOGLE_CLOUD_PROJECT`): GCP project ID
//! - Auth (first present wins):
//!   - `SMELTD_GCP_ACCESS_TOKEN`: pre-minted OAuth2 access token
//!   - `SMELTD_GCP_CREDENTIALS_JSON`: service account JSON text
//!   - `SMELTD_GCP_CREDENTIALS_FILE` (or `GOOGLE_APPLICATION_CREDENTIALS`): path
//!     to service account JSON file
//! - `SMELTD_GCP_ENDPOINT`: optional API base URL override (default
//!   `https://secretmanager.googleapis.com`)
//! - `SMELTD_GCP_TOKEN_URL`: optional OAuth2 token URL override (default
//!   `https://oauth2.googleapis.com/token`)

use std::fmt;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::Utc;
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::SecretError;
use super::backend::{SecretBackend, http_agent, opt_var};

/// Default GCP Secret Manager API base URL.
const DEFAULT_ENDPOINT: &str = "https://secretmanager.googleapis.com";
/// Default Google OAuth2 token exchange URL.
const DEFAULT_TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
/// OAuth2 scope for Google Cloud Secret Manager.
const SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";

/// Cached OAuth2 access token with its expiry instant.
struct CachedToken {
    /// Bearer token string.
    value: String,
    /// Instant after which the token must be refreshed.
    expires_at: Instant,
}

/// Parsed fields from a Google Service Account JSON key file.
#[derive(Clone, Deserialize)]
pub struct ServiceAccountKey {
    /// Service account email (`client_email`).
    pub client_email: String,
    /// PKCS#8 PEM RSA private key (`private_key`).
    pub private_key: String,
    /// Optional token URI from the key file (`token_uri`).
    #[serde(default)]
    pub token_uri: Option<String>,
}

impl fmt::Debug for ServiceAccountKey {
    /// Masks `private_key`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServiceAccountKey")
            .field("client_email", &self.client_email)
            .field("private_key", &"***")
            .field("token_uri", &self.token_uri)
            .finish()
    }
}

/// Authentication method for [`GcpBackend`].
#[derive(Clone)]
pub enum GcpAuth {
    /// Pre-supplied OAuth2 bearer token.
    AccessToken(String),
    /// Service Account JWT exchange (RS256).
    ServiceAccount {
        /// Parsed service account key.
        key: ServiceAccountKey,
        /// OAuth2 token exchange endpoint.
        token_url: String,
    },
}

impl fmt::Debug for GcpAuth {
    /// Masks tokens and private keys.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AccessToken(_) => f.write_str("AccessToken(***)"),
            Self::ServiceAccount { key, token_url } => f
                .debug_struct("ServiceAccount")
                .field("key", key)
                .field("token_url", token_url)
                .finish(),
        }
    }
}

/// Configuration for [`GcpBackend`].
#[derive(Debug, Clone)]
pub struct GcpConfig {
    /// GCP project ID.
    pub project: String,
    /// Secret Manager API base URL (no trailing slash).
    pub endpoint: String,
    /// Authentication method.
    pub auth: GcpAuth,
}

/// JWT claims for Google OAuth2 service account assertion.
#[derive(Serialize)]
struct JwtClaims<'a> {
    /// Issuer (service account email).
    iss: &'a str,
    /// Space-delimited OAuth2 scopes.
    scope: &'a str,
    /// Audience (token endpoint URL).
    aud: &'a str,
    /// Expiration Unix timestamp.
    exp: i64,
    /// Issued-at Unix timestamp.
    iat: i64,
}

/// Google Cloud Secret Manager backend.
pub struct GcpBackend {
    /// Validated configuration.
    config: GcpConfig,
    /// Reusable blocking HTTP client.
    agent: ureq::Agent,
    /// Cached bearer token.
    token_cache: Mutex<Option<CachedToken>>,
}

impl fmt::Debug for GcpBackend {
    /// Delegates to [`GcpConfig`]'s redacted `Debug` impl.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GcpBackend")
            .field("config", &self.config)
            .finish()
    }
}

impl GcpBackend {
    /// Creates a GCP Secret Manager backend from explicit [`GcpConfig`].
    pub fn new(mut config: GcpConfig) -> Self {
        config.endpoint = config.endpoint.trim_end_matches('/').to_owned();
        Self {
            config,
            agent: http_agent(),
            token_cache: Mutex::new(None),
        }
    }

    /// Builds a GCP Secret Manager backend from environment variables.
    ///
    /// # Errors
    /// Missing project ID, credentials, or malformed service account JSON.
    pub fn from_vars(var: &impl Fn(&str) -> Option<String>) -> Result<Self, SecretError> {
        let project = opt_var(var, "SMELTD_GCP_PROJECT")
            .or_else(|| opt_var(var, "GOOGLE_CLOUD_PROJECT"))
            .ok_or_else(|| {
                SecretError::Backend(
                    "gcp secret backend requires `SMELTD_GCP_PROJECT` (or `GOOGLE_CLOUD_PROJECT`)"
                        .into(),
                )
            })?;
        let endpoint =
            opt_var(var, "SMELTD_GCP_ENDPOINT").unwrap_or_else(|| DEFAULT_ENDPOINT.to_owned());
        let token_url_override = opt_var(var, "SMELTD_GCP_TOKEN_URL");

        let auth = if let Some(tok) = opt_var(var, "SMELTD_GCP_ACCESS_TOKEN") {
            GcpAuth::AccessToken(tok)
        } else {
            let raw_json = if let Some(inline) = opt_var(var, "SMELTD_GCP_CREDENTIALS_JSON") {
                inline
            } else {
                let path = opt_var(var, "SMELTD_GCP_CREDENTIALS_FILE")
                    .or_else(|| opt_var(var, "GOOGLE_APPLICATION_CREDENTIALS"))
                    .ok_or_else(|| {
                        SecretError::Backend(
                            "gcp secret backend requires `SMELTD_GCP_ACCESS_TOKEN`, `SMELTD_GCP_CREDENTIALS_JSON`, or `SMELTD_GCP_CREDENTIALS_FILE`".into(),
                        )
                    })?;
                std::fs::read_to_string(&path).map_err(|e| {
                    SecretError::Backend(format!("could not read GCP credentials `{path}`: {e}"))
                })?
            };
            let key: ServiceAccountKey = serde_json::from_str(&raw_json).map_err(|e| {
                SecretError::Backend(format!("invalid GCP service account JSON: {e}"))
            })?;
            let token_url = token_url_override
                .or_else(|| key.token_uri.clone())
                .unwrap_or_else(|| DEFAULT_TOKEN_URL.to_owned());
            GcpAuth::ServiceAccount { key, token_url }
        };

        Ok(Self::new(GcpConfig {
            project,
            endpoint,
            auth,
        }))
    }

    /// Returns a valid OAuth2 bearer token, refreshing via RS256 JWT when expired.
    fn bearer_token(&self) -> Result<String, SecretError> {
        match &self.config.auth {
            GcpAuth::AccessToken(t) => Ok(t.clone()),
            GcpAuth::ServiceAccount { key, token_url } => {
                if let Ok(guard) = self.token_cache.lock()
                    && let Some(cached) = guard.as_ref()
                    && Instant::now() < cached.expires_at
                {
                    return Ok(cached.value.clone());
                }
                let now = Utc::now().timestamp();
                let claims = JwtClaims {
                    iss: &key.client_email,
                    scope: SCOPE,
                    aud: token_url,
                    iat: now,
                    exp: now + 3600,
                };
                let enc_key =
                    EncodingKey::from_rsa_pem(key.private_key.as_bytes()).map_err(|e| {
                        SecretError::Backend(format!("invalid GCP private key PEM: {e}"))
                    })?;
                let assertion = encode(&Header::new(Algorithm::RS256), &claims, &enc_key)
                    .map_err(|e| SecretError::Backend(format!("failed to sign GCP JWT: {e}")))?;

                let form = [
                    ("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"),
                    ("assertion", assertion.as_str()),
                ];
                let mut resp = self
                    .agent
                    .post(token_url.as_str())
                    .send_form(form)
                    .map_err(|e| SecretError::Backend(format!("gcp token request failed: {e}")))?;
                let status = resp.status().as_u16();
                if !(200..300).contains(&status) {
                    return Err(SecretError::Backend(format!(
                        "gcp token endpoint returned HTTP {status}"
                    )));
                }
                let body = resp.body_mut().read_to_string().map_err(|e| {
                    SecretError::Backend(format!("gcp token response read failed: {e}"))
                })?;
                let json: Value = serde_json::from_str(&body).map_err(|e| {
                    SecretError::Backend(format!("gcp token response is not JSON: {e}"))
                })?;
                let token = json
                    .get("access_token")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        SecretError::Backend("gcp token response missing `access_token`".into())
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
}

impl SecretBackend for GcpBackend {
    /// Returns `"gcp"`.
    fn kind(&self) -> &'static str {
        "gcp"
    }

    /// Accesses the `latest` version of secret `name` in GCP Secret Manager.
    fn get(&self, name: &str) -> Result<Option<String>, SecretError> {
        let token = self.bearer_token()?;
        let url = format!(
            "{}/v1/projects/{}/secrets/{name}/versions/latest:access",
            self.config.endpoint, self.config.project
        );
        let mut resp = self
            .agent
            .get(&url)
            .header("Authorization", &format!("Bearer {token}"))
            .call()
            .map_err(|e| SecretError::Backend(format!("gcp secret manager request failed: {e}")))?;
        let status = resp.status().as_u16();
        if status == 404 {
            return Ok(None);
        }
        if !(200..300).contains(&status) {
            return Err(SecretError::Backend(format!(
                "gcp secret manager returned HTTP {status} for `{name}`"
            )));
        }
        let body = resp.body_mut().read_to_string().map_err(|e| {
            SecretError::Backend(format!("gcp secret manager response read failed: {e}"))
        })?;
        let json: Value = serde_json::from_str(&body).map_err(|e| {
            SecretError::Backend(format!("gcp secret manager response is not JSON: {e}"))
        })?;
        let Some(b64) = json
            .get("payload")
            .and_then(|p| p.get("data"))
            .and_then(Value::as_str)
        else {
            return Ok(None);
        };
        let raw = BASE64
            .decode(b64)
            .map_err(|e| SecretError::Backend(format!("gcp secret payload is not base64: {e}")))?;
        let text = String::from_utf8(raw)
            .map_err(|e| SecretError::Backend(format!("gcp secret payload is not UTF-8: {e}")))?;
        Ok(Some(text))
    }
}
