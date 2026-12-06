//! AWS Secrets Manager secret backend using AWS Signature Version 4.
//!
//! Configuration environment variables:
//! - `SMELTD_AWS_REGION` (or `AWS_REGION`, default `"us-east-1"`)
//! - `SMELTD_AWS_ACCESS_KEY_ID` (or `AWS_ACCESS_KEY_ID`)
//! - `SMELTD_AWS_SECRET_ACCESS_KEY` (or `AWS_SECRET_ACCESS_KEY`)
//! - `SMELTD_AWS_SESSION_TOKEN` (or `AWS_SESSION_TOKEN`, optional)
//! - `SMELTD_AWS_ENDPOINT`: optional custom endpoint URL (e.g. Moto / LocalStack)
//! - `SMELTD_AWS_SECRET_PREFIX`: optional prefix prepended to secret names

use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::Utc;
use hmac::{Hmac, KeyInit as _, Mac as _};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};

use super::SecretError;
use super::backend::{SecretBackend, http_agent, opt_var};

/// HMAC-SHA256 type alias for AWS Signature Version 4.
type HmacSha256 = Hmac<Sha256>;

/// Configuration for [`AwsBackend`]. `Debug` redacts secret credentials.
#[derive(Clone)]
pub struct AwsConfig {
    /// AWS region (e.g. `us-east-1`).
    pub region: String,
    /// AWS access key ID.
    pub access_key_id: String,
    /// AWS secret access key.
    pub secret_access_key: String,
    /// Optional STS session token.
    pub session_token: Option<String>,
    /// Endpoint URL (defaults to `https://secretsmanager.{region}.amazonaws.com`).
    pub endpoint: String,
    /// Optional prefix prepended to each secret name.
    pub prefix: String,
}

impl fmt::Debug for AwsConfig {
    /// Masks `secret_access_key` and `session_token`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsConfig")
            .field("region", &self.region)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"***")
            .field("session_token", &self.session_token.as_ref().map(|_| "***"))
            .field("endpoint", &self.endpoint)
            .field("prefix", &self.prefix)
            .finish()
    }
}

/// AWS Secrets Manager secret backend.
pub struct AwsBackend {
    /// Validated configuration.
    config: AwsConfig,
    /// Reusable blocking HTTP client.
    agent: ureq::Agent,
}

impl fmt::Debug for AwsBackend {
    /// Delegates to [`AwsConfig`]'s redacted `Debug` impl.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsBackend")
            .field("config", &self.config)
            .finish()
    }
}

impl AwsBackend {
    /// Creates an AWS Secrets Manager backend from explicit [`AwsConfig`].
    pub fn new(mut config: AwsConfig) -> Self {
        config.endpoint = config.endpoint.trim_end_matches('/').to_owned();
        Self {
            config,
            agent: http_agent(),
        }
    }

    /// Builds an AWS Secrets Manager backend from environment variables.
    ///
    /// # Errors
    /// Missing access key ID or secret access key.
    pub fn from_vars(var: &impl Fn(&str) -> Option<String>) -> Result<Self, SecretError> {
        let region = opt_var(var, "SMELTD_AWS_REGION")
            .or_else(|| opt_var(var, "AWS_REGION"))
            .unwrap_or_else(|| "us-east-1".to_owned());
        let access_key_id = opt_var(var, "SMELTD_AWS_ACCESS_KEY_ID")
            .or_else(|| opt_var(var, "AWS_ACCESS_KEY_ID"))
            .ok_or_else(|| {
                SecretError::Backend(
                    "aws secret backend requires `SMELTD_AWS_ACCESS_KEY_ID` (or `AWS_ACCESS_KEY_ID`)"
                        .into(),
                )
            })?;
        let secret_access_key = opt_var(var, "SMELTD_AWS_SECRET_ACCESS_KEY")
            .or_else(|| opt_var(var, "AWS_SECRET_ACCESS_KEY"))
            .ok_or_else(|| {
                SecretError::Backend(
                    "aws secret backend requires `SMELTD_AWS_SECRET_ACCESS_KEY` (or `AWS_SECRET_ACCESS_KEY`)"
                        .into(),
                )
            })?;
        let session_token =
            opt_var(var, "SMELTD_AWS_SESSION_TOKEN").or_else(|| opt_var(var, "AWS_SESSION_TOKEN"));
        let endpoint = opt_var(var, "SMELTD_AWS_ENDPOINT")
            .unwrap_or_else(|| format!("https://secretsmanager.{region}.amazonaws.com"));
        let prefix = opt_var(var, "SMELTD_AWS_SECRET_PREFIX").unwrap_or_default();
        Ok(Self::new(AwsConfig {
            region,
            access_key_id,
            secret_access_key,
            session_token,
            endpoint,
            prefix,
        }))
    }
}

impl SecretBackend for AwsBackend {
    /// Returns `"aws"`.
    fn kind(&self) -> &'static str {
        "aws"
    }

    /// Calls `secretsmanager.GetSecretValue` signed with AWS SigV4.
    fn get(&self, name: &str) -> Result<Option<String>, SecretError> {
        let secret_id = format!("{}{name}", self.config.prefix);
        let payload = json!({ "SecretId": secret_id }).to_string();
        let host = extract_host(&self.config.endpoint)?;
        let now = Utc::now();
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date_stamp = now.format("%Y%m%d").to_string();
        let target = "secretsmanager.GetSecretValue";
        let content_type = "application/x-amz-json-1.1";

        let auth_header = sign_v4(
            &self.config,
            &host,
            &amz_date,
            &date_stamp,
            content_type,
            target,
            &payload,
        );

        let url = format!("{}/", self.config.endpoint);
        let mut req = self
            .agent
            .post(&url)
            .header("Host", &host)
            .header("Content-Type", content_type)
            .header("X-Amz-Date", &amz_date)
            .header("X-Amz-Target", target)
            .header("Authorization", &auth_header);
        if let Some(tok) = &self.config.session_token {
            req = req.header("X-Amz-Security-Token", tok.as_str());
        }

        let mut resp = req
            .send(payload.as_str())
            .map_err(|e| SecretError::Backend(format!("aws secretsmanager request failed: {e}")))?;
        let status = resp.status().as_u16();
        let body = resp.body_mut().read_to_string().map_err(|e| {
            SecretError::Backend(format!("aws secretsmanager response read failed: {e}"))
        })?;
        if status == 400 || status == 404 {
            if body.contains("ResourceNotFoundException") {
                return Ok(None);
            }
            return Err(SecretError::Backend(format!(
                "aws secretsmanager returned HTTP {status} for `{secret_id}`"
            )));
        }
        if !(200..300).contains(&status) {
            return Err(SecretError::Backend(format!(
                "aws secretsmanager returned HTTP {status} for `{secret_id}`"
            )));
        }
        let val: Value = serde_json::from_str(&body).map_err(|e| {
            SecretError::Backend(format!("aws secretsmanager response is not JSON: {e}"))
        })?;
        if let Some(s) = val.get("SecretString").and_then(Value::as_str) {
            return Ok(Some(s.to_owned()));
        }
        if let Some(b64) = val.get("SecretBinary").and_then(Value::as_str) {
            let raw = BASE64.decode(b64).map_err(|e| {
                SecretError::Backend(format!("aws SecretBinary is not valid base64: {e}"))
            })?;
            let text = String::from_utf8(raw).map_err(|e| {
                SecretError::Backend(format!("aws SecretBinary is not valid UTF-8: {e}"))
            })?;
            return Ok(Some(text));
        }
        Ok(None)
    }
}

/// Extracts the `host[:port]` authority from an HTTP/HTTPS endpoint URL.
fn extract_host(endpoint: &str) -> Result<String, SecretError> {
    let rest = endpoint
        .strip_prefix("https://")
        .or_else(|| endpoint.strip_prefix("http://"))
        .ok_or_else(|| {
            SecretError::Backend(format!(
                "aws endpoint `{endpoint}` must start with http:// or https://"
            ))
        })?;
    let host = rest.split('/').next().unwrap_or_default();
    if host.is_empty() {
        return Err(SecretError::Backend(format!(
            "aws endpoint `{endpoint}` has no host"
        )));
    }
    Ok(host.to_owned())
}

/// Computes `HMAC-SHA256(key, data)`.
fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key size");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

/// Computes lowercase hex `SHA-256(data)`.
fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

/// Computes the `Authorization` header value for AWS Signature Version 4.
fn sign_v4(
    cfg: &AwsConfig,
    host: &str,
    amz_date: &str,
    date_stamp: &str,
    content_type: &str,
    target: &str,
    payload: &str,
) -> String {
    let service = "secretsmanager";
    let payload_hash = sha256_hex(payload.as_bytes());
    let (canonical_headers, signed_headers) = match &cfg.session_token {
        Some(tok) => (
            format!(
                "content-type:{content_type}\nhost:{host}\nx-amz-date:{amz_date}\nx-amz-security-token:{tok}\nx-amz-target:{target}\n"
            ),
            "content-type;host;x-amz-date;x-amz-security-token;x-amz-target",
        ),
        None => (
            format!(
                "content-type:{content_type}\nhost:{host}\nx-amz-date:{amz_date}\nx-amz-target:{target}\n"
            ),
            "content-type;host;x-amz-date;x-amz-target",
        ),
    };
    let canonical_request =
        format!("POST\n/\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}");
    let credential_scope = format!("{date_stamp}/{}/{service}/aws4_request", cfg.region);
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );
    let k_date = hmac_sha256(
        format!("AWS4{}", cfg.secret_access_key).as_bytes(),
        date_stamp.as_bytes(),
    );
    let k_region = hmac_sha256(&k_date, cfg.region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));
    format!(
        "AWS4-HMAC-SHA256 Credential={}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}",
        cfg.access_key_id
    )
}
