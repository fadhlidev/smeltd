//! OpenID Connect (OIDC) SSO provider supporting Keycloak, Microsoft Entra ID
//! (Azure AD), Google, Dex, and any standards-compliant OIDC IdP.
//!
//! Uses OIDC Discovery (`/.well-known/openid-configuration`), PKCE (S256),
//! `state` & `nonce` anti-CSRF/replay checks, and JWKS signature verification
//! via `jsonwebtoken`.

use std::collections::HashMap;
use std::fmt;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest as _, Sha256};

use super::Role;
use super::accounts::new_secret;

/// How long an in-flight OIDC authorization state/PKCE entry stays valid.
const STATE_TTL: Duration = Duration::from_secs(10 * 60);

/// Authenticated identity returned by an external IdP (OIDC or LDAP).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalIdentity {
    /// Username mapped from claims or directory entry.
    pub user: String,
    /// Mapped Smeltd role.
    pub role: Role,
    /// Group names for granular RBAC rules.
    pub groups: Vec<String>,
}

/// Configuration for [`OidcProvider`]. `Debug` redacts `client_secret`.
#[derive(Clone)]
pub struct OidcConfig {
    /// Display name shown on the login screen (default `"SSO"`).
    pub name: String,
    /// OIDC Issuer URL (e.g. `https://accounts.google.com` or Keycloak realm URL).
    pub issuer: String,
    /// OAuth2 client ID.
    pub client_id: String,
    /// Optional OAuth2 client secret (omit for public PKCE clients).
    pub client_secret: Option<String>,
    /// Callback URL registered with the IdP (e.g. `https://smeltd.example.com/api/v1/auth/oidc/callback`).
    pub redirect_url: String,
    /// Requested scopes (default `["openid", "profile", "email"]`).
    pub scopes: Vec<String>,
    /// ID token claim holding the username (default `"preferred_username"`).
    pub username_claim: String,
    /// ID token claim holding group names (default `"groups"`).
    pub groups_claim: String,
    /// Groups mapped to [`Role::Admin`].
    pub admin_groups: Vec<String>,
    /// Groups mapped to [`Role::Editor`].
    pub editor_groups: Vec<String>,
}

impl fmt::Debug for OidcConfig {
    /// Masks `client_secret`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OidcConfig")
            .field("name", &self.name)
            .field("issuer", &self.issuer)
            .field("client_id", &self.client_id)
            .field("client_secret", &self.client_secret.as_ref().map(|_| "***"))
            .field("redirect_url", &self.redirect_url)
            .field("scopes", &self.scopes)
            .field("username_claim", &self.username_claim)
            .field("groups_claim", &self.groups_claim)
            .field("admin_groups", &self.admin_groups)
            .field("editor_groups", &self.editor_groups)
            .finish()
    }
}

impl OidcConfig {
    /// Reads OIDC configuration from `SMELTD_OIDC_*` environment variables,
    /// returning `None` when `SMELTD_OIDC_ISSUER` is unset.
    pub fn from_env() -> Option<Self> {
        let issuer = env_opt("SMELTD_OIDC_ISSUER")?;
        let client_id = env_opt("SMELTD_OIDC_CLIENT_ID")?;
        let redirect_url = env_opt("SMELTD_OIDC_REDIRECT_URL")?;
        Some(Self {
            name: env_opt("SMELTD_OIDC_NAME").unwrap_or_else(|| "SSO".to_owned()),
            issuer: issuer.trim_end_matches('/').to_owned(),
            client_id,
            client_secret: env_opt("SMELTD_OIDC_CLIENT_SECRET"),
            redirect_url,
            scopes: env_opt("SMELTD_OIDC_SCOPES")
                .map(|s| s.split_whitespace().map(str::to_owned).collect())
                .unwrap_or_else(|| vec!["openid".into(), "profile".into(), "email".into()]),
            username_claim: env_opt("SMELTD_OIDC_USERNAME_CLAIM")
                .unwrap_or_else(|| "preferred_username".to_owned()),
            groups_claim: env_opt("SMELTD_OIDC_GROUPS_CLAIM")
                .unwrap_or_else(|| "groups".to_owned()),
            admin_groups: env_csv("SMELTD_OIDC_ADMIN_GROUPS"),
            editor_groups: env_csv("SMELTD_OIDC_EDITOR_GROUPS"),
        })
    }
}

/// Subset of the OIDC Discovery document (`/.well-known/openid-configuration`).
#[derive(Debug, Clone, Deserialize)]
struct DiscoveryDoc {
    /// Issuer identifier.
    issuer: String,
    /// Authorization endpoint URL.
    authorization_endpoint: String,
    /// Token endpoint URL.
    token_endpoint: String,
    /// JWKS endpoint URL.
    jwks_uri: String,
}

/// Pending authorization flow state keyed by `state`.
#[derive(Debug, Clone)]
struct PendingFlow {
    /// PKCE code verifier sent during token exchange.
    code_verifier: String,
    /// Expected `nonce` claim inside the ID token.
    nonce: String,
    /// Expiry instant.
    expires: Instant,
}

/// OIDC relying party handling discovery, PKCE start, and callback verification.
pub struct OidcProvider {
    /// Provider configuration.
    config: OidcConfig,
    /// Reusable async HTTP client.
    http: reqwest::Client,
    /// Cached discovery document.
    discovery: tokio::sync::Mutex<Option<DiscoveryDoc>>,
    /// In-flight PKCE flows keyed by `state`.
    pending: Mutex<HashMap<String, PendingFlow>>,
}

impl fmt::Debug for OidcProvider {
    /// Redacts secrets via [`OidcConfig`].
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OidcProvider")
            .field("config", &self.config)
            .finish()
    }
}

impl OidcProvider {
    /// Creates a new [`OidcProvider`] from `config`.
    pub fn new(config: OidcConfig) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            config,
            http,
            discovery: tokio::sync::Mutex::new(None),
            pending: Mutex::new(HashMap::new()),
        }
    }

    /// Display name for the login UI.
    pub fn display_name(&self) -> &str {
        &self.config.name
    }

    /// Loads or returns the cached OIDC discovery document.
    async fn discover(&self) -> Result<DiscoveryDoc, String> {
        let mut guard = self.discovery.lock().await;
        if let Some(doc) = guard.as_ref() {
            return Ok(doc.clone());
        }
        let url = format!("{}/.well-known/openid-configuration", self.config.issuer);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| format!("OIDC discovery request failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!(
                "OIDC discovery at {url} returned HTTP {}",
                resp.status().as_u16()
            ));
        }
        let doc: DiscoveryDoc = resp
            .json()
            .await
            .map_err(|e| format!("OIDC discovery document is invalid JSON: {e}"))?;
        *guard = Some(doc.clone());
        Ok(doc)
    }

    /// Starts an Authorization Code + PKCE flow and returns the IdP redirect URL.
    ///
    /// # Errors
    /// Discovery fails or system randomness is unavailable.
    pub async fn start_login(&self) -> Result<String, String> {
        let doc = self.discover().await?;
        let state = new_secret("st_").map_err(|e| e.to_string())?;
        let nonce = new_secret("nc_").map_err(|e| e.to_string())?;
        let code_verifier = new_secret("pkce_").map_err(|e| e.to_string())?;
        let code_challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(code_verifier.as_bytes()));

        {
            let now = Instant::now();
            let mut map = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            map.retain(|_, v| v.expires > now);
            map.insert(
                state.clone(),
                PendingFlow {
                    code_verifier,
                    nonce: nonce.clone(),
                    expires: now + STATE_TTL,
                },
            );
        }

        let scope = self.config.scopes.join(" ");
        let mut url = reqwest::Url::parse(&doc.authorization_endpoint)
            .map_err(|e| format!("invalid OIDC authorization_endpoint: {e}"))?;
        url.query_pairs_mut()
            .append_pair("response_type", "code")
            .append_pair("client_id", &self.config.client_id)
            .append_pair("redirect_uri", &self.config.redirect_url)
            .append_pair("scope", &scope)
            .append_pair("state", &state)
            .append_pair("nonce", &nonce)
            .append_pair("code_challenge", &code_challenge)
            .append_pair("code_challenge_method", "S256");
        Ok(url.into())
    }

    /// Completes the OIDC callback: validates `state`, exchanges `code`,
    /// verifies the ID token against the IdP's JWKS, and returns the mapped
    /// [`ExternalIdentity`].
    ///
    /// # Errors
    /// Invalid/expired state, token exchange failure, or ID token verification failure.
    pub async fn finish_login(&self, code: &str, state: &str) -> Result<ExternalIdentity, String> {
        let flow = {
            let mut map = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            map.remove(state)
        }
        .filter(|f| f.expires > Instant::now())
        .ok_or_else(|| "Invalid or expired OIDC state parameter.".to_owned())?;

        let doc = self.discover().await?;
        let mut form: Vec<(&str, String)> = vec![
            ("grant_type", "authorization_code".to_owned()),
            ("code", code.to_owned()),
            ("redirect_uri", self.config.redirect_url.clone()),
            ("client_id", self.config.client_id.clone()),
            ("code_verifier", flow.code_verifier),
        ];
        if let Some(secret) = &self.config.client_secret {
            form.push(("client_secret", secret.clone()));
        }

        let resp = self
            .http
            .post(&doc.token_endpoint)
            .form(&form)
            .send()
            .await
            .map_err(|e| format!("OIDC token exchange failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!(
                "OIDC token endpoint returned HTTP {}",
                resp.status().as_u16()
            ));
        }
        let tok_json: Value = resp
            .json()
            .await
            .map_err(|e| format!("OIDC token response is not valid JSON: {e}"))?;
        let id_token = tok_json
            .get("id_token")
            .and_then(Value::as_str)
            .ok_or_else(|| "OIDC token response missing `id_token`.".to_owned())?;

        let claims = self.verify_id_token(&doc, id_token, &flow.nonce).await?;

        let user = claims
            .get(&self.config.username_claim)
            .and_then(Value::as_str)
            .or_else(|| claims.get("email").and_then(Value::as_str))
            .or_else(|| claims.get("sub").and_then(Value::as_str))
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| "OIDC ID token has no usable username or subject claim.".to_owned())?
            .to_owned();

        let groups = extract_groups(&claims, &self.config.groups_claim);
        let role = map_groups_to_role(
            &groups,
            &self.config.admin_groups,
            &self.config.editor_groups,
        );
        Ok(ExternalIdentity { user, role, groups })
    }

    /// Fetches the IdP JWKS and verifies the JWT signature, `iss`, `aud`,
    /// `exp`, and `nonce`.
    async fn verify_id_token(
        &self,
        doc: &DiscoveryDoc,
        id_token: &str,
        expected_nonce: &str,
    ) -> Result<serde_json::Map<String, Value>, String> {
        let header =
            decode_header(id_token).map_err(|e| format!("OIDC ID token header is invalid: {e}"))?;
        let jwks: JwkSet = self
            .http
            .get(&doc.jwks_uri)
            .send()
            .await
            .map_err(|e| format!("OIDC JWKS request failed: {e}"))?
            .json()
            .await
            .map_err(|e| format!("OIDC JWKS response is invalid JSON: {e}"))?;

        let jwk = match &header.kid {
            Some(kid) => jwks
                .find(kid)
                .ok_or_else(|| format!("OIDC signing key `{kid}` not found in JWKS."))?,
            None => jwks
                .keys
                .first()
                .ok_or_else(|| "OIDC JWKS contains no keys.".to_owned())?,
        };
        let key =
            DecodingKey::from_jwk(jwk).map_err(|e| format!("OIDC JWK cannot be decoded: {e}"))?;

        let alg = match header.alg {
            Algorithm::RS256
            | Algorithm::RS384
            | Algorithm::RS512
            | Algorithm::ES256
            | Algorithm::ES384
            | Algorithm::PS256
            | Algorithm::PS384
            | Algorithm::PS512 => header.alg,
            other => {
                return Err(format!("Unsupported OIDC ID token algorithm: {other:?}"));
            }
        };
        let mut validation = Validation::new(alg);
        validation.set_audience(&[&self.config.client_id]);
        validation.set_issuer(&[&doc.issuer]);

        let data = decode::<serde_json::Map<String, Value>>(id_token, &key, &validation)
            .map_err(|e| format!("OIDC ID token verification failed: {e}"))?;

        if let Some(nonce) = data.claims.get("nonce").and_then(Value::as_str)
            && nonce != expected_nonce
        {
            return Err("OIDC ID token nonce mismatch.".to_owned());
        }
        Ok(data.claims)
    }
}

/// Extracts string group names from `claims[groups_claim]` (supports either a
/// JSON array of strings or a comma/space-delimited string).
fn extract_groups(claims: &serde_json::Map<String, Value>, claim_name: &str) -> Vec<String> {
    match claims.get(claim_name) {
        Some(Value::Array(arr)) => arr
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect(),
        Some(Value::String(s)) => s
            .split([',', ' '])
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_owned)
            .collect(),
        _ => Vec::new(),
    }
}

/// Maps external group memberships to the highest matching Smeltd [`Role`].
pub fn map_groups_to_role(
    groups: &[String],
    admin_groups: &[String],
    editor_groups: &[String],
) -> Role {
    if groups
        .iter()
        .any(|g| admin_groups.iter().any(|a| a.eq_ignore_ascii_case(g)))
    {
        return Role::Admin;
    }
    if groups
        .iter()
        .any(|g| editor_groups.iter().any(|e| e.eq_ignore_ascii_case(g)))
    {
        return Role::Editor;
    }
    Role::Viewer
}

/// Reads an optional non-empty env var.
pub(super) fn env_opt(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
}

/// Reads a comma-separated list of non-empty strings from an env var.
pub(super) fn env_csv(key: &str) -> Vec<String> {
    env_opt(key)
        .map(|v| {
            v.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}
