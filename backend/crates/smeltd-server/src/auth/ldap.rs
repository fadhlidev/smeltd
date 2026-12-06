//! LDAP and Active Directory authentication provider built on `ldap3`
//! (pure-Rust async Tokio + `rustls-ring`, zero OpenSSL dependencies).
//!
//! Authenticates users via search-and-bind, fetches group memberships (both
//! `groupOfNames`/`groupOfUniqueNames` searches and AD `memberOf` attributes),
//! and escapes all filter inputs per RFC 4515 to prevent LDAP injection.

use std::fmt;
use std::time::Duration;

use ldap3::{LdapConnAsync, LdapConnSettings, Scope, SearchEntry};

use super::oidc::{ExternalIdentity, env_csv, env_opt, map_groups_to_role};

/// Configuration for [`LdapProvider`]. `Debug` redacts `bind_password`.
#[derive(Clone)]
pub struct LdapConfig {
    /// LDAP server URL (`ldap://host:389` or `ldaps://host:636`).
    pub url: String,
    /// Optional service account DN used to search for the user's DN.
    pub bind_dn: Option<String>,
    /// Password for `bind_dn`.
    pub bind_password: Option<String>,
    /// Base DN for user and group searches (e.g. `dc=example,dc=com`).
    pub base_dn: String,
    /// Filter template locating the user entry (`{username}` is RFC 4515-escaped).
    pub user_filter: String,
    /// Optional filter template locating groups (`{dn}` and `{username}` are escaped).
    pub group_filter: Option<String>,
    /// Group entry attribute containing the group name (default `"cn"`).
    pub group_attr: String,
    /// Groups mapped to [`super::Role::Admin`].
    pub admin_groups: Vec<String>,
    /// Groups mapped to [`super::Role::Editor`].
    pub editor_groups: Vec<String>,
    /// Upgrade plain `ldap://` connections with StartTLS.
    pub starttls: bool,
}

impl fmt::Debug for LdapConfig {
    /// Masks `bind_password`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LdapConfig")
            .field("url", &self.url)
            .field("bind_dn", &self.bind_dn)
            .field("bind_password", &self.bind_password.as_ref().map(|_| "***"))
            .field("base_dn", &self.base_dn)
            .field("user_filter", &self.user_filter)
            .field("group_filter", &self.group_filter)
            .field("group_attr", &self.group_attr)
            .field("admin_groups", &self.admin_groups)
            .field("editor_groups", &self.editor_groups)
            .field("starttls", &self.starttls)
            .finish()
    }
}

impl LdapConfig {
    /// Reads LDAP configuration from `SMELTD_LDAP_*` environment variables,
    /// returning `None` when `SMELTD_LDAP_URL` or `SMELTD_LDAP_BASE_DN` is unset.
    pub fn from_env() -> Option<Self> {
        let url = env_opt("SMELTD_LDAP_URL")?;
        let base_dn = env_opt("SMELTD_LDAP_BASE_DN")?;
        Some(Self {
            url,
            bind_dn: env_opt("SMELTD_LDAP_BIND_DN"),
            bind_password: env_opt("SMELTD_LDAP_BIND_PASSWORD"),
            base_dn,
            user_filter: env_opt("SMELTD_LDAP_USER_FILTER")
                .unwrap_or_else(|| "(uid={username})".to_owned()),
            group_filter: Some(env_opt("SMELTD_LDAP_GROUP_FILTER").unwrap_or_else(|| {
                "(|(&(objectClass=groupOfNames)(member={dn}))(&(objectClass=groupOfUniqueNames)(uniqueMember={dn})))".to_owned()
            })),
            group_attr: env_opt("SMELTD_LDAP_GROUP_ATTR").unwrap_or_else(|| "cn".to_owned()),
            admin_groups: env_csv("SMELTD_LDAP_ADMIN_GROUPS"),
            editor_groups: env_csv("SMELTD_LDAP_EDITOR_GROUPS"),
            starttls: env_opt("SMELTD_LDAP_STARTTLS")
                .is_some_and(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes")),
        })
    }
}

/// LDAP / Active Directory authenticator.
#[derive(Debug)]
pub struct LdapProvider {
    /// Provider settings.
    config: LdapConfig,
}

impl LdapProvider {
    /// Creates a new [`LdapProvider`] from `config`.
    pub fn new(config: LdapConfig) -> Self {
        Self { config }
    }

    /// Authenticates `username` + `password` against the configured directory.
    ///
    /// Returns `Ok(None)` when credentials are empty, the user does not exist,
    /// or the user bind is rejected.
    ///
    /// # Errors
    /// Connection, TLS, or directory search failure.
    pub async fn authenticate(
        &self,
        username: &str,
        password: &str,
    ) -> Result<Option<ExternalIdentity>, String> {
        // Never allow empty password (many LDAP servers treat empty bind as anonymous).
        if username.trim().is_empty() || password.is_empty() {
            return Ok(None);
        }
        let mut ldap = self.connect().await?;
        if let Some(bind_dn) = &self.config.bind_dn {
            let bind_pw = self.config.bind_password.as_deref().unwrap_or("");
            ldap.simple_bind(bind_dn, bind_pw)
                .await
                .map_err(|e| format!("LDAP service bind failed: {e}"))?
                .success()
                .map_err(|e| format!("LDAP service bind rejected: {e}"))?;
        }

        let escaped_user = escape_filter(username);
        let filter = self.config.user_filter.replace("{username}", &escaped_user);
        let (entries, _res) = ldap
            .search(
                &self.config.base_dn,
                Scope::Subtree,
                &filter,
                vec!["dn", "memberOf"],
            )
            .await
            .map_err(|e| format!("LDAP user search failed: {e}"))?
            .success()
            .map_err(|e| format!("LDAP user search error: {e}"))?;

        let Some(first) = entries.into_iter().next() else {
            let _ = ldap.unbind().await;
            return Ok(None);
        };
        let entry = SearchEntry::construct(first);
        let user_dn = entry.dn.clone();
        let mut groups: Vec<String> = entry
            .attrs
            .get("memberOf")
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .map(|dn| extract_cn(&dn))
            .collect();

        // Fetch group entries referencing this user DN.
        if let Some(gf) = &self.config.group_filter {
            let escaped_dn = escape_filter(&user_dn);
            let g_filter = gf
                .replace("{dn}", &escaped_dn)
                .replace("{username}", &escaped_user);
            if let Ok(search_res) = ldap
                .search(
                    &self.config.base_dn,
                    Scope::Subtree,
                    &g_filter,
                    vec![self.config.group_attr.as_str()],
                )
                .await
                && let Ok((g_entries, _)) = search_res.success()
            {
                for raw in g_entries {
                    let ge = SearchEntry::construct(raw);
                    if let Some(vals) = ge.attrs.get(&self.config.group_attr) {
                        for v in vals {
                            if !groups.contains(v) {
                                groups.push(v.clone());
                            }
                        }
                    }
                }
            }
        }
        let _ = ldap.unbind().await;

        // Verify the user's password via a dedicated user bind.
        let mut user_conn = self.connect().await?;
        let bind_res = user_conn
            .simple_bind(&user_dn, password)
            .await
            .map_err(|e| format!("LDAP user bind failed: {e}"))?;
        let _ = user_conn.unbind().await;
        if bind_res.rc != 0 {
            return Ok(None);
        }

        let role = map_groups_to_role(
            &groups,
            &self.config.admin_groups,
            &self.config.editor_groups,
        );
        Ok(Some(ExternalIdentity {
            user: username.to_owned(),
            role,
            groups,
        }))
    }

    /// Opens an async LDAP connection with timeout and optional StartTLS.
    async fn connect(&self) -> Result<ldap3::Ldap, String> {
        let settings = LdapConnSettings::new()
            .set_conn_timeout(Duration::from_secs(10))
            .set_starttls(self.config.starttls);
        let (conn, ldap) = LdapConnAsync::with_settings(settings, &self.config.url)
            .await
            .map_err(|e| format!("LDAP connect failed: {e}"))?;
        ldap3::drive!(conn);
        Ok(ldap)
    }
}

/// Escapes special characters in an LDAP search filter value per RFC 4515.
pub fn escape_filter(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '\\' => out.push_str("\\5c"),
            '*' => out.push_str("\\2a"),
            '(' => out.push_str("\\28"),
            ')' => out.push_str("\\29"),
            '\0' => out.push_str("\\00"),
            c => out.push(c),
        }
    }
    out
}

/// Extracts the leading `CN=...` RDN value from a distinguished name, or returns
/// the full DN if no `CN=` prefix is present.
fn extract_cn(dn: &str) -> String {
    let first = dn.split(',').next().unwrap_or(dn).trim();
    first
        .strip_prefix("cn=")
        .or_else(|| first.strip_prefix("CN="))
        .unwrap_or(dn)
        .to_owned()
}
