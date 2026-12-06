//! Granular Role-Based Access Control (RBAC): maps users, groups, and roles
//! to fine-grained permissions scoped by project, folder, and connection.
//!
//! When no policy rules are configured, Smeltd falls back to the built-in
//! three-role matrix (`viewer`, `editor`, `admin`). Explicit `deny` rules
//! always override `allow` rules.

use std::path::{Path, PathBuf};
use std::sync::Mutex;

use globset::Glob;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use super::{Caller, Role, Via};

/// Env var pointing at a YAML RBAC policy file.
pub const RBAC_FILE_ENV: &str = "SMELTD_RBAC_FILE";

/// Fine-grained action permissions enforced by the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Permission {
    /// Read project files, runs, schedules, connections, and catalog.
    Read,
    /// Create, modify, rename, or delete project files, environments, git commits.
    Edit,
    /// Start, cancel, or debug pipeline and workflow runs.
    Run,
    /// Create, modify, or delete cron schedules.
    Schedule,
    /// List stored secret names (`GET /api/v1/secrets`).
    ViewSecret,
    /// Create, update, or delete stored secrets (`PUT`/`DELETE /api/v1/secrets/{name}`).
    ManageSecret,
    /// Create, update, delete, test, or preview database connections.
    ManageConnection,
    /// Query and export the audit log.
    ViewAudit,
    /// Read and update RBAC policies.
    ManagePolicies,
    /// Full administrative access.
    Admin,
}

/// Whether a matching rule grants or denies access.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Effect {
    /// Grants the listed permissions within the rule's scopes.
    Allow,
    /// Denies the listed permissions within the rule's scopes (overrides `Allow`).
    Deny,
}

/// Who a [`PolicyRule`] applies to. A caller matches if any listed user,
/// group, or role matches (or if all three lists are empty, matching everyone).
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Subjects {
    /// Exact usernames (or `"*"`).
    #[serde(default)]
    pub users: Vec<String>,
    /// Exact group names from OIDC/LDAP claims (or `"*"`).
    #[serde(default)]
    pub groups: Vec<String>,
    /// Built-in roles (`viewer`, `editor`, `admin`).
    #[serde(default)]
    pub roles: Vec<Role>,
}

impl Subjects {
    /// Returns `true` when `caller` matches this subject selector.
    pub fn matches(&self, caller: &Caller) -> bool {
        if self.users.is_empty() && self.groups.is_empty() && self.roles.is_empty() {
            return true;
        }
        if self
            .users
            .iter()
            .any(|u| u == "*" || u.eq_ignore_ascii_case(&caller.user))
        {
            return true;
        }
        if self
            .groups
            .iter()
            .any(|g| g == "*" || caller.groups.iter().any(|cg| cg == g))
        {
            return true;
        }
        self.roles.contains(&caller.role)
    }
}

/// Optional glob scopes restricting where a rule applies. An empty list means
/// "any resource of this kind".
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ResourceScope {
    /// Glob patterns matching project or tenant names.
    #[serde(default)]
    pub projects: Vec<String>,
    /// Glob patterns matching project-relative file/folder paths (e.g. `finance/**`).
    #[serde(default)]
    pub folders: Vec<String>,
    /// Glob patterns matching connection names (e.g. `prod_*`).
    #[serde(default)]
    pub connections: Vec<String>,
}

/// Resource coordinates extracted from an incoming HTTP request.
#[derive(Debug, Default, Clone)]
pub struct AccessTarget<'a> {
    /// Project or tenant name, if known.
    pub project: Option<&'a str>,
    /// Project-relative file or folder path, if the request targets a file.
    pub folder: Option<&'a str>,
    /// Connection name, if the request targets a connection.
    pub connection: Option<&'a str>,
}

impl ResourceScope {
    /// Returns `true` when `target` falls within all configured scope lists.
    pub fn matches(&self, target: &AccessTarget<'_>) -> bool {
        if !self.projects.is_empty() {
            let Some(p) = target.project else {
                return false;
            };
            if !any_glob_matches(&self.projects, p) {
                return false;
            }
        }
        if !self.folders.is_empty() {
            let Some(f) = target.folder else {
                return false;
            };
            if !any_glob_matches(&self.folders, f.trim_start_matches('/')) {
                return false;
            }
        }
        if !self.connections.is_empty() {
            let Some(c) = target.connection else {
                return false;
            };
            if !any_glob_matches(&self.connections, c) {
                return false;
            }
        }
        true
    }
}

/// A single allow or deny RBAC rule.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct PolicyRule {
    /// Human-readable rule name.
    pub name: String,
    /// Whether matching grants or denies access.
    pub effect: Effect,
    /// Users, groups, or roles matched by this rule.
    #[serde(default)]
    pub subjects: Subjects,
    /// Permissions controlled by this rule.
    pub permissions: Vec<Permission>,
    /// Optional project, folder, and connection scopes.
    #[serde(default)]
    pub scopes: ResourceScope,
}

/// Full RBAC policy document (stored as YAML and served by `/api/v1/auth/policies`).
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct RbacPolicy {
    /// When `true`, only explicit `allow` rules grant access (default-deny for
    /// non-admins). When `false` (default), built-in role defaults still apply
    /// unless overridden by a `deny` rule or extended by an `allow` rule.
    #[serde(default)]
    pub strict: bool,
    /// Ordered list of allow/deny rules.
    #[serde(default)]
    pub rules: Vec<PolicyRule>,
}

impl RbacPolicy {
    /// Validates every glob pattern in the policy.
    ///
    /// # Errors
    /// A rule has an empty name, no permissions, or an invalid glob pattern.
    pub fn validate(&self) -> Result<(), String> {
        for rule in &self.rules {
            if rule.name.trim().is_empty() {
                return Err("RBAC rule name must not be empty.".into());
            }
            if rule.permissions.is_empty() {
                return Err(format!(
                    "RBAC rule \"{}\" must list at least one permission.",
                    rule.name
                ));
            }
            for pat in rule
                .scopes
                .projects
                .iter()
                .chain(&rule.scopes.folders)
                .chain(&rule.scopes.connections)
            {
                Glob::new(pat).map_err(|e| {
                    format!(
                        "RBAC rule \"{}\" has invalid glob \"{pat}\": {e}",
                        rule.name
                    )
                })?;
            }
        }
        Ok(())
    }

    /// Evaluates whether `caller` is permitted to perform `permission` on `target`.
    pub fn authorize(
        &self,
        caller: &Caller,
        permission: Permission,
        target: &AccessTarget<'_>,
    ) -> bool {
        if caller.via == Via::Open {
            return true;
        }
        let mut allowed_by_rule = false;
        for rule in &self.rules {
            if !rule.subjects.matches(caller) {
                continue;
            }
            let perm_hit = rule.permissions.contains(&permission)
                || rule.permissions.contains(&Permission::Admin);
            if !perm_hit {
                continue;
            }
            if !rule.scopes.matches(target) {
                continue;
            }
            match rule.effect {
                Effect::Deny => return false,
                Effect::Allow => allowed_by_rule = true,
            }
        }
        if allowed_by_rule || caller.role == Role::Admin {
            return true;
        }
        if self.strict {
            return false;
        }
        builtin_role_allows(caller.role, permission)
    }
}

/// Built-in three-role matrix preserved for backwards compatibility.
pub const fn builtin_role_allows(role: Role, permission: Permission) -> bool {
    match role {
        Role::Admin => true,
        Role::Editor => matches!(
            permission,
            Permission::Read
                | Permission::Edit
                | Permission::Run
                | Permission::Schedule
                | Permission::ViewSecret
                | Permission::ManageConnection
        ),
        Role::Viewer => matches!(permission, Permission::Read | Permission::ViewSecret),
    }
}

/// Thread-safe holder for the active [`RbacPolicy`], optionally backed by a
/// YAML file on disk.
#[derive(Debug)]
pub struct RbacStore {
    /// Optional YAML file path for persistence.
    path: Option<PathBuf>,
    /// Active policy in memory.
    policy: Mutex<RbacPolicy>,
}

impl Default for RbacStore {
    /// Empty default policy with no backing file.
    fn default() -> Self {
        Self {
            path: None,
            policy: Mutex::new(RbacPolicy::default()),
        }
    }
}

impl RbacStore {
    /// Creates an in-memory store pre-loaded with `policy`.
    pub fn in_memory(policy: RbacPolicy) -> Self {
        Self {
            path: None,
            policy: Mutex::new(policy),
        }
    }

    /// Loads the policy from `SMELTD_RBAC_FILE` if set; missing files start empty.
    pub fn from_env() -> Self {
        let path = std::env::var(RBAC_FILE_ENV)
            .ok()
            .filter(|v| !v.trim().is_empty())
            .map(PathBuf::from);
        match path {
            Some(p) => Self::open(p),
            None => Self::default(),
        }
    }

    /// Opens or initializes a YAML policy store at `path`.
    pub fn open(path: PathBuf) -> Self {
        let policy = match std::fs::read_to_string(&path) {
            Ok(text) => serde_saphyr::from_str::<RbacPolicy>(&text).unwrap_or_else(|e| {
                tracing::warn!(path = %path.display(), error = %e, "invalid RBAC policy file; using defaults");
                RbacPolicy::default()
            }),
            Err(_) => RbacPolicy::default(),
        };
        Self {
            path: Some(path),
            policy: Mutex::new(policy),
        }
    }

    /// Returns a snapshot of the active policy.
    pub fn get(&self) -> RbacPolicy {
        self.policy
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Validates, stores, and (when backed by a file) persists `policy`.
    ///
    /// # Errors
    /// Invalid policy or file write failure.
    pub fn set(&self, policy: RbacPolicy) -> Result<(), String> {
        policy.validate()?;
        if let Some(p) = &self.path {
            write_yaml(p, &policy)?;
        }
        *self.policy.lock().unwrap_or_else(|e| e.into_inner()) = policy;
        Ok(())
    }

    /// Evaluates whether `caller` may perform `permission` on `target`.
    pub fn authorize(
        &self,
        caller: &Caller,
        permission: Permission,
        target: &AccessTarget<'_>,
    ) -> bool {
        self.policy
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .authorize(caller, permission, target)
    }
}

/// Writes `policy` as YAML to `path`, creating parent folders as needed.
fn write_yaml(path: &Path, policy: &RbacPolicy) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("Could not create RBAC policy folder: {e}"))?;
    }
    let yaml = serde_saphyr::to_string(policy)
        .map_err(|e| format!("Could not serialize RBAC policy: {e}"))?;
    std::fs::write(path, yaml).map_err(|e| format!("Could not write RBAC policy: {e}"))
}

/// Returns `true` if any glob in `patterns` matches `value`.
fn any_glob_matches(patterns: &[String], value: &str) -> bool {
    patterns.iter().any(|pat| {
        Glob::new(pat)
            .map(|g| g.compile_matcher().is_match(value))
            .unwrap_or(false)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Helper building a [`Caller`] with optional groups.
    fn caller(user: &str, role: Role, groups: &[&str]) -> Caller {
        Caller {
            user: user.to_owned(),
            role,
            via: Via::Session,
            groups: groups.iter().map(|s| (*s).to_owned()).collect(),
        }
    }

    /// Default empty policy matches the built-in 3-role matrix.
    #[test]
    fn default_policy_matches_builtin_roles() {
        let p = RbacPolicy::default();
        let v = caller("v", Role::Viewer, &[]);
        let e = caller("e", Role::Editor, &[]);
        let a = caller("a", Role::Admin, &[]);
        let t = AccessTarget::default();

        assert!(p.authorize(&v, Permission::Read, &t));
        assert!(!p.authorize(&v, Permission::Edit, &t));
        assert!(!p.authorize(&v, Permission::Run, &t));
        assert!(p.authorize(&e, Permission::Run, &t));
        assert!(p.authorize(&e, Permission::Schedule, &t));
        assert!(!p.authorize(&e, Permission::ManageSecret, &t));
        assert!(p.authorize(&a, Permission::ManageSecret, &t));
        assert!(p.authorize(&a, Permission::ViewAudit, &t));
    }

    /// Group allow + folder/connection scope + explicit deny precedence.
    #[test]
    fn scoped_group_allow_and_explicit_deny() {
        let policy = RbacPolicy {
            strict: false,
            rules: vec![
                PolicyRule {
                    name: "finance-viewers-can-run".into(),
                    effect: Effect::Allow,
                    subjects: Subjects {
                        groups: vec!["finance".into()],
                        ..Default::default()
                    },
                    permissions: vec![Permission::Run],
                    scopes: ResourceScope::default(),
                },
                PolicyRule {
                    name: "block-prod-folder-edits".into(),
                    effect: Effect::Deny,
                    subjects: Subjects {
                        roles: vec![Role::Editor],
                        ..Default::default()
                    },
                    permissions: vec![Permission::Edit],
                    scopes: ResourceScope {
                        folders: vec!["prod/**".into()],
                        ..Default::default()
                    },
                },
                PolicyRule {
                    name: "block-prod-conn".into(),
                    effect: Effect::Deny,
                    subjects: Subjects {
                        users: vec!["bob".into()],
                        ..Default::default()
                    },
                    permissions: vec![Permission::ManageConnection],
                    scopes: ResourceScope {
                        connections: vec!["prod_*".into()],
                        ..Default::default()
                    },
                },
            ],
        };
        policy.validate().expect("valid");

        // Viewer in group `finance` can run pipelines.
        let alice = caller("alice", Role::Viewer, &["finance"]);
        assert!(policy.authorize(&alice, Permission::Run, &AccessTarget::default()));

        // Editor `bob` can edit `staging/a.yaml` but NOT `prod/a.yaml`.
        let bob = caller("bob", Role::Editor, &[]);
        assert!(policy.authorize(
            &bob,
            Permission::Edit,
            &AccessTarget {
                folder: Some("staging/a.yaml"),
                ..Default::default()
            }
        ));
        assert!(!policy.authorize(
            &bob,
            Permission::Edit,
            &AccessTarget {
                folder: Some("prod/a.yaml"),
                ..Default::default()
            }
        ));

        // Editor `bob` can manage `dev_db` but NOT `prod_dwh`.
        assert!(policy.authorize(
            &bob,
            Permission::ManageConnection,
            &AccessTarget {
                connection: Some("dev_db"),
                ..Default::default()
            }
        ));
        assert!(!policy.authorize(
            &bob,
            Permission::ManageConnection,
            &AccessTarget {
                connection: Some("prod_dwh"),
                ..Default::default()
            }
        ));
    }

    /// Strict mode denies non-admins unless an Allow rule matches.
    #[test]
    fn strict_mode_default_deny() {
        let policy = RbacPolicy {
            strict: true,
            rules: vec![PolicyRule {
                name: "only-run".into(),
                effect: Effect::Allow,
                subjects: Subjects {
                    users: vec!["runner".into()],
                    ..Default::default()
                },
                permissions: vec![Permission::Run],
                scopes: ResourceScope::default(),
            }],
        };
        let r = caller("runner", Role::Editor, &[]);
        assert!(policy.authorize(&r, Permission::Run, &AccessTarget::default()));
        assert!(!policy.authorize(&r, Permission::Edit, &AccessTarget::default()));
    }

    /// HTTP E2E test: Admin updates `/api/v1/auth/policies` to block Editor
    /// writes under `prod/**` and deny `view_secret` for Viewer; enforced live.
    #[tokio::test]
    async fn rbac_policy_api_and_live_guard_enforcement() {
        use std::sync::Arc;

        use axum::body::Body;
        use axum::http::{Method, Request, StatusCode, header};
        use http_body_util::BodyExt as _;
        use serde_json::{Value, json};
        use tower::ServiceExt as _;

        use crate::auth::{Accounts, Auth};
        use crate::test_util::temp_dir;

        async fn send(
            app: &axum::Router,
            method: Method,
            uri: &str,
            token: Option<&str>,
            body: Option<String>,
        ) -> (StatusCode, String) {
            let mut b = Request::builder().method(method).uri(uri);
            if let Some(tok) = token {
                b = b.header(header::AUTHORIZATION, format!("Bearer {tok}"));
            }
            if body.is_some() {
                b = b.header(header::CONTENT_TYPE, "application/json");
            }
            let req = b
                .body(Body::from(body.unwrap_or_default()))
                .expect("request");
            let resp = app.clone().oneshot(req).await.expect("oneshot");
            let st = resp.status();
            let bytes = resp.into_body().collect().await.expect("body").to_bytes();
            (st, String::from_utf8_lossy(&bytes).into_owned())
        }

        let dir = temp_dir("rbac-api");
        let users_file = dir.join("users.json");
        let mut acc = Accounts::default();
        acc.add_user("admin", "admin-pass-123", Role::Admin)
            .expect("admin");
        acc.add_user("ed", "editor-pass-123", Role::Editor)
            .expect("editor");
        acc.add_user("vw", "viewer-pass-123", Role::Viewer)
            .expect("viewer");
        acc.save(&users_file).expect("save");

        let proj_dir = dir.join("proj");
        std::fs::create_dir_all(&proj_dir).expect("mkdir");
        let project = Arc::new(crate::Project::open(&proj_dir).expect("project"));
        let files = Arc::new(crate::files::Files::open(&project.dir).expect("files"));
        let rbac = Arc::new(RbacStore::open(dir.join("rbac.yaml")));
        let auth = Arc::new(Auth::new(users_file).with_rbac(rbac));
        let app = crate::router(
            smeltd_engine::secrets::StoreLocation {
                file: dir.join("secrets.json"),
                key_file: dir.join("master.key"),
                key: None,
            },
            project,
            files,
            "git".into(),
            Arc::default(),
            auth,
            crate::import::ImportLimits::default(),
        );

        let login = |u: &'static str, p: &'static str| {
            let app = app.clone();
            async move {
                let (st, b) = send(
                    &app,
                    Method::POST,
                    "/api/v1/auth/login",
                    None,
                    Some(json!({ "user": u, "password": p }).to_string()),
                )
                .await;
                assert_eq!(st, StatusCode::OK, "{b}");
                serde_json::from_str::<Value>(&b).expect("json")["token"]
                    .as_str()
                    .expect("tok")
                    .to_owned()
            }
        };
        let admin_tok = login("admin", "admin-pass-123").await;
        let editor_tok = login("ed", "editor-pass-123").await;
        let viewer_tok = login("vw", "viewer-pass-123").await;

        // Editor cannot update policies -> 403.
        let (st, _) = send(
            &app,
            Method::GET,
            "/api/v1/auth/policies",
            Some(&editor_tok),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::FORBIDDEN);

        // Admin installs granular rules.
        let policy = json!({
            "strict": false,
            "rules": [
                {
                    "name": "lock-prod-folder",
                    "effect": "deny",
                    "subjects": { "roles": ["editor"] },
                    "permissions": ["edit"],
                    "scopes": { "folders": ["prod/**"] }
                },
                {
                    "name": "hide-secrets-from-viewers",
                    "effect": "deny",
                    "subjects": { "roles": ["viewer"] },
                    "permissions": ["view_secret"],
                    "scopes": {}
                }
            ]
        });
        let (st, body) = send(
            &app,
            Method::PUT,
            "/api/v1/auth/policies",
            Some(&admin_tok),
            Some(policy.to_string()),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{body}");

        // Editor blocked from editing prod/x.pipeline.yaml -> 403!
        let (st, _) = send(
            &app,
            Method::PUT,
            "/api/v1/files/prod/x.pipeline.yaml",
            Some(&editor_tok),
            Some(crate::test_util::PIPELINE.to_owned()),
        )
        .await;
        assert_eq!(st, StatusCode::FORBIDDEN);

        // Editor STILL allowed to edit dev/x.pipeline.yaml -> 201!
        let (st, _) = send(
            &app,
            Method::PUT,
            "/api/v1/files/dev/x.pipeline.yaml",
            Some(&editor_tok),
            Some(crate::test_util::PIPELINE.to_owned()),
        )
        .await;
        assert!(st == StatusCode::CREATED || st == StatusCode::OK, "{st}");

        // Viewer blocked from GET /api/v1/secrets -> 403!
        let (st, _) = send(
            &app,
            Method::GET,
            "/api/v1/secrets",
            Some(&viewer_tok),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::FORBIDDEN);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
