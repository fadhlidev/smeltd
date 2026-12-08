//! HTTP API for Smeltd Studio and remote workers.
//!
//! Routes (one module per feature):
//! - [`auth`]: sign-in, API tokens and roles; guards every `/api/v1` route
//! - [`system`]: `GET /healthz` (liveness) and `GET /api/v1/version`
//! - [`metrics`]: `GET /metrics` (Prometheus) and `GET /readyz` (readiness)
//! - [`definitions`]: `POST /api/v1/validate` (body = YAML definition)
//! - [`runs`]: `POST /api/v1/runs` (starts a run of a project file or an unsaved definition)
//! - [`project`]: `GET /api/v1/project` (the project folder being served)
//! - [`files`]: `/api/v1/files`, `/history`, `/diff`, `/restore` (project files and revisions)
//! - [`git`]: status, branches, log, diff, commit, pull, push and switch under `/api/v1/git`
//! - [`import`]: `POST /api/v1/import/preview` and `/apply` (uploaded .ktr/.kjb files into definitions)
//! - [`openapi`]: `GET /api/v1/openapi.json` (this API, described) and `GET /api/docs`
//!
//! Errors from every route go through [`error::ApiError`].

pub mod ai;
pub mod alerts;
pub mod approvals;
pub mod audit;
pub mod auth;
pub mod bundles;
pub mod catalog;
pub mod cluster;
pub mod connections;
pub mod data_services;
pub mod definitions;
pub mod environments;
pub mod error;
pub mod files;
pub mod flight;
pub mod git;
pub mod import;
pub mod k8s;
pub mod lineage;
pub mod metrics;
pub mod names;
pub mod notifications;
pub mod openapi;
pub mod ops;
pub mod otel;
pub mod plugins;
pub mod project;
pub mod promotions;
pub mod quality;
pub mod runs;
pub mod schedules;
pub mod secrets;
pub mod shutdown;
pub mod storages;
pub mod system;
pub mod tenants;
pub mod triggers;
pub mod ui;
pub mod workers;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::Router;
use smeltd_engine::secrets::StoreLocation;
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;
use utoipa_axum::router::OpenApiRouter;

pub use error::ApiError;
pub use project::Project;

/// Runtime settings for [`serve`].
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// Socket address to listen on (env `SMELTD_BIND`).
    pub bind: SocketAddr,
    /// Secret store used by runs (env `SMELTD_SECRETS_FILE`,
    /// `SMELTD_MASTER_KEY`, `SMELTD_MASTER_KEY_FILE`).
    pub secrets: StoreLocation,
    /// Project folder served (env `SMELTD_PROJECT`): definitions, `env/`
    /// and `connections/` are read from it.
    pub project: PathBuf,
    /// Git binary for commit, pull, push and switch (env `SMELTD_GIT`).
    pub git: PathBuf,
    /// Which finished runs the project's run history keeps (env
    /// `SMELTD_RUNS_KEEP`, `SMELTD_RUNS_MAX_AGE_DAYS`).
    pub retention: runs::Retention,
    /// Runs going at once and waiting (env `SMELTD_MAX_RUNS`,
    /// `SMELTD_MAX_QUEUED_RUNS`).
    pub limits: runs::Limits,
    /// Starts the runs of `schedules/*.yaml` (env `SMELTD_SCHEDULER`; off
    /// for a server that only serves the API).
    pub scheduler: bool,
    /// Token workers must send to join (env `SMELTD_WORKER_TOKEN`); none:
    /// no worker may join.
    pub worker_token: Option<workers::WorkerToken>,
    /// Users file (env `SMELTD_USERS_FILE`); while it holds no user,
    /// sign-in is off.
    pub users: PathBuf,
    /// How much one import upload may hold (env `SMELTD_IMPORT_MAX_FILES`,
    /// `SMELTD_IMPORT_MAX_BYTES`).
    pub import: import::ImportLimits,
}

/// Builds the full application router. It is kept separate from [`serve`] so
/// tests can drive it in-process without opening a socket. Runs read
/// `${secret:NAME}` from the store at `secrets` and work in `project`;
/// `files` serves that project's files, `git_bin` runs git writes,
/// `runs` holds the runs it starts, `auth` says who may do what and
/// `import` bounds import uploads.
pub fn router(
    secrets: StoreLocation,
    project: Arc<Project>,
    files: Arc<files::Files>,
    git_bin: PathBuf,
    runs: Arc<runs::Runs>,
    auth: Arc<auth::Auth>,
    import: import::ImportLimits,
) -> Router {
    router_with_tenants(
        secrets,
        project,
        files,
        git_bin,
        runs,
        auth,
        import,
        Arc::new(tenants::TenantManager::from_env()),
    )
}

/// Like [`router`] with an explicit [`tenants::TenantManager`].
#[allow(clippy::too_many_arguments)]
pub fn router_with_tenants(
    secrets: StoreLocation,
    project: Arc<Project>,
    files: Arc<files::Files>,
    git_bin: PathBuf,
    runs: Arc<runs::Runs>,
    auth: Arc<auth::Auth>,
    import: import::ImportLimits,
    tenants: Arc<tenants::TenantManager>,
) -> Router {
    let approvals = Arc::new(approvals::ApprovalStore::for_project(&project.dir));
    router_with_options(
        secrets, project, files, git_bin, runs, auth, import, tenants, approvals,
    )
}

/// Like [`router`] with explicit [`tenants::TenantManager`] and
/// [`approvals::ApprovalStore`] overrides (used by tests and custom setups).
#[allow(clippy::too_many_arguments)]
pub fn router_with_options(
    secrets: StoreLocation,
    project: Arc<Project>,
    files: Arc<files::Files>,
    git_bin: PathBuf,
    runs: Arc<runs::Runs>,
    auth: Arc<auth::Auth>,
    import: import::ImportLimits,
    tenants: Arc<tenants::TenantManager>,
    approvals: Arc<approvals::ApprovalStore>,
) -> Router {
    let git = git::GitState {
        dir: project.dir.clone(),
        bin: git_bin,
        files: Arc::clone(&files),
    };
    let ops = metrics::routes(Arc::clone(&runs), project.dir.clone());
    let audit_log = Arc::new(audit::AuditLog::for_project(&project.dir));
    let guard = axum::middleware::from_fn_with_state(Arc::clone(&auth), auth::guard);
    let audit_layer =
        axum::middleware::from_fn_with_state(Arc::clone(&audit_log), audit::middleware);
    let (app, doc) = api(
        secrets,
        project,
        files,
        git,
        runs,
        auth,
        import,
        audit_log,
        tenants,
        Arc::clone(&approvals),
    )
    .split_for_parts();
    Router::new()
        .merge(system::root_routes())
        .merge(ops)
        .merge(
            app.layer(axum::Extension(approvals))
                .route_layer(guard)
                .route_layer(audit_layer),
        )
        .merge(openapi::routes(doc))
        .fallback(ui::serve_spa)
        // Studio is same-origin in single-binary mode and uses a dev rewrite in
        // `next dev`; CORS stays permissive for external API clients.
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http())
}

/// Every `/api/v1` route together with its description.
#[allow(clippy::too_many_arguments)]
fn api(
    secrets: StoreLocation,
    project: Arc<Project>,
    files: Arc<files::Files>,
    git: git::GitState,
    runs: Arc<runs::Runs>,
    auth: Arc<auth::Auth>,
    import: import::ImportLimits,
    audit_log: Arc<audit::AuditLog>,
    tenants: Arc<tenants::TenantManager>,
    approvals: Arc<approvals::ApprovalStore>,
) -> OpenApiRouter {
    let promo_store = Arc::new(promotions::PromotionStore::new(&project.dir));
    let alert_store = Arc::new(alerts::AlertStore::for_project(&project.dir));
    runs.on_finish(alert_store.hook());
    let approval_state = approvals::ApprovalState {
        store: approvals,
        promotions: Arc::clone(&promo_store),
        files: Arc::clone(&files),
    };
    let api = OpenApiRouter::new()
        .merge(system::api_routes())
        .merge(auth::routes(auth))
        .merge(audit::routes(audit_log))
        .merge(tenants::routes(tenants))
        .merge(approvals::routes(approval_state))
        .merge(alerts::routes(Arc::clone(&alert_store)))
        .merge(plugins::routes(Arc::new(
            plugins::PluginStore::for_project(&project.dir),
        )))
        .merge(triggers::routes(triggers::TriggerState {
            store: Arc::new(triggers::TriggerStore::for_project(&project.dir)),
            runs: Arc::clone(&runs),
            project: Arc::clone(&project),
            files: Arc::clone(&files),
            secrets: secrets.clone(),
        }))
        .merge(data_services::routes(data_services::DataServiceState {
            store: Arc::new(data_services::DataServiceStore::for_project(&project.dir)),
            project: Arc::clone(&project),
            files: Arc::clone(&files),
            secrets: secrets.clone(),
        }))
        .merge(quality::routes(quality::QualityState {
            store: Arc::new(quality::QualityStore::for_project(&project.dir)),
            project: Arc::clone(&project),
            files: Arc::clone(&files),
            secrets: secrets.clone(),
        }))
        .merge(ai::routes(ai::AiState::new(ai::AiConfig::from_env())))
        .merge(ops::routes(Arc::clone(&runs), alert_store))
        .merge(cluster::routes(cluster::ClusterState {
            elector: Arc::new(cluster::LeaderElector::standalone(
                std::env::var("SMELTD_NODE_ID")
                    .unwrap_or_else(|_| format!("cp-{}", uuid::Uuid::now_v7())),
            )),
            runs: Arc::clone(&runs),
            flight_endpoint: std::env::var("SMELTD_FLIGHT_ENDPOINT").ok(),
        }))
        .merge(catalog::routes())
        .merge(definitions::routes())
        .merge(project::routes(Arc::clone(&project)))
        .merge(bundles::routes(Arc::clone(&project)))
        .merge(promotions::routes(promo_store))
        .merge(files::routes(Arc::clone(&files)))
        .merge(git::routes(git))
        .merge(environments::routes(Arc::clone(&files)))
        .merge(storages::routes(Arc::clone(&files)))
        .merge(import::routes(Arc::clone(&files), import))
        .merge(secrets::routes(secrets.clone()))
        .merge({
            let state = runs::RunsState {
                secrets,
                project,
                files,
                runs,
            };
            connections::routes(state.clone())
                .merge(schedules::routes(state.clone()))
                .merge(notifications::routes(state.clone()))
                .merge(workers::routes(state.clone()))
                .merge(lineage::routes(state.clone()))
                .merge(runs::routes(state))
        });
    openapi::base().nest("/api/v1", api)
}

/// Works as a worker of another server (`smeltd serve --worker`) until
/// SIGINT or SIGTERM; see [`workers::agent`].
///
/// # Errors
/// As [`workers::work`].
pub async fn serve_worker(cfg: workers::WorkerConfig) -> smeltd_core::Result<()> {
    let stop = tokio_util::sync::CancellationToken::new();
    let signalled = stop.clone();
    tokio::spawn(async move {
        shutdown::signal().await;
        signalled.cancel();
    });
    workers::work(cfg, stop).await
}

/// Serves the API until SIGINT or SIGTERM, then drains in-flight requests
/// and cancels the runs still going (waiting until they stopped), so
/// `podman stop` / `docker stop` shuts down cleanly.
///
/// # Errors
/// The project can't be opened (see [`Project::open`]), the address can't
/// be bound or the server fails.
pub async fn serve(cfg: ServerConfig) -> smeltd_core::Result<()> {
    let project = Arc::new(Project::open(&cfg.project)?);
    let files = Arc::new(files::Files::open(&project.dir)?);
    let listener = tokio::net::TcpListener::bind(cfg.bind).await?;
    tracing::info!(addr = %cfg.bind, project = %project.dir.display(), "smeltd API listening");
    let history = runs::History::new(&project.dir);
    let notifier =
        notifications::Notifier::new(project.dir.clone(), Arc::clone(&files), cfg.secrets.clone());
    let runs = runs::Runs::with_history(history, cfg.retention)?
        .with_limits(cfg.limits)
        .with_on_finish(notifier.hook())
        .with_worker_token(cfg.worker_token);
    if let Some(otel) = otel::OtlpExporter::from_env() {
        tracing::info!(?otel, "OpenTelemetry OTLP exporter enabled");
        runs.on_finish(otel.hook());
    }
    if let Some(ol) = lineage::LineageEmitter::from_env(&project.dir) {
        tracing::info!(?ol, "OpenLineage emitter enabled");
        runs.on_finish(ol.hook());
    }
    let runs = Arc::new(runs);
    let stop = tokio_util::sync::CancellationToken::new();
    let reaper = workers::spawn_reaper(Arc::clone(&runs), stop.clone());
    let scheduler = cfg.scheduler.then(|| {
        let state = runs::RunsState {
            secrets: cfg.secrets.clone(),
            project: Arc::clone(&project),
            files: Arc::clone(&files),
            runs: Arc::clone(&runs),
        };
        schedules::scheduler::spawn(schedules::Scheduler::new(state), stop.clone())
    });
    let users = Arc::new(auth::Auth::new(cfg.users));
    // A broken users file stops the start, not every request after it.
    let signing_in = users
        .enabled()
        .map_err(|e| smeltd_core::Error::Io(std::io::Error::other(e.to_string())))?;
    tracing::info!(users = %users.path().display(), sign_in = signing_in, "users file read");
    let app = router(
        cfg.secrets,
        project,
        files,
        cfg.git,
        Arc::clone(&runs),
        users,
        cfg.import,
    );
    let closing = Arc::clone(&runs);
    let served = axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown::signal().await;
            // Long-polling workers would otherwise hold the drain open.
            closing.close_claims();
        })
        .await;
    // No run may start once shutdown cancels the ones going.
    stop.cancel();
    if let Some(task) = scheduler {
        let _ = task.await;
    }
    let _ = reaper.await;
    runs.stop_all().await;
    // Runs cancelled just now still tell their notifications.
    notifier.wait().await;
    Ok(served?)
}

#[cfg(test)]
mod test_server;

/// In-process request helpers shared by the route modules' tests.
#[cfg(test)]
pub(crate) mod test_util {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    /// A fresh empty folder for one test.
    pub fn temp_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("smeltd-api-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("dir");
        dir
    }

    /// Secret store location that holds nothing.
    pub fn empty_store() -> smeltd_engine::secrets::StoreLocation {
        let dir = std::env::temp_dir().join(format!("smeltd-api-empty-{}", std::process::id()));
        smeltd_engine::secrets::StoreLocation {
            file: dir.join("none.json"),
            key_file: dir.join("none.key"),
            key: None,
        }
    }

    /// A users file that holds no one, so sign-in is off.
    pub fn no_users() -> std::path::PathBuf {
        std::env::temp_dir().join(format!("smeltd-api-no-users-{}.json", std::process::id()))
    }

    /// The router serving the project in `dir`, with an empty secret store.
    pub fn app_in(dir: &std::path::Path) -> axum::Router {
        app_with(empty_store(), dir)
    }

    /// The router serving the project in `dir` with the secret store `store`.
    pub fn app_with(
        store: smeltd_engine::secrets::StoreLocation,
        dir: &std::path::Path,
    ) -> axum::Router {
        app_git(store, dir, "git")
    }

    /// [`app_with`] with `git` as the binary for git writes.
    pub fn app_git(
        store: smeltd_engine::secrets::StoreLocation,
        dir: &std::path::Path,
        git: &str,
    ) -> axum::Router {
        app_runs(store, dir, git, std::sync::Arc::default())
    }

    /// [`app_git`] keeping its runs in `runs`, so tests can wait for them.
    pub fn app_runs(
        store: smeltd_engine::secrets::StoreLocation,
        dir: &std::path::Path,
        git: &str,
        runs: std::sync::Arc<crate::runs::Runs>,
    ) -> axum::Router {
        let project = crate::Project::open(dir).expect("project");
        let files = crate::files::Files::open(&project.dir).expect("files");
        let users = std::sync::Arc::new(crate::auth::Auth::new(no_users()));
        crate::router(
            store,
            std::sync::Arc::new(project),
            std::sync::Arc::new(files),
            git.into(),
            runs,
            users,
            crate::import::ImportLimits::default(),
        )
    }

    /// The router serving the project in `dir` with users from `auth`.
    pub fn app_auth(
        dir: &std::path::Path,
        auth: std::sync::Arc<crate::auth::Auth>,
    ) -> axum::Router {
        let project = crate::Project::open(dir).expect("project");
        let files = crate::files::Files::open(&project.dir).expect("files");
        crate::router(
            empty_store(),
            std::sync::Arc::new(project),
            std::sync::Arc::new(files),
            "git".into(),
            std::sync::Arc::default(),
            auth,
            crate::import::ImportLimits::default(),
        )
    }

    /// Sends one request through [`crate::router`] (empty secret store,
    /// current folder as project) and returns the status and JSON body.
    pub async fn call(method: Method, uri: &str, body: &str) -> (StatusCode, serde_json::Value) {
        call_with(app_in(std::path::Path::new(".")), method, uri, body).await
    }

    /// Sends one request through `app` and returns the status and JSON body.
    pub async fn call_with(
        app: axum::Router,
        method: Method,
        uri: &str,
        body: &str,
    ) -> (StatusCode, serde_json::Value) {
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .body(Body::from(body.to_owned()))
            .expect("request builds");
        let response = app.oneshot(request).await.expect("infallible");
        let status = response.status();
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        (status, json)
    }

    /// Minimal valid pipeline document.
    pub const PIPELINE: &str = "apiVersion: smeltd/v1\nkind: Pipeline\nname: demo\nnodes:\n  - { id: gen, type: generate_records, limit: 3 }\n  - { id: log, type: write_to_log }\nlinks:\n  - { from: gen, to: log }\n";
}

#[cfg(test)]
mod tests {
    use axum::http::{Method, StatusCode};

    use crate::test_util::call;

    /// Unknown paths return 404, and the API is only mounted under `/api/v1`.
    #[tokio::test]
    async fn unknown_routes_are_404() {
        assert_eq!(
            call(Method::GET, "/nope", "").await.0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            call(Method::GET, "/version", "").await.0,
            StatusCode::NOT_FOUND
        );
    }

    /// The wrong method on a known path returns 405.
    #[tokio::test]
    async fn wrong_method_is_405() {
        assert_eq!(
            call(Method::GET, "/api/v1/validate", "").await.0,
            StatusCode::METHOD_NOT_ALLOWED
        );
    }

    /// `serve` refuses to start on a project that can't be opened.
    #[tokio::test]
    async fn serve_needs_a_project() {
        let cfg = crate::ServerConfig {
            bind: "127.0.0.1:0".parse().expect("addr"),
            secrets: crate::test_util::empty_store(),
            project: crate::test_util::temp_dir("serve").join("missing"),
            git: "git".into(),
            retention: crate::runs::Retention::default(),
            limits: crate::runs::Limits::default(),
            scheduler: true,
            worker_token: None,
            users: crate::test_util::temp_dir("serve-users").join("users.json"),
            import: crate::import::ImportLimits::default(),
        };
        let e = crate::serve(cfg).await.expect_err("missing project");
        assert!(e.to_string().contains("can't be opened"), "{e}");
    }
}
