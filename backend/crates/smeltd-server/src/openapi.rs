//! The API's own description: an OpenAPI 3.1 document built from the route
//! annotations, so it can't drift from the handlers.
//!
//! `GET /api/v1/openapi.json` serves the document; `GET /api/docs` serves an
//! interactive browser for it (assets are built into the binary, so it works
//! offline). Studio generates its typed client from the same document.

use utoipa::OpenApi;
use utoipa::openapi::OpenApi as OpenApiDoc;
use utoipa_axum::router::OpenApiRouter;
use utoipa_swagger_ui::SwaggerUi;

/// Path of the JSON document.
pub const DOC_PATH: &str = "/api/v1/openapi.json";

/// Path of the interactive browser.
pub const UI_PATH: &str = "/api/docs";

/// Top-level fields of the document: title, version and tag order.
#[derive(OpenApi)]
#[openapi(
    info(
        title = "Smeltd API",
        description = "Run, edit and inspect Smeltd pipelines and workflows.",
        license(name = "Apache-2.0", identifier = "Apache-2.0"),
    ),
    tags(
        (name = "system", description = "Build info."),
        (name = "auth", description = "Sign-in, the caller's role and API tokens."),
        (name = "audit", description = "Audit log of mutations and access denials."),
        (name = "tenants", description = "Isolated multi-tenant workspaces."),
        (name = "project", description = "The project folder being served."),
        (name = "bundles", description = "Versioned project bundle export and import."),
        (name = "promotions", description = "Versioned releases and dev -> staging -> prod promotion."),
        (name = "approvals", description = "Production deploy and schedule approval workflow."),
        (name = "alerts", description = "Alerting rules on run duration, zero records, error rate, and failures."),
        (name = "ops", description = "Operations dashboard summary (SLA, trends, top failures, alerts)."),
        (name = "cluster", description = "Control-plane HA leadership, workers, and Arrow Flight transport."),
        (name = "plugins", description = "WASM plugin registry, installation, versioning, and enable/disable management."),
        (name = "triggers", description = "Webhook, REST, S3 file-landing, and Kafka message triggers."),
        (name = "data-services", description = "Virtual REST and read-only SQL endpoints over pipeline outputs."),
        (name = "quality", description = "Data profiling (column statistics) and reusable data quality rules and reports."),
        (name = "ai", description = "Optional AI assist for pipeline generation, error explanation, and column mapping."),
        (name = "catalog", description = "Node and task types this build can run."),
        (name = "definitions", description = "Checks on definitions without running them."),
        (name = "files", description = "Project files and their revisions."),
        (name = "git", description = "Git state of the project folder."),
        (name = "connections", description = "Shared connections and their test, browse and preview."),
        (name = "environments", description = "Environment variable files."),
        (name = "import", description = "Definitions converted from uploaded files of other tools."),
        (name = "secrets", description = "Secret names (values are write-only)."),
        (name = "storages", description = "Logins for remote files."),
        (name = "runs", description = "Runs, previews and their live events."),
        (name = "schedules", description = "Runs started on a cron pattern."),
        (name = "notifications", description = "Webhooks and emails sent when runs end."),
        (name = "workers", description = "Other smeltd processes that run labeled runs."),
    )
)]
struct ApiDoc;

/// An empty router that carries the document's top-level fields; the API
/// routes are merged into it.
pub fn base() -> OpenApiRouter {
    OpenApiRouter::with_openapi(ApiDoc::openapi())
}

/// Serves `doc` at [`DOC_PATH`] and the browser at [`UI_PATH`].
pub fn routes(mut doc: OpenApiDoc) -> axum::Router {
    template_paths(&mut doc);
    SwaggerUi::new(UI_PATH).url(DOC_PATH, doc).into()
}

/// Rewrites router wildcards (`/files/{*path}`) as plain OpenAPI path
/// templates (`/files/{path}`), keeping path order. The router needs the
/// `*` to match slashes; the document must not have it, or clients can't
/// match the template to its `path` parameter.
fn template_paths(doc: &mut OpenApiDoc) {
    let paths = std::mem::take(&mut doc.paths.paths);
    doc.paths.paths = paths
        .into_iter()
        .map(|(path, item)| (path.replace("{*", "{"), item))
        .collect();
}

#[cfg(test)]
mod tests;
