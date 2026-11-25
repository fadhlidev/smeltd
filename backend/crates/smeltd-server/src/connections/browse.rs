//! Reaching a connection's database: testing it, listing its tables and
//! columns, and a first look at one table's records.

use std::collections::BTreeMap;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use smeltd_core::{Diagnostic, Diagnostics};
use smeltd_engine::RunContext;
use smeltd_engine::connections::check_written;
use smeltd_engine::vars::OpenedConnection;
use utoipa::ToSchema;

use super::types::{ColumnEntry, TableEntry};
use super::{checked, invalid};
use crate::error::ApiError;
use crate::runs::{PreviewAnswer, PreviewBody, RunRequest, RunsState, preview_node, run_context};

/// Records a table preview returns when the request doesn't say.
const ROWS_DEFAULT: u64 = 100;
/// Most records one table preview returns.
const ROWS_MAX: u64 = 10_000;

/// Where `${...}` values come from, as in `POST /runs`.
#[derive(Debug, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct Values {
    /// Values for `${NAME}`.
    #[serde(default)]
    #[schema(value_type = Object)]
    params: BTreeMap<String, Value>,
    /// Environment (`env/<NAME>.yaml`).
    #[serde(default)]
    env: Option<String>,
}

impl Values {
    /// The run context these values make for the project of `st`.
    async fn context(self, st: &RunsState) -> Result<RunContext, ApiError> {
        let req = RunRequest {
            path: None,
            definition: None,
            params: self.params,
            env: self.env,
            timeout: None,
            breakpoints: Vec::new(),
            labels: Vec::new(),
        };
        run_context(&req, &st.files, &st.secrets, &st.project.dir).await
    }
}

/// Body of `POST /connections/test`: a saved connection or a draft.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct TestBody {
    /// A saved connection.
    #[serde(default)]
    name: Option<String>,
    /// The keys of an unsaved one (a Studio draft).
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    keys: Option<BTreeMap<String, Value>>,
    /// Where `${...}` values come from.
    #[serde(flatten)]
    values: Values,
}

/// 422 `invalid_connection` for problems found while opening; their
/// secrets are hidden already.
fn not_opened(ds: Diagnostics) -> ApiError {
    invalid(ds)
}

/// Opens the saved connection `name` with the values of `ctx`.
fn open(ctx: &RunContext, name: &str) -> Result<OpenedConnection, ApiError> {
    ctx.open_connection(name).map_err(not_opened)
}

/// Answer of `POST /connections/test`.
#[derive(Debug, Serialize, ToSchema)]
pub struct ConnectionTest {
    /// The database answered.
    pub ok: bool,
    /// Its version, when it answered.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Why it couldn't be reached (secrets hidden), when it didn't.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<Diagnostic>,
}

/// Answer of `POST /connections/{name}/tables`.
#[derive(Debug, Serialize, ToSchema)]
pub struct TableList {
    /// Connection name.
    pub connection: String,
    /// Tables and views, each with its columns.
    pub tables: Vec<TableEntry>,
}

/// `POST /connections/test`: connects and asks the server's version.
/// A database that can't be reached is still a 200 with `ok: false` and
/// the error, which is what Studio shows.
///
/// # Errors
/// 400 without exactly one of `name` and `keys`; 422 when the connection
/// can't be opened (bad keys, a missing value).
#[utoipa::path(post, path = "/connections/test", tag = "connections", operation_id = "test_connection",
    request_body = TestBody, responses((status = 200, body = ConnectionTest)))]
pub async fn test(
    State(st): State<RunsState>,
    Json(body): Json<TestBody>,
) -> Result<Json<ConnectionTest>, ApiError> {
    let ctx = body.values.context(&st).await?;
    let opened = match (body.name, body.keys) {
        (Some(name), None) => open(&ctx, checked(&name)?)?,
        (None, Some(keys)) => {
            let problems = check_written(&keys);
            if !problems.is_empty() {
                return Err(invalid(problems));
            }
            ctx.open_draft_connection("draft", keys)
                .map_err(not_opened)?
        }
        _ => {
            return Err(ApiError {
                status: StatusCode::BAD_REQUEST,
                code: "invalid_request",
                message: "Give either \"name\" or \"keys\".".to_owned(),
                issues: None,
            });
        }
    };
    let answer = opened.database.version().await;
    opened.database.close().await;
    Ok(Json(match answer {
        Ok(version) => ConnectionTest {
            ok: true,
            version: Some(version),
            error: None,
        },
        Err(d) => ConnectionTest {
            ok: false,
            version: None,
            error: Some(opened.hide(d)),
        },
    }))
}

/// `POST /connections/{name}/tables`: the tables and views the connection
/// sees, each with its columns in order.
///
/// # Errors
/// 422 when the connection can't be opened, 502 `connection_failed` when
/// the database can't be reached or read.
#[utoipa::path(post, path = "/connections/{name}/tables", tag = "connections", operation_id = "list_tables",
    params(("name" = String, Path, description = "Connection name.")),
    request_body(content = Option<Values>, description = "Optional; where `${...}` values come from."),
    responses((status = 200, body = TableList)))]
pub async fn tables(
    State(st): State<RunsState>,
    Path(name): Path<String>,
    body: Option<Json<Values>>,
) -> Result<Json<TableList>, ApiError> {
    let name = checked(&name)?;
    let ctx = body.map(|b| b.0).unwrap_or_default().context(&st).await?;
    let opened = open(&ctx, name)?;
    let read = opened.database.columns().await;
    opened.database.close().await;
    let columns = read.map_err(|d| failed(&opened, d))?;
    let mut out: Vec<TableEntry> = Vec::new();
    for c in columns {
        let same = out
            .last()
            .is_some_and(|t| t.schema == c.schema && t.table == c.table);
        if !same {
            out.push(TableEntry {
                schema: c.schema,
                table: c.table,
                columns: Vec::new(),
            });
        }
        if let Some(t) = out.last_mut() {
            t.columns.push(ColumnEntry {
                name: c.column,
                database_type: c.type_name,
                value_type: c.value_type,
            });
        }
    }
    Ok(Json(TableList {
        connection: name.to_owned(),
        tables: out,
    }))
}

/// 502 `connection_failed` for `d`, its secrets hidden.
fn failed(opened: &OpenedConnection, d: Diagnostic) -> ApiError {
    let d = opened.hide(d);
    ApiError {
        status: StatusCode::BAD_GATEWAY,
        code: "connection_failed",
        message: d.summary.clone(),
        issues: Some(Diagnostics::from(d)),
    }
}

/// Body of `POST /connections/{name}/preview`.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct TableBody {
    /// The table (or view).
    table: String,
    /// Its schema, when not the default one.
    #[serde(default)]
    schema: Option<String>,
    /// Most records (default 100, at most 10000).
    #[serde(default)]
    limit: Option<u64>,
    /// Where `${...}` values come from.
    #[serde(flatten)]
    values: Values,
}

/// `POST /connections/{name}/preview`: the first records of a table, read
/// by the same `table_input` node a pipeline uses, so types match a run.
/// Answers like `POST /preview` (a failing read is a 200 with `error`).
///
/// # Errors
/// Those of `POST /preview` before reading, and 422 when the connection
/// can't be opened.
#[utoipa::path(post, path = "/connections/{name}/preview", tag = "connections", operation_id = "preview_table",
    params(("name" = String, Path, description = "Connection name.")),
    request_body = TableBody, responses((status = 200, body = PreviewAnswer)))]
pub async fn preview(
    State(st): State<RunsState>,
    Path(name): Path<String>,
    Json(body): Json<TableBody>,
) -> Result<Json<PreviewAnswer>, ApiError> {
    let name = checked(&name)?.to_owned();
    let (params, env) = (body.values.params.clone(), body.values.env.clone());
    let ctx = body.values.context(&st).await?;
    let dialect = open(&ctx, &name)?.database.dialect;
    let limit = body.limit.unwrap_or(ROWS_DEFAULT).clamp(1, ROWS_MAX);
    let table = dialect.table(body.schema.as_deref(), &body.table);
    // JSON is YAML, so the definition needs no YAML writer or escaping.
    let definition = json!({
        "apiVersion": "smeltd/v1",
        "kind": "Pipeline",
        "name": "table_preview",
        "nodes": [{
            "id": "table",
            "type": "table_input",
            "connection": name,
            "sql": dialect.select_first(&table, limit),
        }],
    })
    .to_string();
    let req = PreviewBody {
        definition: Some(definition),
        params,
        env,
        node: "table".to_owned(),
        limit: usize::try_from(limit).ok(),
        ..PreviewBody::default()
    };
    preview_node(State(st), Json(req)).await
}
