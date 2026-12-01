//! BigQuery connections: a small client of BigQuery's REST API v2. Queries
//! run through `jobs.query` (waiting with `getQueryResults`), tables are
//! looked up through `tables.get`/`tables.list`, answers come as JSON.
//! It signs in with a service account key (a JWT exchanged for an access
//! token, kept until shortly before it expires) or an access token.
//!
//! The ready-made Rust client (`gcp-bigquery-client`) pulls in gRPC
//! (`tonic`, `prost`), a second `reqwest` and its own OAuth stack with
//! native TLS roots, about 16 more crates; the REST calls smeltd needs are
//! few, so it talks to them directly over `reqwest`, signing with
//! `jsonwebtoken`.

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use jsonwebtoken::{Algorithm, EncodingKey, Header};
use reqwest::Url;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use smeltd_core::Diagnostic;
use tokio::sync::Mutex;

use super::config::{Connection, SslMode};
use super::database::unknown_option;

/// Options a bigquery connection knows.
const OPTIONS: [&str; 2] = ["dataset", "location"];

/// What the access token may do.
const SCOPE: &str = "https://www.googleapis.com/auth/bigquery";

/// Where a service account key without `token_uri` gets its tokens.
const TOKEN_URI: &str = "https://oauth2.googleapis.com/token";

/// How long a service account JWT asks to live: Google allows an hour.
const JWT_LIFE: Duration = Duration::from_secs(60 * 60);

/// How long before it expires an access token is replaced.
const TOKEN_MARGIN: Duration = Duration::from_secs(60);

/// How long the server holds one request open waiting for a query to end,
/// in milliseconds.
const WAIT_MS: u64 = 10_000;

/// A service account's access token and when it stops being used.
type Cached = Option<(String, Instant)>;

/// How the client proves who it is.
#[derive(Clone)]
enum Auth {
    /// A service account: a JWT signed with its key is exchanged for an
    /// access token.
    ServiceAccount {
        /// The account's private key.
        key: EncodingKey,
        /// The account (`name@project.iam.gserviceaccount.com`).
        email: String,
        /// Where tokens are exchanged.
        token_uri: String,
        /// The last token, shared by clones of the client.
        token: Arc<Mutex<Cached>>,
    },
    /// An access token, sent as it is.
    Token(String),
}

/// A client of one BigQuery project and dataset. HTTP connections are
/// pooled by `reqwest`.
#[derive(Clone)]
pub struct Client {
    /// The HTTP client.
    http: reqwest::Client,
    /// `https://host:port/bigquery/v2/projects/<project>`.
    base: Url,
    /// Project queries run (and are billed) in.
    project: String,
    /// Dataset unqualified tables are in.
    dataset: String,
    /// Where queries run; BigQuery picks when `None`.
    location: Option<String>,
    /// How requests are signed.
    auth: Auth,
}

impl std::fmt::Debug for Client {
    /// Names where it connects; the key or token isn't shown.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("base", &self.base.as_str())
            .field("dataset", &self.dataset)
            .field("location", &self.location)
            .finish_non_exhaustive()
    }
}

/// Why a request failed.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The request didn't get an answer (no route, refused, timed out),
    /// or the answer couldn't be read.
    #[error("{0}")]
    Http(#[from] reqwest::Error),
    /// BigQuery refused the request or the query.
    #[error("{message} (HTTP {status}, {reason})")]
    Api {
        /// HTTP status.
        status: u16,
        /// BigQuery's reason (`notFound`, `invalidQuery`), empty when not
        /// given.
        reason: String,
        /// BigQuery's own words.
        message: String,
    },
    /// The answer isn't what the REST API sends.
    #[error("unexpected answer from the BigQuery API: {0}")]
    Answer(String),
    /// The JWT couldn't be signed.
    #[error("the sign-in token could not be made: {0}")]
    Sign(#[from] jsonwebtoken::errors::Error),
}

impl Error {
    /// Whether BigQuery said the thing asked about doesn't exist.
    pub fn not_found(&self) -> bool {
        matches!(self, Self::Api { status: 404, .. })
            || matches!(self, Self::Api { reason, .. } if reason == "notFound")
    }
}

/// One column of a result or table, as a `TableFieldSchema` describes it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Field {
    /// Column name.
    pub name: String,
    /// Kind of value, upper case: `INTEGER`, `FLOAT`, `NUMERIC`,
    /// `BIGNUMERIC`, `BOOLEAN`, `STRING`, `BYTES`, `DATE`, `TIME`,
    /// `DATETIME`, `TIMESTAMP`, `JSON`, `GEOGRAPHY`, `RECORD`, ...
    #[serde(rename = "type", default)]
    pub kind: String,
    /// `NULLABLE`, `REQUIRED` or `REPEATED`; `NULLABLE` when not given.
    #[serde(default)]
    pub mode: Option<String>,
    /// Columns of a `RECORD`.
    #[serde(default)]
    pub fields: Vec<Field>,
    /// Digits of a `NUMERIC`/`BIGNUMERIC`, as text.
    #[serde(default)]
    pub precision: Option<String>,
    /// Digits after the point of a `NUMERIC`/`BIGNUMERIC`, as text.
    #[serde(default)]
    pub scale: Option<String>,
    /// Longest `STRING`/`BYTES`, as text.
    #[serde(rename = "maxLength", default)]
    pub max_length: Option<String>,
}

impl Field {
    /// Whether the column holds a list of values.
    pub fn repeated(&self) -> bool {
        self.mode.as_deref() == Some("REPEATED")
    }

    /// The type as written in SQL: `NUMERIC(10, 2)`, `STRING(20)`,
    /// `ARRAY<INT64>`; `RECORD`s as `STRUCT`.
    pub fn sql_type(&self) -> String {
        let base = match self.kind.as_str() {
            "INTEGER" => "INT64".to_owned(),
            "FLOAT" => "FLOAT64".to_owned(),
            "BOOLEAN" => "BOOL".to_owned(),
            "RECORD" | "STRUCT" => "STRUCT".to_owned(),
            k => k.to_owned(),
        };
        let base = match (&self.precision, &self.scale, &self.max_length) {
            (Some(p), Some(s), _) => format!("{base}({p}, {s})"),
            (Some(p), None, _) => format!("{base}({p})"),
            (_, _, Some(n)) => format!("{base}({n})"),
            _ => base,
        };
        if self.repeated() {
            format!("ARRAY<{base}>")
        } else {
            base
        }
    }
}

/// The columns of a result or table.
#[derive(Debug, Default, Deserialize)]
struct Schema {
    /// The columns.
    #[serde(default)]
    fields: Vec<Field>,
}

/// One row of an answer: its values under `f`.
#[derive(Debug, Deserialize)]
struct Row {
    /// The values, each under `v`.
    #[serde(default)]
    f: Vec<Cell>,
}

/// One value of a row.
#[derive(Debug, Deserialize)]
struct Cell {
    /// The value: text, null, a list of cells or a record.
    #[serde(default)]
    v: Value,
}

/// Which job ran a query.
#[derive(Debug, Clone, Default, Deserialize)]
struct JobRef {
    /// The job's id.
    #[serde(rename = "jobId", default)]
    job_id: String,
    /// Where it ran.
    #[serde(default)]
    location: Option<String>,
}

/// An answer of `jobs.query` or `jobs.getQueryResults`.
#[derive(Debug, Deserialize)]
struct Answer {
    /// The job, to wait for and page by.
    #[serde(rename = "jobReference", default)]
    job: Option<JobRef>,
    /// Whether the query ended; rows and schema come only then.
    #[serde(rename = "jobComplete", default)]
    complete: bool,
    /// The columns.
    #[serde(default)]
    schema: Option<Schema>,
    /// Rows of this page.
    #[serde(default)]
    rows: Vec<Row>,
    /// Token of the next page, when there is one.
    #[serde(rename = "pageToken", default)]
    page_token: Option<String>,
    /// Rows a DML statement changed, as text.
    #[serde(rename = "numDmlAffectedRows", default)]
    affected: Option<String>,
}

/// The result of a query: its columns, its first page of rows, and how
/// to fetch the others.
#[derive(Debug)]
pub struct Rows {
    /// The columns.
    pub columns: Vec<Field>,
    /// Rows of the current page, each value as BigQuery sent it.
    pub page: Vec<Vec<Value>>,
    /// Rows a DML statement changed; `None` when BigQuery didn't say.
    pub affected: Option<u64>,
    /// The job, to fetch later pages by.
    job: JobRef,
    /// Token of the next page.
    page_token: Option<String>,
}

impl Rows {
    /// How many rows the statement changed (0 for a query, or when
    /// BigQuery didn't say).
    pub fn changed(&self) -> u64 {
        self.affected.unwrap_or(0)
    }
}

/// A table, as `tables.get` describes it.
#[derive(Debug, Deserialize)]
pub struct TableInfo {
    /// The columns.
    #[serde(default)]
    schema: Option<Schema>,
}

impl TableInfo {
    /// The columns, in order.
    pub fn columns(&self) -> &[Field] {
        self.schema.as_ref().map_or(&[], |s| &s.fields)
    }
}

/// A service account key file, the fields smeltd uses.
#[derive(Deserialize)]
struct KeyFile {
    /// `service_account`.
    #[serde(rename = "type", default)]
    kind: String,
    /// The account.
    client_email: String,
    /// Its private key (PEM).
    private_key: String,
    /// Where tokens are exchanged.
    #[serde(default)]
    token_uri: Option<String>,
}

/// The client for `c`. `database` names the project, `password` holds a
/// service account key (JSON) or an access token. `sslmode` `disable`
/// speaks plain HTTP (for test servers), `require` HTTPS without checking
/// the certificate, the others checked HTTPS. Options: `dataset` (where
/// unqualified tables are), `location`. Nothing connects yet.
///
/// # Errors
/// An unknown option, or a key that can't be read.
pub fn client(c: &Connection) -> Result<Client, Diagnostic> {
    if let Some(k) = c.options.keys().find(|k| !OPTIONS.contains(&k.as_str())) {
        return Err(unknown_option(c, k, &OPTIONS.join(", ")));
    }
    let scheme = match c.sslmode {
        SslMode::Disable => "http",
        _ => "https",
    };
    let host = c.host_name();
    let url_host = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_owned()
    };
    let port = c.port.unwrap_or(443);
    let bad = |e: &dyn std::fmt::Display| {
        Diagnostic::error(format!(
            "{}: \"host\" and \"database\" don't make a valid address.",
            c.label()
        ))
        .with_detail(e.to_string())
    };
    let mut base = Url::parse(&format!("{scheme}://{url_host}:{port}/")).map_err(|e| bad(&e))?;
    base.path_segments_mut()
        .map_err(|()| bad(&"not a base URL"))?
        .extend(["bigquery", "v2", "projects", c.database.trim()]);
    let http = reqwest::Client::builder()
        .user_agent(concat!("smeltd/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(Duration::from_secs(c.pool.acquire_timeout))
        .pool_idle_timeout(Duration::from_secs(c.pool.idle_timeout))
        .tls_danger_accept_invalid_certs(c.sslmode == SslMode::Require)
        .build()
        .map_err(|e| {
            Diagnostic::error(format!("{}: the HTTP client could not be made.", c.label()))
                .with_detail(e.to_string())
        })?;
    let password = c.password.as_deref().unwrap_or_default().trim();
    let auth = if password.starts_with('{') {
        service_account(password).map_err(|e| {
            Diagnostic::error(format!(
                "{}: \"password\" holds a service account key that can't be read.",
                c.label()
            ))
            .with_detail(e)
        })?
    } else {
        Auth::Token(password.to_owned())
    };
    let opt = |k: &str| {
        c.options
            .get(k)
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty())
    };
    Ok(Client {
        http,
        base,
        project: c.database.trim().to_owned(),
        dataset: opt("dataset").unwrap_or_default(),
        location: opt("location"),
        auth,
    })
}

/// Sign-in with the service account key file `json`.
///
/// # Errors
/// The file isn't a service account key, or its key can't be read.
fn service_account(json: &str) -> Result<Auth, String> {
    let file: KeyFile = serde_json::from_str(json).map_err(|e| e.to_string())?;
    if file.kind != "service_account" {
        return Err(format!(
            "\"type\" is \"{}\", not \"service_account\"",
            file.kind
        ));
    }
    let key = EncodingKey::from_rsa_pem(file.private_key.as_bytes()).map_err(|e| e.to_string())?;
    Ok(Auth::ServiceAccount {
        key,
        email: file.client_email,
        token_uri: file.token_uri.unwrap_or_else(|| TOKEN_URI.to_owned()),
        token: Arc::new(Mutex::new(None)),
    })
}

/// Claims of a service account JWT.
#[derive(Serialize)]
struct Claims<'a> {
    /// The account.
    iss: &'a str,
    /// What the token may do.
    scope: &'a str,
    /// Where it is exchanged.
    aud: &'a str,
    /// Issued at, seconds since the epoch.
    iat: u64,
    /// Expires at, seconds since the epoch.
    exp: u64,
}

/// The answer of a token exchange.
#[derive(Deserialize)]
struct Token {
    /// The access token.
    access_token: String,
    /// Seconds it lives.
    #[serde(default)]
    expires_in: Option<u64>,
}

/// Whether `e` means the server couldn't be reached at all, rather than
/// that it answered with an error.
pub(crate) fn unreachable(e: &Error) -> bool {
    matches!(e, Error::Http(h) if h.is_connect() || h.is_timeout())
}

/// The text of a value as BigQuery sent it: null as empty, text as it is,
/// lists and records as JSON.
pub(crate) fn text(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        v => v.to_string(),
    }
}

impl Client {
    /// The dataset unqualified tables are in.
    pub fn dataset(&self) -> &str {
        &self.dataset
    }

    /// The API address of `segments` under the project.
    fn url(&self, segments: &[&str]) -> Url {
        let mut url = self.base.clone();
        if let Ok(mut path) = url.path_segments_mut() {
            path.extend(segments);
        }
        url
    }

    /// An access token: the fixed one, or the service account's, made
    /// again when the last one is about to expire.
    ///
    /// # Errors
    /// The JWT can't be signed, or the exchange fails.
    async fn token(&self) -> Result<String, Error> {
        let (key, email, token_uri, cache) = match &self.auth {
            Auth::Token(t) => return Ok(t.clone()),
            Auth::ServiceAccount {
                key,
                email,
                token_uri,
                token,
            } => (key, email, token_uri, token),
        };
        let mut cached = cache.lock().await;
        if let Some((t, until)) = cached.as_ref()
            && Instant::now() < *until
        {
            return Ok(t.clone());
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let claims = Claims {
            iss: email,
            scope: SCOPE,
            aud: token_uri,
            iat: now,
            exp: now + JWT_LIFE.as_secs(),
        };
        let jwt = jsonwebtoken::encode(&Header::new(Algorithm::RS256), &claims, key)?;
        let response = self
            .http
            .post(token_uri)
            .form(&[
                ("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"),
                ("assertion", jwt.as_str()),
            ])
            .send()
            .await?;
        let status = response.status().as_u16();
        let body = response.bytes().await?;
        if !(200..300).contains(&status) {
            return Err(Error::Api {
                status,
                reason: "signIn".into(),
                message: format!("the service account could not sign in: {}", snippet(&body)),
            });
        }
        let token: Token = serde_json::from_slice(&body)
            .map_err(|e| Error::Answer(format!("token: {e}: {}", snippet(&body))))?;
        let life = Duration::from_secs(token.expires_in.unwrap_or(3600));
        let until = Instant::now() + life.saturating_sub(TOKEN_MARGIN);
        *cached = Some((token.access_token.clone(), until));
        Ok(token.access_token)
    }

    /// Sends `request` signed and reads the JSON answer.
    ///
    /// # Errors
    /// No answer, an error answer, or one that isn't JSON.
    async fn send<T: serde::de::DeserializeOwned>(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<T, Error> {
        let token = self.token().await?;
        let response = request
            .bearer_auth(token)
            .header(reqwest::header::ACCEPT, "application/json")
            .send()
            .await?;
        let status = response.status().as_u16();
        let body = response.bytes().await?;
        answered(status, &body)
    }

    /// The request body running `sql` with `binds` (all bound as text,
    /// null as `None`).
    fn body(&self, sql: &str, binds: &[Option<String>]) -> Value {
        let mut body = Map::new();
        body.insert("query".into(), sql.into());
        body.insert("useLegacySql".into(), false.into());
        body.insert(
            "defaultDataset".into(),
            json!({ "projectId": self.project, "datasetId": self.dataset }),
        );
        if let Some(l) = &self.location {
            body.insert("location".into(), l.clone().into());
        }
        body.insert("timeoutMs".into(), WAIT_MS.into());
        body.insert("formatOptions".into(), json!({ "useInt64Timestamp": true }));
        if !binds.is_empty() {
            body.insert("parameterMode".into(), "POSITIONAL".into());
            let params: Vec<Value> = binds
                .iter()
                .map(|v| {
                    let value = v
                        .as_ref()
                        .map_or_else(|| json!({}), |v| json!({ "value": v }));
                    json!({ "parameterType": { "type": "STRING" }, "parameterValue": value })
                })
                .collect();
            body.insert("queryParameters".into(), params.into());
        }
        Value::Object(body)
    }

    /// Runs `sql`, one statement (or a script, whose last statement's
    /// result comes back), with `binds` (parameters `?` in order, all
    /// text), waits for it to end and returns its first page.
    ///
    /// # Errors
    /// The server can't be reached, or refuses the request or the query.
    pub async fn run(&self, sql: &str, binds: &[Option<String>]) -> Result<Rows, Error> {
        let request = self
            .http
            .post(self.url(&["queries"]))
            .json(&self.body(sql, binds));
        let mut answer: Answer = self.send(request).await?;
        let job = answer.job.clone().unwrap_or_default();
        while !answer.complete {
            if job.job_id.is_empty() {
                return Err(Error::Answer("a running query without job".into()));
            }
            answer = self.results(&job, None).await?;
        }
        Ok(Rows {
            columns: answer.schema.map(|s| s.fields).unwrap_or_default(),
            page: cells(answer.rows),
            affected: answer.affected.and_then(|a| a.parse().ok()),
            job,
            page_token: answer.page_token.filter(|t| !t.is_empty()),
        })
    }

    /// `getQueryResults` of `job`, from page `token` (the first when
    /// `None`), waiting up to [`WAIT_MS`] for it to end.
    ///
    /// # Errors
    /// The server can't be reached or refuses the request.
    async fn results(&self, job: &JobRef, token: Option<&str>) -> Result<Answer, Error> {
        let mut query: Vec<(&str, String)> = vec![("timeoutMs", WAIT_MS.to_string())];
        if let Some(l) = job.location.as_ref().or(self.location.as_ref()) {
            query.push(("location", l.clone()));
        }
        if let Some(t) = token {
            query.push(("pageToken", t.to_owned()));
        }
        let request = self
            .http
            .get(self.url(&["queries", &job.job_id]))
            .query(&query);
        self.send(request).await
    }

    /// Moves `rows` to its next page; `false` once there is none.
    ///
    /// # Errors
    /// The server can't be reached or refuses the request.
    pub async fn next_page(&self, rows: &mut Rows) -> Result<bool, Error> {
        let Some(token) = rows.page_token.take() else {
            rows.page.clear();
            return Ok(false);
        };
        let answer = self.results(&rows.job, Some(&token)).await?;
        rows.page = cells(answer.rows);
        rows.page_token = answer.page_token.filter(|t| !t.is_empty() && *t != token);
        Ok(true)
    }

    /// The table `name` of `dataset` (the connection's when `None`), or
    /// `None` when it doesn't exist.
    ///
    /// # Errors
    /// The server can't be reached or refuses the request.
    pub async fn table(
        &self,
        dataset: Option<&str>,
        name: &str,
    ) -> Result<Option<TableInfo>, Error> {
        let dataset = dataset.unwrap_or(&self.dataset);
        let request = self
            .http
            .get(self.url(&["datasets", dataset, "tables", name]));
        match self.send(request).await {
            Ok(t) => Ok(Some(t)),
            Err(e) if e.not_found() => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// The names of the tables and views of `dataset` (the connection's
    /// when `None`), as listed.
    ///
    /// # Errors
    /// The server can't be reached, or refuses the request (the dataset
    /// doesn't exist).
    pub async fn tables(&self, dataset: Option<&str>) -> Result<Vec<String>, Error> {
        /// One page of `tables.list`.
        #[derive(Deserialize)]
        struct List {
            /// The tables.
            #[serde(default)]
            tables: Vec<Listed>,
            /// Token of the next page.
            #[serde(rename = "nextPageToken", default)]
            next: Option<String>,
        }
        /// One listed table.
        #[derive(Deserialize)]
        struct Listed {
            /// Its reference.
            #[serde(rename = "tableReference")]
            reference: Reference,
        }
        /// A table reference.
        #[derive(Deserialize)]
        struct Reference {
            /// The table's name.
            #[serde(rename = "tableId")]
            table_id: String,
        }
        let dataset = dataset.unwrap_or(&self.dataset);
        let mut names = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut request = self.http.get(self.url(&["datasets", dataset, "tables"]));
            if let Some(t) = &token {
                request = request.query(&[("pageToken", t)]);
            }
            let list: List = self.send(request).await?;
            names.extend(list.tables.into_iter().map(|t| t.reference.table_id));
            match list
                .next
                .filter(|n| !n.is_empty() && Some(n) != token.as_ref())
            {
                Some(n) => token = Some(n),
                None => return Ok(names),
            }
        }
    }

    /// Checks the connection's dataset can be read: it exists and the
    /// credentials may see it.
    ///
    /// # Errors
    /// The server can't be reached, or refuses the request.
    pub async fn check_dataset(&self) -> Result<(), Error> {
        let request = self.http.get(self.url(&["datasets", &self.dataset]));
        self.send::<Value>(request).await.map(|_| ())
    }
}

/// The values of `rows`.
fn cells(rows: Vec<Row>) -> Vec<Vec<Value>> {
    rows.into_iter()
        .map(|r| r.f.into_iter().map(|c| c.v).collect())
        .collect()
}

/// The first 200 characters of `body`, for messages.
fn snippet(body: &[u8]) -> String {
    String::from_utf8_lossy(body).chars().take(200).collect()
}

/// The error part of an error answer.
#[derive(Deserialize)]
struct ErrorBody {
    /// The error.
    error: ErrorDetail,
}

/// An error of the REST API.
#[derive(Deserialize)]
struct ErrorDetail {
    /// The message.
    #[serde(default)]
    message: String,
    /// The single errors, each with its reason.
    #[serde(default)]
    errors: Vec<ErrorItem>,
}

/// One error of an error answer.
#[derive(Deserialize)]
struct ErrorItem {
    /// Its reason (`notFound`, `invalidQuery`).
    #[serde(default)]
    reason: String,
}

/// The answer of HTTP `status` with `body`: a 2xx is read as `T`,
/// anything else is an error.
///
/// # Errors
/// An error answer, or a body that isn't the expected JSON.
fn answered<T: serde::de::DeserializeOwned>(status: u16, body: &[u8]) -> Result<T, Error> {
    if (200..300).contains(&status) {
        return serde_json::from_slice(body)
            .map_err(|e| Error::Answer(format!("HTTP {status}: {e}: {}", snippet(body))));
    }
    match serde_json::from_slice::<ErrorBody>(body) {
        Ok(b) => Err(Error::Api {
            status,
            reason: b
                .error
                .errors
                .into_iter()
                .map(|e| e.reason)
                .find(|r| !r.is_empty())
                .unwrap_or_default(),
            message: if b.error.message.is_empty() {
                format!("HTTP status {status}")
            } else {
                b.error.message
            },
        }),
        Err(_) => Err(Error::Api {
            status,
            reason: String::new(),
            message: format!("HTTP status {status}: {}", snippet(body)),
        }),
    }
}

/// Runs `sql` to its end and returns the rows it changed (0 when BigQuery
/// doesn't say).
///
/// # Errors
/// The server can't be reached or refuses the statement.
pub(crate) async fn execute(client: &Client, sql: &str) -> Result<u64, Error> {
    Ok(client.run(sql, &[]).await?.changed())
}

/// The rows of `sql` with `binds`, each its first `width` values as text
/// (null as empty), from every page.
///
/// # Errors
/// The server can't be reached or refuses the query.
pub(crate) async fn text_rows(
    client: &Client,
    sql: &str,
    binds: &[Option<String>],
    width: usize,
) -> Result<Vec<Vec<String>>, Error> {
    let mut rows = client.run(sql, binds).await?;
    let mut out = Vec::with_capacity(rows.page.len());
    loop {
        out.extend(
            rows.page
                .iter()
                .map(|r| r.iter().take(width).map(text).collect()),
        );
        if !client.next_page(&mut rows).await? {
            return Ok(out);
        }
    }
}

#[cfg(test)]
#[path = "bigquery_tests.rs"]
mod tests;
