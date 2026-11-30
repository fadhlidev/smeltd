//! Snowflake connections: a small client of Snowflake's SQL API v2 (one
//! statement per HTTPS request, answers as JSON), signed in with a
//! key-pair JWT or an access token.
//!
//! The ready-made Rust connectors (`snowflake-connector-rs`,
//! `snowflake-api`) speak the session protocol of the official drivers,
//! which isn't a published API; the SQL API is, so smeltd talks to it
//! directly over `reqwest`, signing with `jsonwebtoken`.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::prelude::{BASE64_STANDARD, Engine as _};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use rsa::pkcs1::DecodeRsaPrivateKey as _;
use rsa::pkcs8::{DecodePrivateKey as _, EncodePublicKey as _};
use rsa::sha2::{Digest as _, Sha256};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use smeltd_core::Diagnostic;

use super::config::{Connection, SslMode};
use super::database::unknown_option;

/// Options a snowflake connection knows.
const OPTIONS: [&str; 4] = ["account", "schema", "warehouse", "role"];

/// Longest a key-pair JWT lives: Snowflake refuses more than an hour.
const JWT_LIFE: Duration = Duration::from_secs(59 * 60);

/// First wait between two looks at a statement still running; it doubles
/// up to [`MAX_POLL`].
const FIRST_POLL: Duration = Duration::from_millis(50);

/// Longest wait between two looks at a statement still running.
const MAX_POLL: Duration = Duration::from_secs(1);

/// How the client proves who it is.
#[derive(Clone)]
enum Auth {
    /// A JWT signed with the user's private key, made fresh per request.
    KeyPair {
        /// The private key.
        key: EncodingKey,
        /// `ACCOUNT.USER.SHA256:<fingerprint of the public key>`.
        issuer: String,
        /// `ACCOUNT.USER`.
        subject: String,
    },
    /// An access token (programmatic or OAuth), sent as it is.
    Token(String),
}

/// A client of one Snowflake account, database and (optionally) schema,
/// warehouse and role. HTTP connections are pooled by `reqwest`.
#[derive(Clone)]
pub struct Client {
    /// The HTTP client.
    http: reqwest::Client,
    /// `https://host:port/api/v2/statements`.
    url: String,
    /// Database statements run in.
    database: String,
    /// Schema statements run in; the user's default when `None`.
    schema: Option<String>,
    /// Warehouse statements run on; the user's default when `None`.
    warehouse: Option<String>,
    /// Role statements run as; the user's default when `None`.
    role: Option<String>,
    /// How requests are signed.
    auth: Auth,
}

impl std::fmt::Debug for Client {
    /// Names where it connects; the key or token isn't shown.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("url", &self.url)
            .field("database", &self.database)
            .field("schema", &self.schema)
            .finish_non_exhaustive()
    }
}

/// Why a statement failed.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The request didn't get an answer (no route, refused, timed out),
    /// or the answer couldn't be read.
    #[error("{0}")]
    Http(#[from] reqwest::Error),
    /// Snowflake refused the request or the statement.
    #[error("{message} (code {code}, SQL state {sql_state})")]
    Sql {
        /// Snowflake's error code (`002003`).
        code: String,
        /// The SQL state (`42S02`), empty when not given.
        sql_state: String,
        /// Snowflake's own words.
        message: String,
    },
    /// The answer isn't what the SQL API sends.
    #[error("unexpected answer from the SQL API: {0}")]
    Answer(String),
    /// The JWT couldn't be signed.
    #[error("the sign-in token could not be made: {0}")]
    Sign(#[from] jsonwebtoken::errors::Error),
}

/// One column of a result, as `resultSetMetaData.rowType` describes it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct RowType {
    /// Column name.
    pub name: String,
    /// Kind of value, lower case: `fixed`, `real`, `text`, `boolean`,
    /// `date`, `time`, `timestamp_ntz`, `timestamp_ltz`, `timestamp_tz`,
    /// `binary`, `variant`, `object`, `array`.
    #[serde(rename = "type")]
    pub kind: String,
    /// Digits of a `fixed` number.
    #[serde(default)]
    pub precision: Option<u32>,
    /// Digits after the point of a `fixed` number; of a second for times.
    #[serde(default)]
    pub scale: Option<u32>,
}

/// The metadata of a result.
#[derive(Debug, Deserialize)]
struct Meta {
    /// The columns.
    #[serde(rename = "rowType", default)]
    row_type: Vec<RowType>,
    /// One entry per partition of rows.
    #[serde(rename = "partitionInfo", default)]
    partition_info: Vec<Value>,
}

/// An answer of the SQL API: a status, and for a statement that ended,
/// its first partition of rows.
#[derive(Debug, Deserialize)]
struct Answer {
    /// Status code (`090001` once a statement ended well).
    #[serde(default)]
    code: Option<String>,
    /// SQL state of an error.
    #[serde(rename = "sqlState", default)]
    sql_state: Option<String>,
    /// Status or error message.
    #[serde(default)]
    message: Option<String>,
    /// Handle to look the statement up by.
    #[serde(rename = "statementHandle", default)]
    handle: Option<String>,
    /// Columns and partitions of the result.
    #[serde(rename = "resultSetMetaData", default)]
    meta: Option<Meta>,
    /// Rows of this partition, every value as text or null.
    #[serde(default)]
    data: Vec<Vec<Option<String>>>,
}

/// The result of a statement: its columns, its first partition of rows,
/// and how to fetch the others.
#[derive(Debug)]
pub struct Rows {
    /// The columns.
    pub columns: Vec<RowType>,
    /// Rows of the first partition.
    pub first: Vec<Vec<Option<String>>>,
    /// Handle of the statement, to fetch later partitions by.
    handle: String,
    /// How many partitions the result has.
    pub partitions: usize,
}

impl Rows {
    /// How many rows the statement changed: the sum of its `number of rows
    /// inserted`/`updated`/`deleted` columns (0 for a query).
    pub fn changed(&self) -> u64 {
        let Some(row) = self.first.first() else {
            return 0;
        };
        self.columns
            .iter()
            .zip(row)
            .filter(|(c, _)| {
                matches!(
                    c.name.as_str(),
                    "number of rows inserted" | "number of rows updated" | "number of rows deleted"
                )
            })
            .filter_map(|(_, v)| v.as_deref()?.parse::<u64>().ok())
            .sum()
    }
}

/// The text after `-----BEGIN` that a PEM private key starts with.
const PEM_START: &str = "-----BEGIN";

/// The client for `c`. `password` holds the user's private key (PEM) or
/// an access token. `sslmode` `disable` speaks plain HTTP (for test
/// servers), `require` HTTPS without checking the certificate, the others
/// checked HTTPS. Options: `account` (the account identifier, when the
/// host doesn't start with it), `schema`, `warehouse`, `role`. Nothing
/// connects yet.
///
/// # Errors
/// An unknown option, or a private key that can't be read.
pub fn client(c: &Connection) -> Result<Client, Diagnostic> {
    if let Some(k) = c.options.keys().find(|k| !OPTIONS.contains(&k.as_str())) {
        return Err(unknown_option(c, k, &OPTIONS.join(", ")));
    }
    let scheme = match c.sslmode {
        SslMode::Disable => "http",
        _ => "https",
    };
    let host = c.host.as_deref().unwrap_or_default().trim();
    let url_host = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_owned()
    };
    let url = format!(
        "{scheme}://{url_host}:{}/api/v2/statements",
        c.port.unwrap_or(443)
    );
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
    let account = c.options.get("account").map_or_else(
        || host.split('.').next().unwrap_or_default(),
        String::as_str,
    );
    let password = c.password.as_deref().unwrap_or_default().trim();
    let auth = if password.starts_with(PEM_START) {
        key_pair(password, account, c.user.as_deref().unwrap_or_default()).map_err(|e| {
            Diagnostic::error(format!(
                "{}: \"password\" holds a private key that can't be read.",
                c.label()
            ))
            .with_detail(e)
        })?
    } else {
        Auth::Token(password.to_owned())
    };
    let opt = |k: &str| c.options.get(k).cloned();
    Ok(Client {
        http,
        url,
        database: c.database.clone(),
        schema: opt("schema"),
        warehouse: opt("warehouse"),
        role: opt("role"),
        auth,
    })
}

/// Key-pair sign-in for `user` of `account` with the PEM private key
/// `pem` (PKCS#8 or PKCS#1). Names are upper case, and periods of the
/// account become hyphens, as Snowflake asks.
///
/// # Errors
/// The key can't be read.
fn key_pair(pem: &str, account: &str, user: &str) -> Result<Auth, String> {
    let private = rsa::PrivateKey::from_pkcs8_pem(pem)
        .or_else(|_| rsa::PrivateKey::from_pkcs1_pem(pem))
        .map_err(|e| e.to_string())?;
    let public = private
        .to_public_key()
        .to_public_key_der()
        .map_err(|e| e.to_string())?;
    let fingerprint = BASE64_STANDARD.encode(Sha256::digest(public.as_bytes()));
    let key = EncodingKey::from_rsa_pem(pem.as_bytes()).map_err(|e| e.to_string())?;
    let subject = format!(
        "{}.{}",
        account.replace('.', "-").to_uppercase(),
        user.to_uppercase()
    );
    Ok(Auth::KeyPair {
        key,
        issuer: format!("{subject}.SHA256:{fingerprint}"),
        subject,
    })
}

/// Claims of a key-pair JWT.
#[derive(Serialize)]
struct Claims<'a> {
    /// `ACCOUNT.USER.SHA256:<fingerprint>`.
    iss: &'a str,
    /// `ACCOUNT.USER`.
    sub: &'a str,
    /// Issued at, seconds since the epoch.
    iat: u64,
    /// Expires at, seconds since the epoch.
    exp: u64,
}

/// Whether `e` means the server couldn't be reached at all, rather than
/// that it answered with an error.
pub(crate) fn unreachable(e: &Error) -> bool {
    matches!(e, Error::Http(h) if h.is_connect() || h.is_timeout())
}

impl Client {
    /// `request` with the sign-in headers.
    ///
    /// # Errors
    /// The JWT can't be signed.
    fn signed(&self, request: reqwest::RequestBuilder) -> Result<reqwest::RequestBuilder, Error> {
        Ok(match &self.auth {
            Auth::KeyPair {
                key,
                issuer,
                subject,
            } => {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                let claims = Claims {
                    iss: issuer,
                    sub: subject,
                    iat: now,
                    exp: now + JWT_LIFE.as_secs(),
                };
                let token = jsonwebtoken::encode(&Header::new(Algorithm::RS256), &claims, key)?;
                request
                    .bearer_auth(token)
                    .header("X-Snowflake-Authorization-Token-Type", "KEYPAIR_JWT")
            }
            Auth::Token(t) => request.bearer_auth(t),
        }
        .header(reqwest::header::ACCEPT, "application/json"))
    }

    /// The request body running `sql` with `binds` (all bound as text,
    /// null as `None`).
    fn body(&self, sql: &str, binds: &[Option<String>]) -> Value {
        let mut body = Map::new();
        body.insert("statement".into(), sql.into());
        body.insert("database".into(), self.database.clone().into());
        for (k, v) in [
            ("schema", &self.schema),
            ("warehouse", &self.warehouse),
            ("role", &self.role),
        ] {
            if let Some(v) = v {
                body.insert(k.into(), v.clone().into());
            }
        }
        body.insert("resultSetMetaData".into(), json!({ "format": "jsonv2" }));
        if !binds.is_empty() {
            let bindings: Map<String, Value> = binds
                .iter()
                .enumerate()
                .map(|(i, v)| ((i + 1).to_string(), json!({ "type": "TEXT", "value": v })))
                .collect();
            body.insert("bindings".into(), bindings.into());
        }
        Value::Object(body)
    }

    /// Runs `sql`, one statement, with `binds` (parameters `?` in order, all
    /// text), waits for it to end and returns its result.
    ///
    /// # Errors
    /// The server can't be reached, or refuses the request or the
    /// statement.
    pub async fn run(&self, sql: &str, binds: &[Option<String>]) -> Result<Rows, Error> {
        let request = self.http.post(&self.url).json(&self.body(sql, binds));
        let mut answer = self.send(request).await?;
        let mut wait = FIRST_POLL;
        while let Answered::Running(handle) = answer {
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(MAX_POLL);
            let request = self.http.get(format!("{}/{handle}", self.url));
            answer = self.send(request).await?;
        }
        let Answered::Done(a) = answer else {
            return Err(Error::Answer("no result".into()));
        };
        let meta = a.meta.unwrap_or(Meta {
            row_type: Vec::new(),
            partition_info: Vec::new(),
        });
        Ok(Rows {
            columns: meta.row_type,
            partitions: meta.partition_info.len().max(1),
            first: a.data,
            handle: a.handle.unwrap_or_default(),
        })
    }

    /// The rows of partition `n` (counted from 0) of `rows`.
    ///
    /// # Errors
    /// The server can't be reached or refuses the request.
    pub async fn partition(
        &self,
        rows: &Rows,
        n: usize,
    ) -> Result<Vec<Vec<Option<String>>>, Error> {
        let request = self
            .http
            .get(format!("{}/{}?partition={n}", self.url, rows.handle));
        match self.send(request).await? {
            Answered::Done(a) => Ok(a.data),
            Answered::Running(_) => Err(Error::Answer("partition of a running statement".into())),
        }
    }

    /// Sends `request` signed and reads the answer.
    ///
    /// # Errors
    /// No answer, an answer that isn't JSON, or an error answer.
    async fn send(&self, request: reqwest::RequestBuilder) -> Result<Answered, Error> {
        let response = self.signed(request)?.send().await?;
        let status = response.status();
        let body = response.bytes().await?;
        answered(status.as_u16(), &body)
    }
}

/// What an answer says.
#[derive(Debug)]
enum Answered {
    /// The statement is still running; its handle.
    Running(String),
    /// The statement ended well.
    Done(Answer),
}

/// The answer of HTTP `status` with `body`: 202 is a statement still
/// running, 200 one that ended, anything else an error.
///
/// # Errors
/// An error answer, or a body that isn't an answer.
fn answered(status: u16, body: &[u8]) -> Result<Answered, Error> {
    let answer: Answer = serde_json::from_slice(body).map_err(|e| {
        let text = String::from_utf8_lossy(body);
        let text: String = text.chars().take(200).collect();
        Error::Answer(format!("HTTP {status}: {e}: {text}"))
    })?;
    match status {
        202 => answer
            .handle
            .map(Answered::Running)
            .ok_or_else(|| Error::Answer("a running statement without handle".into())),
        200 if answer.code.as_deref().is_none_or(|c| c == "090001") => Ok(Answered::Done(answer)),
        _ => Err(Error::Sql {
            code: answer.code.unwrap_or_default(),
            sql_state: answer.sql_state.unwrap_or_default(),
            message: answer
                .message
                .unwrap_or_else(|| format!("HTTP status {status}")),
        }),
    }
}

/// Runs `sql`, one statement, to its end and returns the rows it changed.
///
/// # Errors
/// The server can't be reached or refuses the statement.
pub(crate) async fn execute(client: &Client, sql: &str) -> Result<u64, Error> {
    Ok(client.run(sql, &[]).await?.changed())
}

/// The rows of `sql` with `binds`, each its first `width` values as text
/// (null as empty), from every partition.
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
    let mut out = Vec::with_capacity(rows.first.len());
    let mut part = std::mem::take(&mut rows.first);
    let mut n = 0;
    loop {
        out.extend(part.into_iter().map(|r| {
            r.into_iter()
                .take(width)
                .map(Option::unwrap_or_default)
                .collect()
        }));
        n += 1;
        if n >= rows.partitions {
            return Ok(out);
        }
        part = client.partition(&rows, n).await?;
    }
}

#[cfg(test)]
#[path = "snowflake_tests.rs"]
mod tests;
