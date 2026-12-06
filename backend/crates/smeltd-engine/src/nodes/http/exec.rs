//! Shared HTTP request execution engine for `http_client`, `http_post`, and
//! `rest_client_step`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::builder::{Int64Builder, StringBuilder};
use arrow_array::{Array as _, ArrayRef, RecordBatch, StringArray, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::take::take;
use futures_util::stream::{self, StreamExt as _};
use reqwest::Client;
use reqwest::redirect::Policy;
use smeltd_core::{Diagnostic, KeyPath};

use super::{BodySource, HttpAuth, HttpMethod, HttpSpec, MethodSource, UrlSource};
use crate::nodes::file_read::arrow_problem;
use crate::nodes::keys::find;
use crate::pipeline::{Node, NodeFuture, NodeIo, Rejection};

/// Runnable HTTP lookup node shared by `http_client`, `http_post`, and `rest_client_step`.
pub(crate) struct HttpRunner {
    /// Checked request specification.
    spec: Arc<HttpSpec>,
}

impl HttpRunner {
    /// Creates a runner for `spec`.
    pub(crate) fn new(spec: HttpSpec) -> Self {
        Self {
            spec: Arc::new(spec),
        }
    }
}

impl Node for HttpRunner {
    /// Builds one pooled HTTP client and executes requests for every incoming batch.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let client = build_client(&self.spec)?;
            while let Some(batch) = io.input.recv().await {
                if !process_batch(&client, &self.spec, &batch, &mut io).await? {
                    break;
                }
            }
            Ok(())
        })
    }
}

/// Builds the shared `reqwest::Client` for a run.
fn build_client(spec: &HttpSpec) -> Result<Client, Diagnostic> {
    let mut builder = Client::builder()
        .timeout(Duration::from_millis(spec.timeout_ms))
        .connect_timeout(Duration::from_millis(spec.connect_timeout_ms));
    if !spec.follow_redirects {
        builder = builder.redirect(Policy::none());
    }
    builder.build().map_err(|e| {
        Diagnostic::error("The HTTP client could not be created.").with_detail(e.to_string())
    })
}

/// Casts column `idx` of `batch` to `StringArray` for HTTP query/header/body/URL values.
fn text_col(batch: &RecordBatch, idx: usize) -> Result<StringArray, Diagnostic> {
    let col = batch.column(idx);
    if col.data_type() == &DataType::Utf8 {
        return Ok(col
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("checked Utf8")
            .clone());
    }
    let cast = arrow_cast::cast(col.as_ref(), &DataType::Utf8).map_err(arrow_problem)?;
    Ok(cast
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("cast to Utf8")
        .clone())
}

/// Pre-extracted text columns needed to build requests for one batch.
struct BatchColumns {
    /// Method column when `MethodSource::Field`.
    method: Option<StringArray>,
    /// URL column when `UrlSource::Field`.
    url: Option<StringArray>,
    /// Body column when `BodySource::Field`.
    body: Option<StringArray>,
    /// Form parameter `(wire_name, values)` columns.
    form: Vec<(String, StringArray)>,
    /// Query parameter `(wire_name, values)` columns.
    query: Vec<(String, StringArray)>,
    /// Header `(name, static_value_or_column)` list.
    headers: Vec<(String, HeaderValues)>,
}

/// Header values for one batch.
enum HeaderValues {
    /// Same static value for every row.
    Static(String),
    /// Per-row value from a stream column.
    Column(StringArray),
}

impl BatchColumns {
    /// Resolves and extracts every referenced column from `batch`.
    fn extract(spec: &HttpSpec, batch: &RecordBatch) -> Result<Self, Diagnostic> {
        let schema = batch.schema_ref();
        let method = match &spec.method {
            MethodSource::Static(_) => None,
            MethodSource::Field(f) => {
                let idx = find(schema, f, KeyPath::root().key("method_field"))?;
                Some(text_col(batch, idx)?)
            }
        };
        let url = match &spec.url {
            UrlSource::Static(_) => None,
            UrlSource::Field(f) => {
                let idx = find(schema, f, KeyPath::root().key("url_field"))?;
                Some(text_col(batch, idx)?)
            }
        };
        let mut body = None;
        let mut form = Vec::new();
        match &spec.body {
            BodySource::None => {}
            BodySource::Field { field, .. } => {
                let idx = find(schema, field, KeyPath::root().key("body_field"))?;
                body = Some(text_col(batch, idx)?);
            }
            BodySource::Form(params) => {
                for (i, p) in params.iter().enumerate() {
                    let idx = find(
                        schema,
                        &p.field,
                        KeyPath::root().key("form").index(i).key("field"),
                    )?;
                    form.push((p.wire_name().to_owned(), text_col(batch, idx)?));
                }
            }
        }
        let mut query = Vec::with_capacity(spec.query.len());
        for (i, p) in spec.query.iter().enumerate() {
            let idx = find(
                schema,
                &p.field,
                KeyPath::root().key("query").index(i).key("field"),
            )?;
            query.push((p.wire_name().to_owned(), text_col(batch, idx)?));
        }
        let mut headers = Vec::with_capacity(spec.headers.len());
        for (i, h) in spec.headers.iter().enumerate() {
            let val = match (&h.value, &h.field) {
                (Some(v), None) => HeaderValues::Static(v.clone()),
                (None, Some(f)) => {
                    let idx = find(
                        schema,
                        f,
                        KeyPath::root().key("headers").index(i).key("field"),
                    )?;
                    HeaderValues::Column(text_col(batch, idx)?)
                }
                _ => unreachable!("checked at build"),
            };
            headers.push((h.name.clone(), val));
        }
        Ok(Self {
            method,
            url,
            body,
            form,
            query,
            headers,
        })
    }
}

/// Prepared request parameters for one record (owned so it can run concurrently).
struct PreparedReq {
    /// Row index in the incoming batch.
    row: usize,
    /// HTTP method.
    method: HttpMethod,
    /// Target URL.
    url: String,
    /// Query `(key, value)` pairs.
    query: Vec<(String, String)>,
    /// Request `(name, value)` headers.
    headers: Vec<(String, String)>,
    /// Optional raw body and content type.
    raw_body: Option<(String, Option<String>)>,
    /// Optional form-encoded pairs.
    form_body: Option<Vec<(String, String)>>,
}

/// Outcome of one HTTP call.
struct HttpOutcome {
    /// Response body text.
    body: String,
    /// HTTP status code.
    status: i64,
    /// Elapsed time in milliseconds.
    elapsed_ms: i64,
    /// Response headers as JSON (only populated when requested).
    headers_json: Option<String>,
}

/// Builds the prepared request for `row_idx`, returning a `Rejection` on bad URL/method.
fn prepare_row(
    spec: &HttpSpec,
    cols: &BatchColumns,
    row_idx: usize,
) -> Result<PreparedReq, Rejection> {
    let method = match (&spec.method, &cols.method) {
        (MethodSource::Static(m), _) => *m,
        (MethodSource::Field(f), Some(col)) => {
            if !col.is_valid(row_idx) || col.value(row_idx).trim().is_empty() {
                return Err(Rejection::new(
                    row_idx,
                    "bad_value",
                    "The HTTP method field is empty.",
                )
                .on_field(f));
            }
            HttpMethod::parse(col.value(row_idx))
                .map_err(|msg| Rejection::new(row_idx, "bad_value", msg).on_field(f))?
        }
        _ => unreachable!("checked at extract"),
    };
    let url = match (&spec.url, &cols.url) {
        (UrlSource::Static(u), _) => u.clone(),
        (UrlSource::Field(f), Some(col)) => {
            if !col.is_valid(row_idx) || col.value(row_idx).trim().is_empty() {
                return Err(
                    Rejection::new(row_idx, "bad_value", "The URL field is empty.").on_field(f),
                );
            }
            col.value(row_idx).trim().to_owned()
        }
        _ => unreachable!("checked at extract"),
    };
    let mut query = Vec::with_capacity(cols.query.len());
    for (name, col) in &cols.query {
        if col.is_valid(row_idx) {
            query.push((name.clone(), col.value(row_idx).to_owned()));
        }
    }
    let mut headers = Vec::with_capacity(cols.headers.len());
    for (name, vals) in &cols.headers {
        match vals {
            HeaderValues::Static(v) => headers.push((name.clone(), v.clone())),
            HeaderValues::Column(col) if col.is_valid(row_idx) => {
                headers.push((name.clone(), col.value(row_idx).to_owned()));
            }
            HeaderValues::Column(_) => {}
        }
    }
    let (raw_body, form_body) = match &spec.body {
        BodySource::None => (None, None),
        BodySource::Field { content_type, .. } => {
            let text = cols
                .body
                .as_ref()
                .filter(|c| c.is_valid(row_idx))
                .map(|c| c.value(row_idx).to_owned())
                .unwrap_or_default();
            (Some((text, content_type.clone())), None)
        }
        BodySource::Form(_) => {
            let mut pairs = Vec::with_capacity(cols.form.len());
            for (name, col) in &cols.form {
                if col.is_valid(row_idx) {
                    pairs.push((name.clone(), col.value(row_idx).to_owned()));
                }
            }
            (None, Some(pairs))
        }
    };
    Ok(PreparedReq {
        row: row_idx,
        method,
        url,
        query,
        headers,
        raw_body,
        form_body,
    })
}

/// Executes one prepared HTTP request.
async fn send_one(
    client: &Client,
    spec: &HttpSpec,
    req: PreparedReq,
) -> Result<HttpOutcome, Rejection> {
    let mut builder = client.request(req.method.as_reqwest(), &req.url);
    if !req.query.is_empty() {
        builder = builder.query(&req.query);
    }
    if let Some(auth) = &spec.auth {
        builder = match auth {
            HttpAuth::Basic { user, password } => builder.basic_auth(user, password.as_deref()),
            HttpAuth::Bearer { token } => builder.bearer_auth(token),
            HttpAuth::Header { name, value } => builder.header(name, value),
        };
    }
    for (name, value) in &req.headers {
        builder = builder.header(name, value);
    }
    if let Some((body, ct)) = req.raw_body {
        if let Some(ct) = ct {
            builder = builder.header(reqwest::header::CONTENT_TYPE, ct);
        }
        builder = builder.body(body);
    } else if let Some(form) = req.form_body {
        builder = builder.form(&form);
    }

    let started = Instant::now();
    let resp = builder
        .send()
        .await
        .map_err(|e| Rejection::new(req.row, "http_error", e.to_string()))?;
    let status = i64::from(resp.status().as_u16());
    let is_success = resp.status().is_success();
    let headers_json = spec.response_headers_field.as_ref().map(|_| {
        let map: BTreeMap<String, String> = resp
            .headers()
            .iter()
            .map(|(k, v)| (k.as_str().to_owned(), v.to_str().unwrap_or("").to_owned()))
            .collect();
        serde_json::to_string(&map).unwrap_or_else(|_| "{}".to_owned())
    });
    let body = resp
        .text()
        .await
        .map_err(|e| Rejection::new(req.row, "http_error", e.to_string()))?;
    let elapsed_ms = i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX);
    if spec.fail_on_status && !is_success {
        return Err(Rejection::new(
            req.row,
            "http_status",
            format!("HTTP request returned status {status}."),
        ));
    }
    Ok(HttpOutcome {
        body,
        status,
        elapsed_ms,
        headers_json,
    })
}

/// Checks that no output field name clashes with an existing incoming field.
fn check_output_clashes(spec: &HttpSpec, schema: &Schema) -> Result<(), Diagnostic> {
    for (key, name) in [
        ("result_field", Some(spec.result_field.as_str())),
        ("status_field", spec.status_field.as_deref()),
        ("response_time_field", spec.response_time_field.as_deref()),
        (
            "response_headers_field",
            spec.response_headers_field.as_deref(),
        ),
    ] {
        if let Some(n) = name
            && schema.field_with_name(n).is_ok()
        {
            return Err(Diagnostic::error(format!(
                "The records already have a field \"{n}\". Pick another \"{key}\"."
            ))
            .at_path(KeyPath::root().key(key)));
        }
    }
    Ok(())
}

/// Processes one incoming batch, preserving record order while running up to
/// `spec.concurrency` HTTP requests concurrently.
async fn process_batch(
    client: &Client,
    spec: &Arc<HttpSpec>,
    batch: &RecordBatch,
    io: &mut NodeIo,
) -> Result<bool, Diagnostic> {
    check_output_clashes(spec, batch.schema_ref())?;
    let cols = BatchColumns::extract(spec, batch)?;
    let n = batch.num_rows();
    if n == 0 {
        let mut fields: Vec<Field> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        fields.push(Field::new(&spec.result_field, DataType::Utf8, true));
        if let Some(ref f) = spec.status_field {
            fields.push(Field::new(f, DataType::Int64, true));
        }
        if let Some(ref f) = spec.response_time_field {
            fields.push(Field::new(f, DataType::Int64, true));
        }
        if let Some(ref f) = spec.response_headers_field {
            fields.push(Field::new(f, DataType::Utf8, true));
        }
        let empty = RecordBatch::new_empty(Arc::new(Schema::new_with_metadata(
            fields,
            batch.schema().metadata().clone(),
        )));
        return Ok(io.output.send(empty).await);
    }

    let prepared: Vec<Result<PreparedReq, Rejection>> = (0..n)
        .map(|row_idx| prepare_row(spec, &cols, row_idx))
        .collect();

    let outcomes: Vec<(usize, Result<HttpOutcome, Rejection>)> = stream::iter(prepared)
        .map(|item| {
            let client = client.clone();
            let spec = Arc::clone(spec);
            async move {
                match item {
                    Ok(req) => {
                        let row = req.row;
                        (row, send_one(&client, &spec, req).await)
                    }
                    Err(rej) => (rej.row, Err(rej)),
                }
            }
        })
        .buffered(spec.concurrency)
        .collect()
        .await;

    let mut kept_rows: Vec<u32> = Vec::with_capacity(n);
    let mut rejections: Vec<Rejection> = Vec::new();
    let mut bodies = StringBuilder::with_capacity(n, n * 64);
    let mut statuses = spec
        .status_field
        .as_ref()
        .map(|_| Int64Builder::with_capacity(n));
    let mut times = spec
        .response_time_field
        .as_ref()
        .map(|_| Int64Builder::with_capacity(n));
    let mut hdrs = spec
        .response_headers_field
        .as_ref()
        .map(|_| StringBuilder::with_capacity(n, n * 64));

    for (row_idx, outcome) in outcomes {
        match outcome {
            Ok(ok) => {
                kept_rows.push(row_idx as u32);
                bodies.append_value(&ok.body);
                if let Some(ref mut b) = statuses {
                    b.append_value(ok.status);
                }
                if let Some(ref mut b) = times {
                    b.append_value(ok.elapsed_ms);
                }
                if let Some(ref mut b) = hdrs {
                    b.append_value(ok.headers_json.as_deref().unwrap_or("{}"));
                }
            }
            Err(rej) => rejections.push(rej),
        }
    }

    if !kept_rows.is_empty() {
        let idx = UInt32Array::from(kept_rows);
        let mut fields: Vec<Field> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        let mut out_cols: Vec<ArrayRef> = Vec::with_capacity(fields.len() + 4);
        for c in batch.columns() {
            out_cols.push(take(c.as_ref(), &idx, None).map_err(arrow_problem)?);
        }
        fields.push(Field::new(&spec.result_field, DataType::Utf8, true));
        out_cols.push(Arc::new(bodies.finish()));
        if let (Some(name), Some(mut b)) = (&spec.status_field, statuses) {
            fields.push(Field::new(name, DataType::Int64, true));
            out_cols.push(Arc::new(b.finish()));
        }
        if let (Some(name), Some(mut b)) = (&spec.response_time_field, times) {
            fields.push(Field::new(name, DataType::Int64, true));
            out_cols.push(Arc::new(b.finish()));
        }
        if let (Some(name), Some(mut b)) = (&spec.response_headers_field, hdrs) {
            fields.push(Field::new(name, DataType::Utf8, true));
            out_cols.push(Arc::new(b.finish()));
        }
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            batch.schema().metadata().clone(),
        ));
        let out = RecordBatch::try_new(schema, out_cols).map_err(arrow_problem)?;
        if !io.output.send(out).await {
            return Ok(false);
        }
    }
    io.output.reject(batch, &rejections).await
}
