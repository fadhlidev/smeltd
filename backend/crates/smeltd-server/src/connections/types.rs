//! Answer bodies of the connection routes.

use std::collections::BTreeMap;

use serde::Serialize;
use serde_json::Value;
use smeltd_core::{Diagnostics, ValueType};
use utoipa::ToSchema;

/// One row of `GET /connections`.
#[derive(Debug, Serialize, ToSchema)]
pub struct ConnectionSummary {
    /// Connection name (its file is `connections/<name>.yaml`).
    pub name: String,
    /// Its `type` key, when the file can be read.
    #[serde(rename = "type")]
    #[schema(value_type = Option<Object>)]
    pub kind: Option<Value>,
    /// The file has no problems.
    pub ok: bool,
}

/// Answer of `GET /connections`.
#[derive(Debug, Serialize, ToSchema)]
pub struct ConnectionList {
    /// Every connection file, by name.
    pub connections: Vec<ConnectionSummary>,
}

/// Answer of `GET /connections/{name}`.
#[derive(Debug, Serialize, ToSchema)]
pub struct Connection {
    /// Connection name.
    pub name: String,
    /// Its keys as the file holds them; `null` when the file can't be read.
    #[schema(value_type = Option<Object>)]
    pub keys: Option<BTreeMap<String, Value>>,
    /// ETag of the file; send it as `If-Match` to save or delete.
    pub etag: String,
    /// Every problem; empty when it can be saved as is.
    pub problems: Diagnostics,
}

/// Answer of `PUT /connections/{name}`.
#[derive(Debug, Serialize, ToSchema)]
pub struct SavedConnection {
    /// Connection name.
    pub name: String,
    /// ETag of the new file.
    pub etag: String,
}

/// One column in [`TableEntry`].
#[derive(Debug, Serialize, ToSchema)]
pub struct ColumnEntry {
    /// Column name.
    pub name: String,
    /// The database's own type name.
    pub database_type: String,
    /// The record type it reads as; `null` when it can't be read.
    #[serde(rename = "type")]
    pub value_type: Option<ValueType>,
}

/// One table or view in the answer of `POST /connections/{name}/tables`.
#[derive(Debug, Serialize, ToSchema)]
pub struct TableEntry {
    /// Schema holding it.
    pub schema: String,
    /// Table or view name.
    pub table: String,
    /// Its columns, in order.
    pub columns: Vec<ColumnEntry>,
}
