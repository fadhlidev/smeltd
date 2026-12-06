//! `call_db_procedure`: calls a database stored procedure or function once per
//! incoming record and attaches any return or OUT values to the record.
//!
//! ```yaml
//! - id: calc_tax
//!   type: call_db_procedure
//!   connection: shop              # connections/shop.yaml, PostgreSQL or MySQL/MariaDB
//!   schema: billing               # optional
//!   procedure: calculate_tax
//!   args:
//!     - { field: amount, direction: in }
//!     - { name: tax, direction: out }
//!   result: total                 # optional: field name for scalar return value
//!   auto_commit: true             # default true
//! ```
//!
//! On PostgreSQL the login keys (`host`, `port`, `database`, `user`,
//! `password`, `sslmode`) can stand in for `connection`; never both.
//!
//! When `result` is set, PostgreSQL invokes `SELECT proc($1, ...) AS <result>`.
//! When `result` is omitted and `out`/`inout` arguments are present,
//! PostgreSQL invokes `SELECT * FROM proc($1, ...)` and aliases the output
//! columns to the configured argument names. When neither `result` nor
//! `out`/`inout` arguments are present, PostgreSQL invokes `CALL proc($1, ...)`.
//! MySQL/MariaDB uses `CALL` with session variables for `out`/`inout` arguments.
//! SQLite and cloud warehouse drivers without stored procedures fail clearly.

mod exec;
#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::db_source::{LoginKeys, Source};
use super::postgres::{SslMode, TableRef};
use crate::connections::ConnectionRef;
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use exec::Caller;

/// Node type marker.
pub struct CallDbProcedure;

/// Direction of a stored procedure argument.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ArgDirection {
    /// Input parameter read from an incoming record field.
    #[default]
    In,
    /// Output parameter returned by the procedure and added to the record.
    Out,
    /// Input parameter whose updated output value is added to the record.
    Inout,
}

/// One argument passed to or returned from the procedure.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProcArg {
    /// Incoming field supplying the value (required for `in` and `inout`).
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub field: Option<String>,
    /// Output field name attached to the record (required for `out`; defaults
    /// to `field` for `inout`).
    #[serde(default)]
    pub name: Option<String>,
    /// Argument direction (`in`, `out`, or `inout`).
    #[serde(default)]
    pub direction: ArgDirection,
}

impl ProcArg {
    /// Output field name for `out` / `inout` arguments.
    pub(super) fn out_name(&self) -> Option<&str> {
        match self.direction {
            ArgDirection::In => None,
            ArgDirection::Out => self.name.as_deref(),
            ArgDirection::Inout => self.name.as_deref().or(self.field.as_deref()),
        }
    }
}

/// Config of [`CallDbProcedure`]. Its `Debug` hides the password.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CallDbProcedureConfig {
    /// The database to call: the name of a connection file in the project's
    /// `connections/` folder. Leave out to give PostgreSQL login keys instead.
    #[serde(default)]
    pub connection: Option<ConnectionRef>,
    /// Host name or address of the PostgreSQL server (without `connection`).
    #[serde(default)]
    pub host: Option<String>,
    /// Port the server listens on; 5432 when left out.
    #[serde(default)]
    pub port: Option<u16>,
    /// Database to connect to (without `connection`).
    #[serde(default)]
    pub database: Option<String>,
    /// User to log in as (without `connection`).
    #[serde(default)]
    pub user: Option<String>,
    /// Password of `user`. Give it as `${secret:NAME}`, never as plain text.
    #[serde(default)]
    pub password: Option<String>,
    /// Whether and how the connection is encrypted; `prefer` when left out.
    #[serde(default)]
    pub sslmode: Option<SslMode>,
    /// Optional schema qualifying `procedure`.
    #[serde(default)]
    pub schema: Option<String>,
    /// Stored procedure or function name.
    pub procedure: String,
    /// Ordered arguments passed to the procedure.
    #[serde(default)]
    pub args: Vec<ProcArg>,
    /// Optional output field name for a scalar function return value.
    #[serde(default)]
    pub result: Option<String>,
    /// Commit each call immediately (default true).
    #[serde(default = "yes")]
    pub auto_commit: bool,
}

/// Serde default for `auto_commit`.
fn yes() -> bool {
    true
}

impl std::fmt::Debug for CallDbProcedureConfig {
    /// Shows every key but the password, which reads `***` when set.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CallDbProcedureConfig")
            .field("connection", &self.connection)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "***"))
            .field("sslmode", &self.sslmode)
            .field("schema", &self.schema)
            .field("procedure", &self.procedure)
            .field("args", &self.args)
            .field("result", &self.result)
            .field("auto_commit", &self.auto_commit)
            .finish()
    }
}

impl NodeSpec for CallDbProcedure {
    const TYPE: &'static str = "call_db_procedure";
    const CATEGORY: Category = Category::Lookup;
    const ICON: &'static str = "terminal";
    type Config = CallDbProcedureConfig;
    const DESCRIPTION: &'static str = "Calls a database stored procedure or function once per incoming record and attaches any return or OUT values to the record.";
    const EXAMPLE: &'static str = r#"- id: calc_tax
  type: call_db_procedure
  connection: shop              # connections/shop.yaml, PostgreSQL or MySQL/MariaDB
  schema: billing               # optional
  procedure: calculate_tax
  args:
    - { field: amount, direction: in }
    - { name: tax, direction: out }
  result: total                 # optional: scalar return value field
"#;

    /// Checks the config; the database is only reached when the node runs.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Caller::new(check(config)?)))
    }
}

/// Checked config of [`CallDbProcedure`].
pub(super) struct Checked {
    /// Where to connect.
    pub(super) source: Source,
    /// Schema + procedure reference, quoted for PostgreSQL.
    pub(super) proc_ref: TableRef,
    /// Optional raw schema name (for dialect-specific quoting).
    pub(super) schema: Option<String>,
    /// Raw procedure name.
    pub(super) procedure: String,
    /// Checked arguments.
    pub(super) args: Vec<ProcArg>,
    /// Optional scalar return value field name.
    pub(super) result: Option<String>,
    /// Whether each call auto-commits.
    pub(super) auto_commit: bool,
}

/// Checks connection/login keys, procedure name, arguments, and output field names.
///
/// # Errors
/// The first problem, pointed at its key.
fn check(c: CallDbProcedureConfig) -> Result<Checked, Diagnostic> {
    let login = LoginKeys {
        host: c.host.as_deref(),
        port: c.port,
        database: c.database.as_deref(),
        user: c.user.as_deref(),
        password: c.password.as_deref(),
        sslmode: c.sslmode,
    };
    let source = Source::check(c.connection, login)?;
    let proc_ref = TableRef::check(c.schema.as_deref(), &c.procedure).map_err(|d| {
        if d.location.path == Some(KeyPath::root().key("table")) {
            d.at_path(KeyPath::root().key("procedure"))
        } else {
            d
        }
    })?;
    let mut out_names: Vec<String> = Vec::new();
    if let Some(ref res) = c.result {
        if res.trim().is_empty() {
            return Err(Diagnostic::error("\"result\" can't be empty.")
                .at_path(KeyPath::root().key("result")));
        }
        out_names.push(res.clone());
    }
    for (i, arg) in c.args.iter().enumerate() {
        let base = KeyPath::root().key("args").index(i);
        match arg.direction {
            ArgDirection::In => {
                if arg.field.as_deref().is_none_or(|f| f.trim().is_empty()) {
                    return Err(
                        Diagnostic::error("An \"in\" argument needs a \"field\" name.")
                            .at_path(base.key("field")),
                    );
                }
            }
            ArgDirection::Out => {
                if arg.name.as_deref().is_none_or(|n| n.trim().is_empty()) {
                    return Err(Diagnostic::error(
                        "An \"out\" argument needs a \"name\" for the output field.",
                    )
                    .at_path(base.key("name")));
                }
            }
            ArgDirection::Inout => {
                if arg.field.as_deref().is_none_or(|f| f.trim().is_empty()) {
                    return Err(
                        Diagnostic::error("An \"inout\" argument needs a \"field\" name.")
                            .at_path(base.key("field")),
                    );
                }
                if arg.name.as_deref().is_some_and(|n| n.trim().is_empty()) {
                    return Err(
                        Diagnostic::error("The output field \"name\" can't be empty.")
                            .at_path(base.key("name")),
                    );
                }
            }
        }
        if let Some(name) = arg.out_name() {
            if out_names.iter().any(|existing| existing == name) {
                return Err(Diagnostic::error(format!(
                    "Output field \"{name}\" is produced twice. Give one of them another \"name\"."
                ))
                .at_path(base.key("name")));
            }
            out_names.push(name.to_owned());
        }
    }
    Ok(Checked {
        source,
        proc_ref,
        schema: c.schema,
        procedure: c.procedure,
        args: c.args,
        result: c.result,
        auto_commit: c.auto_commit,
    })
}
