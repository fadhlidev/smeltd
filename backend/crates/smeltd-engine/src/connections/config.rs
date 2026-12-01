//! The keys of a connection, as a node's config receives them.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;

use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};

/// Host of BigQuery's public API, used when a bigquery connection gives
/// no `host`.
pub const BIGQUERY_HOST: &str = "bigquery.googleapis.com";

/// Kind of database a connection reaches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum Driver {
    /// PostgreSQL.
    Postgres,
    /// MySQL.
    Mysql,
    /// MariaDB (spoken to like MySQL).
    Mariadb,
    /// SQLite: a database file on this machine.
    Sqlite,
    /// Microsoft SQL Server.
    Sqlserver,
    /// ClickHouse, over its HTTP interface.
    Clickhouse,
    /// Snowflake, over its SQL REST API.
    Snowflake,
    /// BigQuery, over its REST API.
    Bigquery,
}

impl Driver {
    /// Name as written in files.
    pub fn name(self) -> &'static str {
        match self {
            Self::Postgres => "postgres",
            Self::Mysql => "mysql",
            Self::Mariadb => "mariadb",
            Self::Sqlite => "sqlite",
            Self::Sqlserver => "sqlserver",
            Self::Clickhouse => "clickhouse",
            Self::Snowflake => "snowflake",
            Self::Bigquery => "bigquery",
        }
    }

    /// Port the server listens on unless told otherwise; `None` for
    /// SQLite, which has no server.
    pub fn default_port(self) -> Option<u16> {
        match self {
            Self::Postgres => Some(5432),
            Self::Mysql | Self::Mariadb => Some(3306),
            Self::Sqlserver => Some(1433),
            Self::Clickhouse => Some(8123),
            Self::Snowflake | Self::Bigquery => Some(443),
            Self::Sqlite => None,
        }
    }
}

/// How the connection is encrypted, from never to always with a checked
/// server certificate. Drivers without one of these levels use the
/// nearest stricter one.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum SslMode {
    /// Never encrypt.
    Disable,
    /// Encrypt only when the server insists.
    Allow,
    /// Encrypt when the server can, else not.
    #[default]
    Prefer,
    /// Always encrypt; don't check the certificate.
    Require,
    /// Always encrypt; the certificate must be signed by a trusted authority.
    VerifyCa,
    /// Like `verify-ca`, and the certificate must name the host.
    VerifyFull,
}

/// How many connections a run keeps to one database.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PoolConfig {
    /// Most connections open at once.
    #[serde(default = "default_max")]
    pub max: u32,
    /// Connections kept open while idle.
    #[serde(default)]
    pub min: u32,
    /// Seconds to wait for a free connection before failing.
    #[serde(default = "default_acquire_timeout")]
    pub acquire_timeout: u64,
    /// Seconds an idle connection stays open.
    #[serde(default = "default_idle_timeout")]
    pub idle_timeout: u64,
}

impl Default for PoolConfig {
    /// Every key at its default.
    fn default() -> Self {
        Self {
            max: default_max(),
            min: 0,
            acquire_timeout: default_acquire_timeout(),
            idle_timeout: default_idle_timeout(),
        }
    }
}

/// Default for [`PoolConfig::max`].
fn default_max() -> u32 {
    10
}

/// Default for [`PoolConfig::acquire_timeout`].
fn default_acquire_timeout() -> u64 {
    30
}

/// Default for [`PoolConfig::idle_timeout`].
fn default_idle_timeout() -> u64 {
    600
}

/// A connection file, after the run filled in its references. Its `Debug`
/// hides the password.
#[derive(Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Connection {
    /// Name of the connection (its file name); set by the run.
    #[serde(default)]
    pub name: Option<String>,
    /// Kind of database.
    #[serde(rename = "type")]
    pub driver: Driver,
    /// Host name or address of the server. Not used by SQLite; BigQuery's
    /// public API when a bigquery connection leaves it out.
    #[serde(default)]
    pub host: Option<String>,
    /// Port the server listens on; the usual one of the type when left out.
    #[serde(default)]
    pub port: Option<u16>,
    /// Database to use. For SQLite, the database file (relative names start
    /// at the project folder); for BigQuery, the project.
    pub database: String,
    /// User to log in as. Not used by SQLite or BigQuery.
    #[serde(default)]
    pub user: Option<String>,
    /// Password of `user`; for Snowflake a private key (PEM) or access
    /// token, for BigQuery a service account key (JSON) or access token.
    /// Give it as `${secret:NAME}`, never as plain text.
    #[serde(default)]
    pub password: Option<String>,
    /// Whether and how the connection is encrypted. Not used by SQLite.
    #[serde(default)]
    pub sslmode: SslMode,
    /// Driver settings, all given as text: PostgreSQL run-time settings
    /// (`statement_timeout`), SQLite pragmas (`journal_mode`), MySQL and
    /// MariaDB `charset` and `timezone`, SQL Server `application_name` and
    /// `trust_cert` (`"true"` to accept any certificate), ClickHouse
    /// settings (`max_execution_time`), Snowflake `account` (the account
    /// identifier, when the host doesn't start with it), `schema`, `warehouse`
    /// and `role`, BigQuery `dataset` (the dataset unqualified tables are
    /// in) and `location` (where jobs run).
    #[serde(default)]
    pub options: BTreeMap<String, String>,
    /// Connection pool limits.
    #[serde(default)]
    pub pool: PoolConfig,
}

impl fmt::Debug for Connection {
    /// Shows every key but the password, which reads `***` when set.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connection")
            .field("name", &self.name)
            .field("driver", &self.driver)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "***"))
            .field("sslmode", &self.sslmode)
            .field("options", &self.options)
            .field("pool", &self.pool)
            .finish()
    }
}

impl Connection {
    /// How messages name it: `connection "shop"`, or the server address
    /// when it has no name.
    pub fn label(&self) -> String {
        match &self.name {
            Some(n) => format!("connection \"{n}\""),
            None => format!("the {} database \"{}\"", self.driver.name(), self.database),
        }
    }

    /// The server to reach: `host`, trimmed; BigQuery's public API when a
    /// bigquery connection leaves it out.
    pub fn host_name(&self) -> &str {
        match self.host.as_deref().map(str::trim) {
            Some(h) if !h.is_empty() => h,
            _ if self.driver == Driver::Bigquery => BIGQUERY_HOST,
            _ => "",
        }
    }

    /// `host:port`, or the file for SQLite; for messages.
    pub fn address(&self) -> String {
        match self.driver.default_port() {
            None => self.database.clone(),
            Some(p) => format!("{}:{}", self.host_name(), self.port.unwrap_or(p)),
        }
    }
}

/// A node's `connection` key: a name before the run reads the file, the
/// whole connection after.
#[derive(Debug, Clone)]
pub enum ConnectionRef {
    /// Only the name: the definition is being checked outside a run.
    Named(String),
    /// The connection file, read and filled in by the run.
    Resolved(Box<Connection>),
}

impl<'de> Deserialize<'de> for ConnectionRef {
    /// A string is a name; a mapping is a whole connection.
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        /// Visitor telling names from mappings.
        struct RefVisitor;
        impl<'de> Visitor<'de> for RefVisitor {
            type Value = ConnectionRef;

            /// What the key must hold.
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("the name of a connection")
            }

            /// A borrowed name.
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(ConnectionRef::Named(v.to_owned()))
            }

            /// An owned name.
            fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
                Ok(ConnectionRef::Named(v))
            }

            /// A whole connection.
            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
                Connection::deserialize(de::value::MapAccessDeserializer::new(map))
                    .map(|c| ConnectionRef::Resolved(Box::new(c)))
            }
        }
        d.deserialize_any(RefVisitor)
    }
}

impl JsonSchema for ConnectionRef {
    /// Schema name.
    fn schema_name() -> Cow<'static, str> {
        "ConnectionRef".into()
    }

    /// A connection name in files; the run puts the connection itself.
    fn json_schema(generator: &mut SchemaGenerator) -> Schema {
        let whole = generator.subschema_for::<Connection>();
        json_schema!({
            "description": "Name of a connection file in the project's `connections/` folder.",
            "x-smeltd-widget": "connection",
            "anyOf": [
                { "type": "string", "pattern": "^[A-Za-z0-9_][A-Za-z0-9_-]*$" },
                whole
            ]
        })
    }
}
