//! `postgres_cdc`: streams PostgreSQL logical replication changes from a
//! logical replication slot (`test_decoding`) as Debezium-compatible CDC
//! envelopes with durable LSN checkpointing.

use std::collections::BTreeMap;
use std::time::Duration;

use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Map, Value};
use smeltd_core::{Diagnostic, KeyPath};
use sqlx::Row;
use sqlx::postgres::PgPoolOptions;

use super::envelope::{CdcEvent, CdcOp, CdcSource, cdc_schema, events_to_batch};
use crate::checkpoint::CheckpointStore;
use crate::nodes::postgres::not_blank;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Default PostgreSQL port.
const DEFAULT_PG_PORT: u16 = 5432;
/// Default poll interval in milliseconds when continuous.
const DEFAULT_POLL_MS: u64 = 250;
/// Default max changes fetched per SQL poll.
const DEFAULT_BATCH_LIMIT: i32 = 500;

/// Default port `5432`.
const fn default_port() -> u16 {
    DEFAULT_PG_PORT
}

/// Default poll interval `250` ms.
const fn default_poll_ms() -> u64 {
    DEFAULT_POLL_MS
}

/// Default batch limit `500`.
const fn default_batch_limit() -> i32 {
    DEFAULT_BATCH_LIMIT
}

/// Node type marker for `postgres_cdc`.
pub struct PostgresCdc;

/// Config of [`PostgresCdc`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PostgresCdcConfig {
    /// PostgreSQL hostname or IP.
    pub host: String,
    /// PostgreSQL TCP port (default `5432`).
    #[serde(default = "default_port")]
    pub port: u16,
    /// Database name.
    pub database: String,
    /// Login username (must have `REPLICATION` / superuser privilege).
    pub user: String,
    /// Login password.
    #[serde(default)]
    pub password: String,
    /// Logical replication slot name (created automatically if absent).
    pub slot: String,
    /// Optional list of `table` or `schema.table` names to include.
    #[serde(default)]
    pub tables: Option<Vec<String>>,
    /// Keep polling indefinitely for new WAL changes until cancelled or `max_records` is reached.
    #[serde(default)]
    pub continuous: bool,
    /// Optional maximum number of change events to emit before stopping.
    #[serde(default)]
    pub max_records: Option<usize>,
    /// Polling interval in milliseconds when no new changes are available (default `250`).
    #[serde(default = "default_poll_ms")]
    pub poll_interval_ms: u64,
    /// Maximum WAL changes read per `pg_logical_slot_get_changes` call (default `500`).
    #[serde(default = "default_batch_limit")]
    pub batch_limit: i32,
    /// Optional checkpoint key for persisting the last processed LSN.
    #[serde(default)]
    pub checkpoint_key: Option<String>,
}

impl NodeSpec for PostgresCdc {
    const TYPE: &'static str = "postgres_cdc";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "database-zap";
    type Config = PostgresCdcConfig;
    const DESCRIPTION: &'static str = "Streams PostgreSQL logical replication changes (INSERT, UPDATE, DELETE) as Debezium-compatible envelopes.";
    const EXAMPLE: &'static str = r#"- id: pg_changes
  type: postgres_cdc
  host: localhost
  port: 5432
  database: shop
  user: postgres
  password: ${secret:PG_PASS}
  slot: smeltd_orders_slot
  tables: [public.orders]
  continuous: true
  checkpoint_key: pg_orders_cdc
"#;

    /// Validates config and builds the runnable `postgres_cdc` node.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        not_blank("host", &config.host)?;
        not_blank("database", &config.database)?;
        not_blank("user", &config.user)?;
        not_blank("slot", &config.slot)?;
        if config.port == 0 {
            return Err(Diagnostic::error("\"port\" must be between 1 and 65535.")
                .at_path(KeyPath::root().key("port")));
        }
        if config.batch_limit <= 0 {
            return Err(Diagnostic::error("\"batch_limit\" must be at least 1.")
                .at_path(KeyPath::root().key("batch_limit")));
        }
        Ok(Box::new(PgCdcNode { cfg: config }))
    }
}

/// Runnable `postgres_cdc` node.
struct PgCdcNode {
    /// Validated configuration.
    cfg: PostgresCdcConfig,
}

impl Node for PgCdcNode {
    /// Ensures the logical replication slot exists and polls changes as Debezium envelopes.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let url = format!(
                "postgres://{}:{}@{}:{}/{}",
                self.cfg.user, self.cfg.password, self.cfg.host, self.cfg.port, self.cfg.database
            );
            let pool = PgPoolOptions::new()
                .max_connections(2)
                .connect(&url)
                .await
                .map_err(|e| {
                    Diagnostic::error("Could not connect to PostgreSQL for CDC.")
                        .with_detail(e.to_string())
                })?;

            // Create logical replication slot using built-in `test_decoding` plugin if absent.
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)",
            )
            .bind(&self.cfg.slot)
            .fetch_one(&pool)
            .await
            .map_err(|e| {
                Diagnostic::error("Could not check PostgreSQL replication slots.")
                    .with_detail(e.to_string())
            })?;

            if !exists {
                sqlx::query("SELECT pg_create_logical_replication_slot($1, 'test_decoding')")
                    .bind(&self.cfg.slot)
                    .execute(&pool)
                    .await
                    .map_err(|e| {
                        Diagnostic::error(format!(
                            "Could not create logical replication slot \"{}\". Ensure wal_level = logical.",
                            self.cfg.slot
                        ))
                        .with_detail(e.to_string())
                    })?;
            }

            let schema = cdc_schema();
            let cp_store = CheckpointStore::from_run_context(&io.env.run);
            let poll_delay = Duration::from_millis(self.cfg.poll_interval_ms.max(25));
            let mut emitted = 0usize;

            loop {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                if self.cfg.max_records.is_some_and(|m| emitted >= m) {
                    break;
                }

                let rows = sqlx::query(
                    "SELECT lsn::text AS lsn, data FROM pg_logical_slot_get_changes($1, NULL, $2)",
                )
                .bind(&self.cfg.slot)
                .bind(self.cfg.batch_limit)
                .fetch_all(&pool)
                .await
                .map_err(|e| {
                    Diagnostic::error("Could not read PostgreSQL logical replication changes.")
                        .with_detail(e.to_string())
                })?;

                let mut events = Vec::new();
                let mut last_lsn: Option<String> = None;

                for row in &rows {
                    let lsn: String = row.try_get("lsn").unwrap_or_default();
                    let data: String = row.try_get("data").unwrap_or_default();
                    last_lsn = Some(lsn.clone());

                    let Some(event) = parse_test_decoding_line(&self.cfg.database, &lsn, &data)
                    else {
                        continue;
                    };
                    if !matches_table_filter(
                        self.cfg.tables.as_deref(),
                        event.source.schema.as_deref(),
                        &event.source.table,
                    ) {
                        continue;
                    }
                    events.push(event);
                    if let Some(limit) = self.cfg.max_records
                        && emitted + events.len() >= limit
                    {
                        break;
                    }
                }

                if !events.is_empty() {
                    emitted += events.len();
                    let batch = events_to_batch(&schema, &events)?;
                    if !io.output.send(batch).await {
                        break;
                    }
                }

                if let (Some(key), Some(lsn)) = (&self.cfg.checkpoint_key, &last_lsn) {
                    let mut state = BTreeMap::new();
                    state.insert("lsn".to_string(), Value::String(lsn.clone()));
                    state.insert("slot".to_string(), Value::String(self.cfg.slot.clone()));
                    cp_store.save(key, state).map_err(|e| {
                        Diagnostic::error(format!(
                            "Could not save Postgres CDC checkpoint \"{key}\"."
                        ))
                        .with_detail(e.to_string())
                    })?;
                }

                if !self.cfg.continuous && rows.is_empty() {
                    break;
                }
                if rows.is_empty() {
                    tokio::select! {
                        () = io.env.cancel.cancelled() => break,
                        () = tokio::time::sleep(poll_delay) => {}
                    }
                }
            }

            pool.close().await;
            Ok(())
        })
    }
}

/// Returns `true` when `schema.table` (or `table`) matches the optional `tables` filter.
pub(crate) fn matches_table_filter(
    filter: Option<&[String]>,
    schema: Option<&str>,
    table: &str,
) -> bool {
    let Some(allowed) = filter else {
        return true;
    };
    if allowed.is_empty() {
        return true;
    }
    let qualified = match schema {
        Some(s) if !s.is_empty() => format!("{s}.{table}"),
        _ => table.to_string(),
    };
    allowed.iter().any(|t| t == table || t == &qualified)
}

/// Parses one `test_decoding` change line into a Debezium-compatible [`CdcEvent`].
///
/// Format emitted by PostgreSQL's built-in `test_decoding` plugin:
/// - `table public.orders: INSERT: id[integer]:1 city[text]:'Jakarta'`
/// - `table public.orders: UPDATE: old-key: id[integer]:1 new-tuple: id[integer]:1 city[text]:'Bandung'`
/// - `table public.orders: UPDATE: id[integer]:1 city[text]:'Bandung'`
/// - `table public.orders: DELETE: id[integer]:1`
///
/// Transaction markers (`BEGIN ...`, `COMMIT ...`) return `None`.
pub(crate) fn parse_test_decoding_line(database: &str, lsn: &str, line: &str) -> Option<CdcEvent> {
    let rest = line.strip_prefix("table ")?;
    let (table_part, after_table) = rest.split_once(": ")?;
    let (op_word, payload) = after_table.split_once(": ")?;

    let (schema, table) = match table_part.split_once('.') {
        Some((s, t)) => (Some(s.to_string()), t.to_string()),
        None => (None, table_part.to_string()),
    };

    let (op, before, after) = match op_word {
        "INSERT" => (CdcOp::Create, None, Some(parse_pg_columns(payload))),
        "DELETE" => (CdcOp::Delete, Some(parse_pg_columns(payload)), None),
        "UPDATE" => {
            if let Some(after_old) = payload.strip_prefix("old-key: ") {
                if let Some((old_part, new_part)) = after_old.split_once(" new-tuple: ") {
                    (
                        CdcOp::Update,
                        Some(parse_pg_columns(old_part)),
                        Some(parse_pg_columns(new_part)),
                    )
                } else {
                    (CdcOp::Update, None, Some(parse_pg_columns(payload)))
                }
            } else {
                (CdcOp::Update, None, Some(parse_pg_columns(payload)))
            }
        }
        _ => return None,
    };

    let ts_ms = chrono::Utc::now().timestamp_millis();
    Some(CdcEvent {
        op,
        before,
        after,
        source: CdcSource {
            connector: "postgresql".to_string(),
            db: database.to_string(),
            schema,
            table,
            ts_ms,
            lsn: Some(lsn.to_string()),
            file: None,
            pos: None,
        },
        ts_ms,
    })
}

/// Parses `col[type]:val` tokens from a `test_decoding` tuple string.
fn parse_pg_columns(input: &str) -> Map<String, Value> {
    let mut map = Map::new();
    let bytes = input.as_bytes();
    let mut i = 0;

    while i < bytes.len() {
        while i < bytes.len() && bytes[i] == b' ' {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }

        // Column name up to '['
        let name_start = i;
        while i < bytes.len() && bytes[i] != b'[' {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let col_name = input[name_start..i].trim().trim_matches('"').to_string();

        // Skip type up to "]:"
        i += 1; // skip '['
        let type_start = i;
        while i < bytes.len() && bytes[i] != b']' {
            i += 1;
        }
        let col_type = if i < bytes.len() {
            &input[type_start..i]
        } else {
            ""
        };
        if i + 1 >= bytes.len() || bytes[i + 1] != b':' {
            break;
        }
        i += 2; // skip "]:"

        // Value: either single-quoted string (with '' escapes) or unquoted token.
        let val = if i < bytes.len() && bytes[i] == b'\'' {
            i += 1; // opening quote
            let mut s = String::new();
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        s.push('\'');
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    let ch = input[i..].chars().next().unwrap_or('\0');
                    s.push(ch);
                    i += ch.len_utf8();
                }
            }
            Value::String(s)
        } else {
            let val_start = i;
            while i < bytes.len() && bytes[i] != b' ' {
                i += 1;
            }
            let raw = &input[val_start..i];
            parse_unquoted_pg_value(raw, col_type)
        };

        map.insert(col_name, val);
    }

    map
}

/// Converts an unquoted `test_decoding` value token into a typed JSON [`Value`].
fn parse_unquoted_pg_value(raw: &str, col_type: &str) -> Value {
    if raw == "null" {
        return Value::Null;
    }
    if col_type == "boolean" {
        return match raw {
            "true" | "t" => Value::Bool(true),
            "false" | "f" => Value::Bool(false),
            _ => Value::String(raw.to_string()),
        };
    }
    if let Ok(n) = raw.parse::<i64>() {
        return Value::Number(n.into());
    }
    if let Ok(f) = raw.parse::<f64>()
        && let Some(num) = serde_json::Number::from_f64(f)
    {
        return Value::Number(num);
    }
    Value::String(raw.to_string())
}
