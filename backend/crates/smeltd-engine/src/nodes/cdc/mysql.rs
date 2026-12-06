//! `mysql_cdc`: streams MySQL / MariaDB row-based binlog changes (`INSERT`,
//! `UPDATE`, `DELETE`) via the replication protocol (`mysql_cdc` crate) as
//! Debezium-compatible CDC envelopes with durable `(file, pos)` checkpointing.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use mysql_cdc::binlog_client::BinlogClient;
use mysql_cdc::binlog_options::BinlogOptions;
use mysql_cdc::events::binlog_event::BinlogEvent;
use mysql_cdc::events::row_events::mysql_value::MySqlValue;
use mysql_cdc::events::row_events::row_data::RowData;
use mysql_cdc::events::table_map_event::TableMapEvent;
use mysql_cdc::replica_options::ReplicaOptions;
use mysql_cdc::ssl_mode::SslMode;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Map, Value};
use smeltd_core::{Diagnostic, KeyPath};
use tokio::sync::mpsc;

use super::envelope::{CdcEvent, CdcOp, CdcSource, cdc_schema, events_to_batch};
use super::postgres::matches_table_filter;
use crate::checkpoint::CheckpointStore;
use crate::nodes::postgres::not_blank;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Default MySQL TCP port.
const DEFAULT_MYSQL_PORT: u16 = 3306;
/// Default unique replication server ID.
const DEFAULT_SERVER_ID: u32 = 54321;
/// Default idle timeout in ms when `continuous` is `false`.
const DEFAULT_IDLE_MS: u64 = 1500;

/// Default port `3306`.
const fn default_port() -> u16 {
    DEFAULT_MYSQL_PORT
}

/// Default server ID `54321`.
const fn default_server_id() -> u32 {
    DEFAULT_SERVER_ID
}

/// Default idle timeout `1500` ms.
const fn default_idle_ms() -> u64 {
    DEFAULT_IDLE_MS
}

/// Starting binlog position policy when no saved checkpoint exists.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum BinlogStart {
    /// Start from the earliest available binlog file (`BinlogOptions::from_start()`).
    #[default]
    Start,
    /// Start from the current end of the master binlog (`BinlogOptions::from_end()`).
    End,
}

/// Node type marker for `mysql_cdc`.
pub struct MysqlCdc;

/// Config of [`MysqlCdc`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MysqlCdcConfig {
    /// MySQL hostname or IP.
    pub host: String,
    /// MySQL TCP port (default `3306`).
    #[serde(default = "default_port")]
    pub port: u16,
    /// Replication username (requires `REPLICATION SLAVE`, `REPLICATION CLIENT`).
    pub user: String,
    /// Replication password.
    #[serde(default)]
    pub password: String,
    /// Unique MySQL replica server ID (default `54321`).
    #[serde(default = "default_server_id")]
    pub server_id: u32,
    /// Starting position when no checkpoint exists (`start` or `end`, default `start`).
    #[serde(default)]
    pub start_from: BinlogStart,
    /// Optional list of `table` or `db.table` names to include.
    #[serde(default)]
    pub tables: Option<Vec<String>>,
    /// Keep streaming indefinitely until cancelled or `max_records` is reached.
    #[serde(default)]
    pub continuous: bool,
    /// Optional maximum number of change events to emit before stopping.
    #[serde(default)]
    pub max_records: Option<usize>,
    /// Idle timeout in ms for non-continuous runs (default `1500`).
    #[serde(default = "default_idle_ms")]
    pub idle_timeout_ms: u64,
    /// Optional checkpoint key for persisting `(file, pos)` across restarts.
    #[serde(default)]
    pub checkpoint_key: Option<String>,
}

impl NodeSpec for MysqlCdc {
    const TYPE: &'static str = "mysql_cdc";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "database-zap";
    type Config = MysqlCdcConfig;
    const DESCRIPTION: &'static str = "Streams MySQL/MariaDB row-based binlog changes (INSERT, UPDATE, DELETE) as Debezium-compatible envelopes.";
    const EXAMPLE: &'static str = r#"- id: mysql_changes
  type: mysql_cdc
  host: localhost
  port: 3306
  user: repl
  password: ${secret:MYSQL_PASS}
  server_id: 54321
  tables: [shop.orders]
  continuous: true
  checkpoint_key: mysql_orders_cdc
"#;

    /// Validates config and builds the runnable `mysql_cdc` node.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        not_blank("host", &config.host)?;
        not_blank("user", &config.user)?;
        if config.port == 0 {
            return Err(Diagnostic::error("\"port\" must be between 1 and 65535.")
                .at_path(KeyPath::root().key("port")));
        }
        if config.server_id == 0 {
            return Err(Diagnostic::error("\"server_id\" must be at least 1.")
                .at_path(KeyPath::root().key("server_id")));
        }
        Ok(Box::new(MysqlCdcNode { cfg: config }))
    }
}

/// One decoded MySQL binlog change along with its checkpoint cursor.
struct DecodedEvent {
    /// Debezium-compatible event.
    event: CdcEvent,
    /// Binlog filename at or after this event.
    file: String,
    /// Next binlog byte offset after this event.
    pos: u64,
}

/// Runnable `mysql_cdc` node.
struct MysqlCdcNode {
    /// Validated configuration.
    cfg: MysqlCdcConfig,
}

impl Node for MysqlCdcNode {
    /// Spawns a blocking binlog reader thread and streams Debezium envelopes downstream.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let cp_store = CheckpointStore::from_run_context(&io.env.run);
            let saved_pos: Option<(String, u32)> = match &self.cfg.checkpoint_key {
                Some(key) => cp_store
                    .load(key)
                    .map_err(|e| {
                        Diagnostic::error(format!("Could not load MySQL CDC checkpoint \"{key}\"."))
                            .with_detail(e.to_string())
                    })?
                    .and_then(|cp| {
                        let file = cp.get_str("file")?.to_string();
                        let pos = u32::try_from(cp.get_u64("pos")?).ok()?;
                        Some((file, pos))
                    }),
                None => None,
            };

            let (tx, mut rx) = mpsc::channel::<Result<DecodedEvent, String>>(256);
            let cfg = self.cfg.clone();
            let cancel = io.env.cancel.clone();

            let reader_handle = tokio::task::spawn_blocking(move || {
                run_binlog_reader(cfg, saved_pos, tx, cancel);
            });

            let schema = cdc_schema();
            let mut emitted = 0usize;
            let idle = Duration::from_millis(self.cfg.idle_timeout_ms.max(100));

            loop {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                if self.cfg.max_records.is_some_and(|m| emitted >= m) {
                    break;
                }

                let next = if self.cfg.continuous {
                    tokio::select! {
                        () = io.env.cancel.cancelled() => break,
                        item = rx.recv() => item,
                    }
                } else {
                    tokio::select! {
                        () = io.env.cancel.cancelled() => break,
                        () = tokio::time::sleep(idle) => break,
                        item = rx.recv() => item,
                    }
                };

                match next {
                    Some(Ok(decoded)) => {
                        emitted += 1;
                        let batch = events_to_batch(&schema, &[decoded.event])?;
                        if !io.output.send(batch).await {
                            break;
                        }
                        if let Some(key) = &self.cfg.checkpoint_key {
                            let mut state = BTreeMap::new();
                            state.insert("file".to_string(), Value::String(decoded.file));
                            state.insert("pos".to_string(), serde_json::json!(decoded.pos));
                            cp_store.save(key, state).map_err(|e| {
                                Diagnostic::error(format!(
                                    "Could not save MySQL CDC checkpoint \"{key}\"."
                                ))
                                .with_detail(e.to_string())
                            })?;
                        }
                    }
                    Some(Err(err_msg)) => {
                        return Err(Diagnostic::error("MySQL binlog replication error.")
                            .with_detail(err_msg));
                    }
                    None => break,
                }
            }

            drop(rx);
            let _ = tokio::time::timeout(Duration::from_millis(200), reader_handle).await;
            Ok(())
        })
    }
}

/// Blocking loop that drives `mysql_cdc::BinlogClient` and forwards matching row events.
fn run_binlog_reader(
    cfg: MysqlCdcConfig,
    saved_pos: Option<(String, u32)>,
    tx: mpsc::Sender<Result<DecodedEvent, String>>,
    cancel: tokio_util::sync::CancellationToken,
) {
    let binlog = match saved_pos {
        Some((file, pos)) => BinlogOptions::from_position(file, pos),
        None => match cfg.start_from {
            BinlogStart::Start => BinlogOptions::from_start(),
            BinlogStart::End => BinlogOptions::from_end(),
        },
    };

    let options = ReplicaOptions {
        hostname: cfg.host,
        port: cfg.port,
        username: cfg.user,
        password: cfg.password,
        server_id: cfg.server_id,
        blocking: cfg.continuous,
        ssl_mode: SslMode::Disabled,
        binlog,
        ..Default::default()
    };

    let mut client = BinlogClient::new(options);
    let stream = match client.replicate() {
        Ok(s) => s,
        Err(e) => {
            let _ = tx.blocking_send(Err(format!("{e:?}")));
            return;
        }
    };

    let mut current_file = String::new();
    let mut table_maps: HashMap<u64, TableMapEvent> = HashMap::new();

    for item in stream {
        if cancel.is_cancelled() || tx.is_closed() {
            break;
        }
        let (header, event) = match item {
            Ok(pair) => pair,
            Err(e) => {
                let _ = tx.blocking_send(Err(format!("{e:?}")));
                break;
            }
        };

        let next_pos = u64::from(header.next_event_position);
        let ts_ms = i64::from(header.timestamp) * 1000;

        match event {
            BinlogEvent::RotateEvent(rot) => {
                current_file = rot.binlog_filename;
            }
            BinlogEvent::TableMapEvent(tm) => {
                table_maps.insert(tm.table_id, tm);
            }
            BinlogEvent::WriteRowsEvent(ev) => {
                let Some(tm) = table_maps.get(&ev.table_id) else {
                    continue;
                };
                if !matches_table_filter(
                    cfg.tables.as_deref(),
                    Some(&tm.database_name),
                    &tm.table_name,
                ) {
                    continue;
                }
                for row in &ev.rows {
                    let after = row_to_map(tm, row);
                    let cdc = make_event(
                        CdcOp::Create,
                        None,
                        Some(after),
                        tm,
                        &current_file,
                        next_pos,
                        ts_ms,
                    );
                    if tx
                        .blocking_send(Ok(DecodedEvent {
                            event: cdc,
                            file: current_file.clone(),
                            pos: next_pos,
                        }))
                        .is_err()
                    {
                        return;
                    }
                }
            }
            BinlogEvent::UpdateRowsEvent(ev) => {
                let Some(tm) = table_maps.get(&ev.table_id) else {
                    continue;
                };
                if !matches_table_filter(
                    cfg.tables.as_deref(),
                    Some(&tm.database_name),
                    &tm.table_name,
                ) {
                    continue;
                }
                for row in &ev.rows {
                    let before = row_to_map(tm, &row.before_update);
                    let after = row_to_map(tm, &row.after_update);
                    let cdc = make_event(
                        CdcOp::Update,
                        Some(before),
                        Some(after),
                        tm,
                        &current_file,
                        next_pos,
                        ts_ms,
                    );
                    if tx
                        .blocking_send(Ok(DecodedEvent {
                            event: cdc,
                            file: current_file.clone(),
                            pos: next_pos,
                        }))
                        .is_err()
                    {
                        return;
                    }
                }
            }
            BinlogEvent::DeleteRowsEvent(ev) => {
                let Some(tm) = table_maps.get(&ev.table_id) else {
                    continue;
                };
                if !matches_table_filter(
                    cfg.tables.as_deref(),
                    Some(&tm.database_name),
                    &tm.table_name,
                ) {
                    continue;
                }
                for row in &ev.rows {
                    let before = row_to_map(tm, row);
                    let cdc = make_event(
                        CdcOp::Delete,
                        Some(before),
                        None,
                        tm,
                        &current_file,
                        next_pos,
                        ts_ms,
                    );
                    if tx
                        .blocking_send(Ok(DecodedEvent {
                            event: cdc,
                            file: current_file.clone(),
                            pos: next_pos,
                        }))
                        .is_err()
                    {
                        return;
                    }
                }
            }
            _ => {}
        }
    }
}

/// Builds a Debezium-compatible [`CdcEvent`] for a MySQL binlog row change.
fn make_event(
    op: CdcOp,
    before: Option<Map<String, Value>>,
    after: Option<Map<String, Value>>,
    tm: &TableMapEvent,
    file: &str,
    pos: u64,
    ts_ms: i64,
) -> CdcEvent {
    CdcEvent {
        op,
        before,
        after,
        source: CdcSource {
            connector: "mysql".to_string(),
            db: tm.database_name.clone(),
            schema: None,
            table: tm.table_name.clone(),
            ts_ms,
            lsn: None,
            file: (!file.is_empty()).then(|| file.to_string()),
            pos: Some(pos),
        },
        ts_ms,
    }
}

/// Converts a MySQL binlog [`RowData`] into a JSON object map using column names
/// from `TableMetadata` when available (or `col_0`, `col_1`, ... otherwise).
fn row_to_map(tm: &TableMapEvent, row: &RowData) -> Map<String, Value> {
    let col_names: Option<&Vec<String>> = tm
        .table_metadata
        .as_ref()
        .and_then(|m| m.column_names.as_ref());

    let mut map = Map::with_capacity(row.cells.len());
    for (idx, cell) in row.cells.iter().enumerate() {
        let name = col_names
            .and_then(|names| names.get(idx))
            .cloned()
            .unwrap_or_else(|| format!("col_{idx}"));
        let val = match cell {
            None => Value::Null,
            Some(v) => mysql_value_to_json(v),
        };
        map.insert(name, val);
    }
    map
}

/// Converts a [`MySqlValue`] into its JSON [`Value`] representation.
pub(crate) fn mysql_value_to_json(val: &MySqlValue) -> Value {
    match val {
        MySqlValue::TinyInt(n) => Value::Number((*n).into()),
        MySqlValue::SmallInt(n) => Value::Number((*n).into()),
        MySqlValue::MediumInt(n) | MySqlValue::Int(n) | MySqlValue::Enum(n) => {
            Value::Number((*n).into())
        }
        MySqlValue::BigInt(n) | MySqlValue::Set(n) | MySqlValue::Timestamp(n) => {
            Value::Number((*n).into())
        }
        MySqlValue::Year(n) => Value::Number((*n).into()),
        MySqlValue::Float(f) => {
            serde_json::Number::from_f64(f64::from(*f)).map_or(Value::Null, Value::Number)
        }
        MySqlValue::Double(d) => {
            serde_json::Number::from_f64(*d).map_or(Value::Null, Value::Number)
        }
        MySqlValue::Decimal(s) | MySqlValue::String(s) => Value::String(s.clone()),
        MySqlValue::Bit(bits) => Value::Array(bits.iter().map(|b| Value::Bool(*b)).collect()),
        MySqlValue::Blob(bytes) => match std::str::from_utf8(bytes) {
            Ok(s) => Value::String(s.to_string()),
            Err(_) => Value::String(hex::encode(bytes)),
        },
        MySqlValue::Date(d) => Value::String(format!("{:04}-{:02}-{:02}", d.year, d.month, d.day)),
        MySqlValue::Time(t) => Value::String(format!(
            "{:02}:{:02}:{:02}.{:03}",
            t.hour, t.minute, t.second, t.millis
        )),
        MySqlValue::DateTime(dt) => Value::String(format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
            dt.year, dt.month, dt.day, dt.hour, dt.minute, dt.second, dt.millis
        )),
    }
}
