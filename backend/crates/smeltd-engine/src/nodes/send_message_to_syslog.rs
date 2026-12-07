//! `send_message_to_syslog`: sends RFC 3164 Syslog datagrams over UDP for each
//! incoming record using the message text from `message_field`.
//!
//! ```yaml
//! - id: log_syslog
//!   type: send_message_to_syslog
//!   host: 127.0.0.1
//!   port: 514
//!   message_field: msg
//! ```

use arrow_cast::display::array_value_to_string;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use tokio::net::UdpSocket;

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct SendMessageToSyslog;

/// Config of [`SendMessageToSyslog`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SendMessageToSyslogConfig {
    /// Target Syslog server hostname or IP.
    pub host: String,
    /// Target Syslog UDP port (default `514`).
    #[serde(default = "default_port")]
    pub port: u16,
    /// Input column containing the message text to send.
    pub message_field: String,
    /// RFC 3164 facility code `0..=23` (default `1` = user-level).
    #[serde(default = "default_facility")]
    pub facility: u8,
    /// RFC 3164 severity code `0..=7` (default `6` = informational).
    #[serde(default = "default_severity")]
    pub severity: u8,
    /// Application tag included in the Syslog header (default `"smeltd"`).
    #[serde(default = "default_tag")]
    pub tag: String,
}

/// Default Syslog UDP port `514`.
fn default_port() -> u16 {
    514
}

/// Default facility `1` (user-level).
fn default_facility() -> u8 {
    1
}

/// Default severity `6` (informational).
fn default_severity() -> u8 {
    6
}

/// Default application tag `"smeltd"`.
fn default_tag() -> String {
    "smeltd".to_string()
}

impl NodeSpec for SendMessageToSyslog {
    const TYPE: &'static str = "send_message_to_syslog";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "radio";
    type Config = SendMessageToSyslogConfig;
    const DESCRIPTION: &'static str =
        "Sends one RFC 3164 Syslog UDP datagram per incoming record from `message_field`.";
    const EXAMPLE: &'static str = r#"- id: log_syslog
  type: send_message_to_syslog
  host: 127.0.0.1
  port: 514
  message_field: msg
"#;

    /// Validates `host`, `message_field`, `facility`, and `severity`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.host.trim().is_empty() {
            return Err(
                Diagnostic::error("`host` must not be blank.").at_path(KeyPath::root().key("host"))
            );
        }
        if config.message_field.trim().is_empty() {
            return Err(Diagnostic::error("`message_field` must not be blank.")
                .at_path(KeyPath::root().key("message_field")));
        }
        if config.facility > 23 {
            return Err(Diagnostic::error("`facility` must be in `0..=23`.")
                .at_path(KeyPath::root().key("facility")));
        }
        if config.severity > 7 {
            return Err(Diagnostic::error("`severity` must be in `0..=7`.")
                .at_path(KeyPath::root().key("severity")));
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Formats an RFC 3164 Syslog packet `<PRI>TAG: MSG`.
pub(crate) fn format_syslog_packet(facility: u8, severity: u8, tag: &str, msg: &str) -> String {
    let pri = u16::from(facility) * 8 + u16::from(severity);
    format!("<{pri}>{tag}: {msg}")
}

/// Runnable `send_message_to_syslog` node.
struct Runner {
    /// Validated config.
    config: SendMessageToSyslogConfig,
}

impl Node for Runner {
    /// Sends one UDP Syslog packet per record and forwards batches downstream.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let sock = UdpSocket::bind("0.0.0.0:0")
                .await
                .map_err(|e| Diagnostic::error(format!("Cannot bind UDP socket: {e}")))?;
            let target = format!("{}:{}", self.config.host, self.config.port);

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let idx = batch
                    .schema()
                    .index_of(&self.config.message_field)
                    .map_err(|_| {
                        Diagnostic::error(format!(
                            "Column \"{}\" not found in input.",
                            self.config.message_field
                        ))
                    })?;
                let col = batch.column(idx);
                for row in 0..batch.num_rows() {
                    if col.is_null(row) {
                        continue;
                    }
                    let msg = array_value_to_string(col, row).unwrap_or_default();
                    let pkt = format_syslog_packet(
                        self.config.facility,
                        self.config.severity,
                        &self.config.tag,
                        &msg,
                    );
                    sock.send_to(pkt.as_bytes(), &target).await.map_err(|e| {
                        Diagnostic::error(format!("Syslog UDP send to {target} failed: {e}"))
                    })?;
                }
                if !io.output.send(batch).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn sends_syslog_datagram_over_loopback_udp() {
        let recv_sock = UdpSocket::bind("127.0.0.1:0").await.expect("bind");
        let port = recv_sock.local_addr().expect("addr").port();

        let schema = Arc::new(Schema::new(vec![Field::new("msg", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec!["pipeline started"]))],
        )
        .expect("batch");

        let cfg: SendMessageToSyslogConfig = config(json!({
            "host": "127.0.0.1",
            "port": port,
            "message_field": "msg",
            "facility": 1,
            "severity": 6,
            "tag": "smeltd"
        }));
        collect(SendMessageToSyslog::build(cfg).expect("build"), vec![batch])
            .await
            .expect("run");

        let mut buf = [0u8; 256];
        let (n, _) = recv_sock.recv_from(&mut buf).await.expect("recv");
        assert_eq!(&buf[..n], b"<14>smeltd: pipeline started");
    }
}
