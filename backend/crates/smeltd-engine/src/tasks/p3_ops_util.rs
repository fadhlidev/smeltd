//! Operational, messaging, mail-validation, and file-result workflow tasks:
//! `mail_validator`, `copy_or_move_result_filenames`, `display_msgbox_info`,
//! `send_snmp_trap`, `send_nagios_passive_check`, and `kafka_offset`.

use rskafka::client::ClientBuilder;
use rskafka::client::partition::OffsetAt;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use tokio::net::UdpSocket;

use super::file_mgmt::{compile_glob, resolve_local, yes};
use super::handed_on;
use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// Validates that a required string config field is non-blank.
fn require_non_blank(val: &str, field: &str) -> Result<(), Diagnostic> {
    if val.trim().is_empty() {
        return Err(Diagnostic::error(format!("`{field}` must not be blank."))
            .at_path(KeyPath::root().key(field)));
    }
    Ok(())
}

// =========================================================================
// 1. mail_validator (Workflow Task)
// =========================================================================

/// `mail_validator`: validates an email address format (and optional allowed domains).
pub struct MailValidatorTask;

/// Config of [`MailValidatorTask`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MailValidatorTaskConfig {
    /// Email address to validate.
    pub email: String,
    /// Optional list of allowed domains (case-insensitive).
    #[serde(default)]
    pub allowed_domains: Vec<String>,
}

impl TaskSpec for MailValidatorTask {
    const TYPE: &'static str = "mail_validator";
    const CATEGORY: Category = Category::Mail;
    const ICON: &'static str = "mail-check";
    type Config = MailValidatorTaskConfig;
    const DESCRIPTION: &'static str =
        "Validates an email address against RFC syntax rules and optional allowed domains.";
    const EXAMPLE: &'static str = r#"- id: check_email
  type: mail_validator
  email: alerts@example.com
"#;

    /// Validates that `email` is non-blank.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        require_non_blank(&c.email, "email")?;
        Ok(Box::new(MailValidatorRunner(c)))
    }
}

/// Runnable form of [`MailValidatorTask`].
struct MailValidatorRunner(MailValidatorTaskConfig);

/// Validates basic RFC 5322 email syntax and returns the domain portion.
fn parse_email_domain(addr: &str) -> Result<&str, Diagnostic> {
    let trimmed = addr.trim();
    let Some((local, domain)) = trimmed.split_once('@') else {
        return Err(Diagnostic::error(format!(
            "Invalid email address `{addr}`: missing `@`."
        )));
    };
    if local.is_empty()
        || domain.is_empty()
        || domain.contains('@')
        || !domain.contains('.')
        || domain.starts_with('.')
        || domain.ends_with('.')
        || trimmed.chars().any(char::is_whitespace)
    {
        return Err(Diagnostic::error(format!(
            "Invalid email address `{addr}`."
        )));
    }
    Ok(domain)
}

impl Task for MailValidatorRunner {
    /// Validates `email` syntax and checks optional domain allowlist.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            let domain = parse_email_domain(&cfg.email)?;
            if !cfg.allowed_domains.is_empty() {
                let dom = domain.to_ascii_lowercase();
                let ok = cfg
                    .allowed_domains
                    .iter()
                    .any(|d| d.trim().to_ascii_lowercase() == dom);
                if !ok {
                    return Err(Diagnostic::error(format!(
                        "Email domain `{dom}` is not in `allowed_domains`."
                    )));
                }
            }
            Ok(handed_on(&cx))
        })
    }
}

// =========================================================================
// 2. copy_or_move_result_filenames
// =========================================================================

/// File operation for [`CopyOrMoveResultFilenames`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ResultFileAction {
    /// Copy each result file into `destination_folder` (default).
    #[default]
    Copy,
    /// Move each result file into `destination_folder`.
    Move,
}

/// `copy_or_move_result_filenames`: copies or moves filenames from the previous task's result.
pub struct CopyOrMoveResultFilenames;

/// Config of [`CopyOrMoveResultFilenames`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CopyOrMoveResultFilenamesConfig {
    /// Destination directory path.
    pub destination_folder: String,
    /// Operation (`copy` or `move`; default `copy`).
    #[serde(default)]
    pub action: ResultFileAction,
    /// Optional filename glob filter (e.g. `*.csv`).
    #[serde(default)]
    pub pattern: Option<String>,
    /// Overwrite existing destination files (default `true`).
    #[serde(default = "yes")]
    pub overwrite: bool,
}

impl TaskSpec for CopyOrMoveResultFilenames {
    const TYPE: &'static str = "copy_or_move_result_filenames";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "folder-input";
    type Config = CopyOrMoveResultFilenamesConfig;
    const DESCRIPTION: &'static str = "Copies or moves all filenames carried in the previous task result into a destination folder.";
    const EXAMPLE: &'static str = r#"- id: archive_results
  type: copy_or_move_result_filenames
  destination_folder: archive
  action: copy
  pattern: "*.csv"
"#;

    /// Validates `destination_folder` and optional `pattern` glob.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        require_non_blank(&c.destination_folder, "destination_folder")?;
        compile_glob(c.pattern.as_deref(), "pattern")?;
        Ok(Box::new(CopyMoveResultRunner(c)))
    }
}

/// Runnable form of [`CopyOrMoveResultFilenames`].
struct CopyMoveResultRunner(CopyOrMoveResultFilenamesConfig);

impl Task for CopyMoveResultRunner {
    /// Iterates `cx.previous.files` and copies or moves matching files into `destination_folder`.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            let dest_dir = resolve_local(&cx, &cfg.destination_folder, "destination_folder")?;
            std::fs::create_dir_all(&dest_dir).map_err(|e| {
                Diagnostic::error(format!(
                    "Failed to create destination folder `{}`: {e}",
                    dest_dir.display()
                ))
            })?;
            let matcher = compile_glob(cfg.pattern.as_deref(), "pattern")?;
            let mut out = handed_on(&cx);
            let mut new_files = Vec::new();
            for src in &cx.previous.files {
                let Some(fname) = src.file_name() else {
                    continue;
                };
                if let Some(ref m) = matcher
                    && !m.is_match(fname)
                {
                    continue;
                }
                let dst = dest_dir.join(fname);
                if dst.exists() && !cfg.overwrite {
                    return Err(Diagnostic::error(format!(
                        "Destination `{}` already exists and `overwrite` is false.",
                        dst.display()
                    )));
                }
                match cfg.action {
                    ResultFileAction::Copy => {
                        std::fs::copy(src, &dst).map_err(|e| {
                            Diagnostic::error(format!(
                                "Failed to copy `{}` to `{}`: {e}",
                                src.display(),
                                dst.display()
                            ))
                        })?;
                    }
                    ResultFileAction::Move => {
                        if std::fs::rename(src, &dst).is_err() {
                            std::fs::copy(src, &dst).map_err(|e| {
                                Diagnostic::error(format!(
                                    "Failed to move `{}` to `{}`: {e}",
                                    src.display(),
                                    dst.display()
                                ))
                            })?;
                            let _ = std::fs::remove_file(src);
                        }
                    }
                }
                new_files.push(dst);
            }
            out.files = new_files;
            Ok(out)
        })
    }
}

// =========================================================================
// 3. display_msgbox_info
// =========================================================================

/// `display_msgbox_info`: logs a structured informational message box entry in headless execution.
pub struct DisplayMsgboxInfo;

/// Config of [`DisplayMsgboxInfo`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DisplayMsgboxInfoConfig {
    /// Message box title.
    pub title: String,
    /// Message body text.
    pub body: String,
}

impl TaskSpec for DisplayMsgboxInfo {
    const TYPE: &'static str = "display_msgbox_info";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "message-square-text";
    type Config = DisplayMsgboxInfoConfig;
    const DESCRIPTION: &'static str =
        "Emits a structured informational message (title and body) to the workflow run log.";
    const EXAMPLE: &'static str = r#"- id: notify
  type: display_msgbox_info
  title: Pipeline Complete
  body: All daily partitions finished successfully.
"#;

    /// Validates non-blank `title` and `body`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        require_non_blank(&c.title, "title")?;
        require_non_blank(&c.body, "body")?;
        Ok(Box::new(MsgboxRunner(c)))
    }
}

/// Runnable form of [`DisplayMsgboxInfo`].
struct MsgboxRunner(DisplayMsgboxInfoConfig);

impl Task for MsgboxRunner {
    /// Emits a `tracing::info!` event and hands on the previous result.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            tracing::info!(title = %cfg.title, body = %cfg.body, "workflow message box");
            Ok(handed_on(&cx))
        })
    }
}

// =========================================================================
// 4. send_snmp_trap
// =========================================================================

/// `send_snmp_trap`: sends a BER-encoded SNMPv2c Trap PDU over UDP.
pub struct SendSnmpTrap;

/// Config of [`SendSnmpTrap`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SendSnmpTrapConfig {
    /// Target SNMP manager host or IP.
    pub host: String,
    /// Target UDP port (default `162`).
    #[serde(default = "default_snmp_port")]
    pub port: u16,
    /// SNMPv2c community string (default `"public"`).
    #[serde(default = "default_community")]
    pub community: String,
    /// Enterprise/Trap OID in dotted notation (e.g. `1.3.6.1.4.1.99999.1`).
    pub oid: String,
    /// Informational message payload attached as an octet-string varbind.
    pub message: String,
}

/// Default SNMP trap UDP port `162`.
fn default_snmp_port() -> u16 {
    162
}

/// Default SNMP community `"public"`.
fn default_community() -> String {
    "public".to_string()
}

/// Encodes an ASN.1 BER length prefix.
fn ber_len(len: usize, out: &mut Vec<u8>) {
    if len < 0x80 {
        out.push(len as u8);
    } else {
        let mut bytes = Vec::new();
        let mut n = len;
        while n > 0 {
            bytes.push((n & 0xff) as u8);
            n >>= 8;
        }
        bytes.reverse();
        out.push(0x80 | (bytes.len() as u8));
        out.extend_from_slice(&bytes);
    }
}

/// Wraps `content` with a BER `tag` and length.
fn ber_tlv(tag: u8, content: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + content.len());
    out.push(tag);
    ber_len(content.len(), &mut out);
    out.extend_from_slice(content);
    out
}

/// Encodes a dotted OID string into BER Object Identifier content bytes.
fn encode_oid(oid: &str) -> Result<Vec<u8>, Diagnostic> {
    let arcs: Vec<u32> = oid
        .trim()
        .trim_start_matches('.')
        .split('.')
        .map(|s| {
            s.parse::<u32>()
                .map_err(|_| Diagnostic::error(format!("Invalid OID component `{s}` in `{oid}`.")))
        })
        .collect::<Result<_, _>>()?;
    if arcs.len() < 2 {
        return Err(Diagnostic::error(format!(
            "OID `{oid}` must contain at least 2 numeric components."
        )));
    }
    let mut content = vec![(arcs[0] * 40 + arcs[1]) as u8];
    for &arc in &arcs[2..] {
        let mut buf = vec![(arc & 0x7f) as u8];
        let mut v = arc >> 7;
        while v > 0 {
            buf.push(((v & 0x7f) as u8) | 0x80);
            v >>= 7;
        }
        buf.reverse();
        content.extend_from_slice(&buf);
    }
    Ok(ber_tlv(0x06, &content))
}

/// Builds a minimal SNMPv2c Trap PDU (`0xA7`) carrying `oid` and `message`.
pub(crate) fn build_snmpv2c_trap(
    community: &str,
    oid: &str,
    message: &str,
) -> Result<Vec<u8>, Diagnostic> {
    let version = ber_tlv(0x02, &[1]); // SNMPv2c = 1
    let comm = ber_tlv(0x04, community.as_bytes());
    let req_id = ber_tlv(0x02, &[1]);
    let err_status = ber_tlv(0x02, &[0]);
    let err_index = ber_tlv(0x02, &[0]);

    let oid_tlv = encode_oid(oid)?;
    let msg_tlv = ber_tlv(0x04, message.as_bytes());
    let mut vb_body = Vec::new();
    vb_body.extend_from_slice(&oid_tlv);
    vb_body.extend_from_slice(&msg_tlv);
    let varbind = ber_tlv(0x30, &vb_body);
    let varbinds = ber_tlv(0x30, &varbind);

    let mut pdu_body = Vec::new();
    pdu_body.extend_from_slice(&req_id);
    pdu_body.extend_from_slice(&err_status);
    pdu_body.extend_from_slice(&err_index);
    pdu_body.extend_from_slice(&varbinds);
    let pdu = ber_tlv(0xA7, &pdu_body);

    let mut msg_body = Vec::new();
    msg_body.extend_from_slice(&version);
    msg_body.extend_from_slice(&comm);
    msg_body.extend_from_slice(&pdu);
    Ok(ber_tlv(0x30, &msg_body))
}

impl TaskSpec for SendSnmpTrap {
    const TYPE: &'static str = "send_snmp_trap";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "radio-tower";
    type Config = SendSnmpTrapConfig;
    const DESCRIPTION: &'static str =
        "Sends a BER-encoded SNMPv2c trap PDU over UDP to a configured SNMP manager.";
    const EXAMPLE: &'static str = r#"- id: alert_snmp
  type: send_snmp_trap
  host: 127.0.0.1
  port: 162
  community: public
  oid: 1.3.6.1.4.1.99999.1
  message: ETL batch completed
"#;

    /// Validates `host`, `oid`, and `message`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        require_non_blank(&c.host, "host")?;
        encode_oid(&c.oid)?;
        require_non_blank(&c.message, "message")?;
        Ok(Box::new(SnmpTrapRunner(c)))
    }
}

/// Runnable form of [`SendSnmpTrap`].
struct SnmpTrapRunner(SendSnmpTrapConfig);

impl Task for SnmpTrapRunner {
    /// Sends the encoded SNMPv2c trap datagram via UDP.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            let packet = build_snmpv2c_trap(&cfg.community, &cfg.oid, &cfg.message)?;
            let sock = UdpSocket::bind("0.0.0.0:0")
                .await
                .map_err(|e| Diagnostic::error(format!("Failed to bind UDP socket: {e}")))?;
            let target = format!("{}:{}", cfg.host.trim(), cfg.port);
            sock.send_to(&packet, &target).await.map_err(|e| {
                Diagnostic::error(format!("Failed to send SNMP trap to `{target}`: {e}"))
            })?;
            Ok(handed_on(&cx))
        })
    }
}

// =========================================================================
// 5. send_nagios_passive_check
// =========================================================================

/// `send_nagios_passive_check`: submits a passive check result to a Nagios NRDP HTTP endpoint.
pub struct SendNagiosPassiveCheck;

/// Config of [`SendNagiosPassiveCheck`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SendNagiosPassiveCheckConfig {
    /// Nagios NRDP endpoint URL (e.g. `https://nagios.example.com/nrdp/`).
    pub url: String,
    /// NRDP authentication token (prefer `${secret:NAGIOS_TOKEN}`).
    pub token: String,
    /// Monitored host name.
    pub host_name: String,
    /// Optional service description (omit for host checks).
    #[serde(default)]
    pub service_name: Option<String>,
    /// Nagios state code (`0` = OK, `1` = WARNING, `2` = CRITICAL, `3` = UNKNOWN; default `0`).
    #[serde(default)]
    pub state: u8,
    /// Check output message.
    pub output: String,
}

impl TaskSpec for SendNagiosPassiveCheck {
    const TYPE: &'static str = "send_nagios_passive_check";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "activity";
    type Config = SendNagiosPassiveCheckConfig;
    const DESCRIPTION: &'static str =
        "Submits a passive host or service check result to a Nagios server via the NRDP HTTP API.";
    const EXAMPLE: &'static str = r#"- id: nagios_ok
  type: send_nagios_passive_check
  url: https://nagios.example.com/nrdp/
  token: ${secret:NAGIOS_TOKEN}
  host_name: etl-worker-1
  service_name: daily_orders
  state: 0
  output: "OK - 12500 rows loaded"
"#;

    /// Validates `url`, `token`, `host_name`, `state`, and `output`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        require_non_blank(&c.url, "url")?;
        require_non_blank(&c.token, "token")?;
        require_non_blank(&c.host_name, "host_name")?;
        require_non_blank(&c.output, "output")?;
        if c.state > 3 {
            return Err(Diagnostic::error(
                "`state` must be 0 (OK), 1 (WARNING), 2 (CRITICAL), or 3 (UNKNOWN).",
            )
            .at_path(KeyPath::root().key("state")));
        }
        Ok(Box::new(NagiosRunner(c)))
    }
}

/// Runnable form of [`SendNagiosPassiveCheck`].
struct NagiosRunner(SendNagiosPassiveCheckConfig);

impl Task for NagiosRunner {
    /// Posts a JSON NRDP `submitcheck` payload to the configured Nagios endpoint.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            let client = reqwest::Client::builder()
                .no_proxy()
                .build()
                .map_err(|e| Diagnostic::error(format!("HTTP client error: {e}")))?;
            let check_type = if cfg.service_name.is_some() {
                "service"
            } else {
                "host"
            };
            let mut result = serde_json::json!({
                "checkresult": { "type": check_type },
                "hostname": cfg.host_name.trim(),
                "state": cfg.state,
                "output": cfg.output,
            });
            if let Some(svc) = cfg.service_name.as_deref() {
                result["servicename"] = serde_json::Value::String(svc.trim().to_string());
            }
            let payload = serde_json::json!({
                "checkresults": [result]
            });
            let resp = client
                .post(cfg.url.trim())
                .form(&[
                    ("token", cfg.token.trim()),
                    ("cmd", "submitcheck"),
                    ("JSONDATA", &payload.to_string()),
                ])
                .send()
                .await
                .map_err(|e| Diagnostic::error(format!("Nagios NRDP request failed: {e}")))?;
            if !resp.status().is_success() {
                let status = resp.status();
                let txt = resp.text().await.unwrap_or_default();
                return Err(Diagnostic::error(format!(
                    "Nagios NRDP check failed ({status}): {txt}"
                )));
            }
            Ok(handed_on(&cx))
        })
    }
}

// =========================================================================
// 6. kafka_offset
// =========================================================================

/// Offset lookup target for [`KafkaOffset`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum KafkaOffsetTarget {
    /// Earliest available offset in the partition.
    Earliest,
    /// Latest available offset in the partition (default).
    #[default]
    Latest,
}

/// `kafka_offset`: queries or resets a Kafka topic partition offset and optionally stores it in a workflow variable.
pub struct KafkaOffset;

/// Config of [`KafkaOffset`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct KafkaOffsetConfig {
    /// Bootstrap broker addresses (e.g. `["127.0.0.1:9092"]`).
    pub brokers: Vec<String>,
    /// Kafka topic name.
    pub topic: String,
    /// Partition index (default `0`).
    #[serde(default)]
    pub partition: i32,
    /// Offset position to query (`earliest` or `latest`; default `latest`).
    #[serde(default)]
    pub target: KafkaOffsetTarget,
    /// Optional workflow variable name to receive the resolved offset.
    #[serde(default)]
    pub variable: Option<String>,
}

impl TaskSpec for KafkaOffset {
    const TYPE: &'static str = "kafka_offset";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "git-commit-horizontal";
    type Config = KafkaOffsetConfig;
    const DESCRIPTION: &'static str = "Queries a Kafka topic partition's earliest or latest offset and optionally stores it in a variable.";
    const EXAMPLE: &'static str = r#"- id: check_offset
  type: kafka_offset
  brokers: ["localhost:9092"]
  topic: orders
  partition: 0
  target: latest
  variable: KAFKA_OFFSET
"#;

    /// Validates non-empty `brokers` and non-blank `topic`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        if c.brokers.is_empty() || c.brokers.iter().any(|b| b.trim().is_empty()) {
            return Err(Diagnostic::error(
                "`brokers` must contain at least one non-blank broker address.",
            )
            .at_path(KeyPath::root().key("brokers")));
        }
        require_non_blank(&c.topic, "topic")?;
        if c.partition < 0 {
            return Err(Diagnostic::error("`partition` must be >= 0.")
                .at_path(KeyPath::root().key("partition")));
        }
        Ok(Box::new(KafkaOffsetRunner(c)))
    }
}

/// Runnable form of [`KafkaOffset`].
struct KafkaOffsetRunner(KafkaOffsetConfig);

impl Task for KafkaOffsetRunner {
    /// Connects to Kafka via `rskafka`, queries the partition offset, and optionally sets `variable`.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            let client = ClientBuilder::new(cfg.brokers.clone())
                .build()
                .await
                .map_err(|e| Diagnostic::error(format!("Kafka connect failed: {e}")))?;
            let part = client
                .partition_client(
                    cfg.topic.trim(),
                    cfg.partition,
                    rskafka::client::partition::UnknownTopicHandling::Error,
                )
                .await
                .map_err(|e| Diagnostic::error(format!("Kafka partition error: {e}")))?;
            let at = match cfg.target {
                KafkaOffsetTarget::Earliest => OffsetAt::Earliest,
                KafkaOffsetTarget::Latest => OffsetAt::Latest,
            };
            let offset = part
                .get_offset(at)
                .await
                .map_err(|e| Diagnostic::error(format!("Kafka get_offset failed: {e}")))?;
            if let Some(var) = cfg.variable.as_deref().filter(|v| !v.trim().is_empty()) {
                cx.vars
                    .set(var.trim(), serde_json::Value::String(offset.to_string()));
            }
            tracing::info!(
                topic = %cfg.topic,
                partition = cfg.partition,
                offset,
                "resolved kafka offset"
            );
            Ok(handed_on(&cx))
        })
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, UdpSocket};

    use super::*;
    use crate::report::RunStatus;
    use crate::tasks::testing::run;

    #[tokio::test]
    async fn mail_validator_and_msgbox_work() {
        let dir = tempfile::tempdir().expect("tmp");
        let ok = run(
            dir.path(),
            r#"{ id: t, type: mail_validator, email: "ops@example.com", allowed_domains: ["example.com"] }"#,
        )
        .await;
        assert_eq!(ok.status, RunStatus::Succeeded);

        let bad = run(
            dir.path(),
            r#"{ id: t, type: mail_validator, email: "not-an-email" }"#,
        )
        .await;
        assert_eq!(bad.status, RunStatus::Failed);

        let msg = run(
            dir.path(),
            r#"{ id: t, type: display_msgbox_info, title: "Info", body: "Done" }"#,
        )
        .await;
        assert_eq!(msg.status, RunStatus::Succeeded);
    }

    #[tokio::test]
    async fn send_snmp_trap_delivers_ber_udp_packet() {
        let recv_sock = UdpSocket::bind("127.0.0.1:0").await.expect("bind");
        let port = recv_sock.local_addr().expect("addr").port();
        let handle = tokio::spawn(async move {
            let mut buf = [0u8; 1024];
            let (n, _) = recv_sock.recv_from(&mut buf).await.expect("recv");
            buf[..n].to_vec()
        });

        let dir = tempfile::tempdir().expect("tmp");
        let yaml = format!(
            "{{ id: t, type: send_snmp_trap, host: \"127.0.0.1\", port: {port}, community: \"public\", oid: \"1.3.6.1.4.1.99999.1\", message: \"hello-snmp\" }}"
        );
        let report = run(dir.path(), &yaml).await;
        assert_eq!(report.status, RunStatus::Succeeded);

        let pkt = handle.await.expect("join");
        assert_eq!(pkt[0], 0x30); // ASN.1 SEQUENCE
        assert!(pkt.windows(10).any(|w| w == b"hello-snmp"));
    }

    #[tokio::test]
    async fn send_nagios_passive_check_posts_nrdp() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let body = r#"{"result":{"status":0,"message":"OK"}}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });

        let dir = tempfile::tempdir().expect("tmp");
        let yaml = format!(
            "{{ id: t, type: send_nagios_passive_check, url: \"http://{addr}/nrdp/\", token: \"tok\", host_name: \"worker1\", service_name: \"etl\", state: 0, output: \"OK\" }}"
        );
        let report = run(dir.path(), &yaml).await;
        assert_eq!(report.status, RunStatus::Succeeded);
    }

    #[test]
    fn kafka_offset_validates_config() {
        assert!(
            KafkaOffset::build(KafkaOffsetConfig {
                brokers: vec![],
                topic: "t".into(),
                partition: 0,
                target: KafkaOffsetTarget::Latest,
                variable: None,
            })
            .is_err()
        );
    }
}
