//! P3 XML and Syslog workflow tasks: `check_if_xml_file_is_well_formed` and
//! `send_information_using_syslog`.

use std::path::PathBuf;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use tokio::net::UdpSocket;

use super::handed_on;
use crate::nodes::send_message_to_syslog::format_syslog_packet;
use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// `check_if_xml_file_is_well_formed`: succeeds only when every configured XML
/// file parses cleanly as well-formed XML.
pub struct CheckIfXmlFileIsWellFormed;

/// Config of [`CheckIfXmlFileIsWellFormed`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CheckIfXmlFileIsWellFormedConfig {
    /// One or more XML file paths to validate.
    pub files: Vec<String>,
}

impl TaskSpec for CheckIfXmlFileIsWellFormed {
    const TYPE: &'static str = "check_if_xml_file_is_well_formed";
    const CATEGORY: Category = Category::Conditions;
    const ICON: &'static str = "file-check";
    type Config = CheckIfXmlFileIsWellFormedConfig;
    const DESCRIPTION: &'static str =
        "Validates that one or more XML files are syntactically well-formed.";
    const EXAMPLE: &'static str = r#"- id: check_xml
  type: check_if_xml_file_is_well_formed
  files:
    - data/orders.xml
"#;

    /// Validates non-empty `files`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        if c.files.is_empty() {
            return Err(
                Diagnostic::error("`files` must contain at least one XML path.")
                    .at_path(KeyPath::root().key("files")),
            );
        }
        Ok(Box::new(XmlWellFormedRunner(c)))
    }
}

/// Runnable [`CheckIfXmlFileIsWellFormed`].
struct XmlWellFormedRunner(CheckIfXmlFileIsWellFormedConfig);

impl Task for XmlWellFormedRunner {
    /// Parses every configured XML file with `roxmltree`.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            for raw in &cfg.files {
                let p = PathBuf::from(cx.vars.place(raw, None)?.shown());
                let text = std::fs::read_to_string(&p).map_err(|e| {
                    Diagnostic::error(format!("Cannot read \"{}\": {e}", p.display()))
                })?;
                roxmltree::Document::parse(&text).map_err(|e| {
                    Diagnostic::error(format!(
                        "XML file \"{}\" is not well-formed: {e}",
                        p.display()
                    ))
                })?;
            }
            Ok(handed_on(&cx))
        })
    }
}

/// `send_information_using_syslog`: sends a single RFC 3164 Syslog datagram
/// over UDP from a workflow.
pub struct SendInformationUsingSyslog;

/// Config of [`SendInformationUsingSyslog`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SendInformationUsingSyslogConfig {
    /// Target Syslog server host or IP.
    pub host: String,
    /// Target Syslog UDP port (default `514`).
    #[serde(default = "default_port")]
    pub port: u16,
    /// Message text to send.
    pub message: String,
    /// RFC 3164 facility `0..=23` (default `1`).
    #[serde(default = "default_facility")]
    pub facility: u8,
    /// RFC 3164 severity `0..=7` (default `6`).
    #[serde(default = "default_severity")]
    pub severity: u8,
    /// Application tag (default `"smeltd"`).
    #[serde(default = "default_tag")]
    pub tag: String,
}

/// Default port `514`.
fn default_port() -> u16 {
    514
}

/// Default facility `1`.
fn default_facility() -> u8 {
    1
}

/// Default severity `6`.
fn default_severity() -> u8 {
    6
}

/// Default tag `"smeltd"`.
fn default_tag() -> String {
    "smeltd".to_string()
}

impl TaskSpec for SendInformationUsingSyslog {
    const TYPE: &'static str = "send_information_using_syslog";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "radio";
    type Config = SendInformationUsingSyslogConfig;
    const DESCRIPTION: &'static str = "Sends an RFC 3164 Syslog message over UDP from a workflow.";
    const EXAMPLE: &'static str = r#"- id: notify_syslog
  type: send_information_using_syslog
  host: 127.0.0.1
  port: 514
  message: "Nightly ETL completed"
"#;

    /// Validates `host`, `message`, `facility`, and `severity`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        if c.host.trim().is_empty() {
            return Err(
                Diagnostic::error("`host` must not be blank.").at_path(KeyPath::root().key("host"))
            );
        }
        if c.message.trim().is_empty() {
            return Err(Diagnostic::error("`message` must not be blank.")
                .at_path(KeyPath::root().key("message")));
        }
        if c.facility > 23 {
            return Err(Diagnostic::error("`facility` must be in `0..=23`.")
                .at_path(KeyPath::root().key("facility")));
        }
        if c.severity > 7 {
            return Err(Diagnostic::error("`severity` must be in `0..=7`.")
                .at_path(KeyPath::root().key("severity")));
        }
        Ok(Box::new(SyslogTaskRunner(c)))
    }
}

/// Runnable [`SendInformationUsingSyslog`].
struct SyslogTaskRunner(SendInformationUsingSyslogConfig);

impl Task for SyslogTaskRunner {
    /// Sends the formatted RFC 3164 UDP datagram and hands the previous result on.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            let sock = UdpSocket::bind("0.0.0.0:0")
                .await
                .map_err(|e| Diagnostic::error(format!("Cannot bind UDP socket: {e}")))?;
            let target = format!("{}:{}", cfg.host, cfg.port);
            let pkt = format_syslog_packet(cfg.facility, cfg.severity, &cfg.tag, &cfg.message);
            sock.send_to(pkt.as_bytes(), &target).await.map_err(|e| {
                Diagnostic::error(format!("Syslog UDP send to {target} failed: {e}"))
            })?;
            Ok(handed_on(&cx))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::report::RunStatus;
    use crate::tasks::testing::run;

    #[tokio::test]
    async fn validates_well_formed_and_malformed_xml() {
        let dir = tempfile::tempdir().expect("tmp");
        let good = dir.path().join("good.xml");
        let bad = dir.path().join("bad.xml");
        std::fs::write(&good, "<root><a/></root>").expect("w");
        std::fs::write(&bad, "<root><a></root>").expect("w");

        let ok_yaml = format!(
            "{{ id: t, type: check_if_xml_file_is_well_formed, files: [\"{}\"] }}",
            good.display()
        );
        assert_eq!(run(dir.path(), &ok_yaml).await.status, RunStatus::Succeeded);

        let bad_yaml = format!(
            "{{ id: t, type: check_if_xml_file_is_well_formed, files: [\"{}\"] }}",
            bad.display()
        );
        assert_eq!(run(dir.path(), &bad_yaml).await.status, RunStatus::Failed);
    }

    #[tokio::test]
    async fn sends_syslog_from_workflow_task() {
        let dir = tempfile::tempdir().expect("tmp");
        let recv_sock = UdpSocket::bind("127.0.0.1:0").await.expect("bind");
        let port = recv_sock.local_addr().expect("addr").port();

        let task_yaml = format!(
            "{{ id: t, type: send_information_using_syslog, host: 127.0.0.1, port: {port}, message: \"workflow done\" }}"
        );
        assert_eq!(
            run(dir.path(), &task_yaml).await.status,
            RunStatus::Succeeded
        );

        let mut buf = [0u8; 256];
        let (n, _) = recv_sock.recv_from(&mut buf).await.expect("recv");
        assert_eq!(&buf[..n], b"<14>smeltd: workflow done");
    }
}
