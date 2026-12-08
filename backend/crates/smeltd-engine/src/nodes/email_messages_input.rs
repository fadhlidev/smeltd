//! `email_messages_input`: reads email messages from a POP3 or IMAP mailbox
//! and emits one record per message with parsed headers and body.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::tasks::get_mails::{FetchMailParams, MailProtocol, fetch_raw_messages};

/// Default timeout in milliseconds (15 seconds).
fn default_timeout_ms() -> u64 {
    15_000
}

/// Default IMAP folder `"INBOX"`.
fn default_folder() -> String {
    "INBOX".to_string()
}

/// Node type marker for `email_messages_input`.
pub struct EmailMessagesInput;

/// Config of [`EmailMessagesInput`].
#[derive(Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EmailMessagesInputConfig {
    /// Mail protocol (`pop3` or `imap`; default `imap`).
    #[serde(default)]
    pub protocol: MailProtocol,
    /// Mail server hostname or IP.
    pub host: String,
    /// Optional port (defaults to `110` for POP3, `143` for IMAP).
    #[serde(default)]
    pub port: Option<u16>,
    /// Login username.
    pub username: String,
    /// Login password (prefer `${secret:MAIL_PASS}`).
    pub password: String,
    /// IMAP mailbox folder (default `"INBOX"`).
    #[serde(default = "default_folder")]
    pub folder: String,
    /// Optional maximum number of messages to retrieve.
    #[serde(default)]
    pub max_messages: Option<usize>,
    /// Delete messages from the server after retrieving (default `false`).
    #[serde(default)]
    pub delete_after_fetch: bool,
    /// Connection and read timeout in milliseconds (default `15000`).
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
}

impl std::fmt::Debug for EmailMessagesInputConfig {
    /// Formats config while hiding `password`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EmailMessagesInputConfig")
            .field("protocol", &self.protocol)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("username", &self.username)
            .field("password", &"***")
            .field("folder", &self.folder)
            .finish()
    }
}

/// Parsed fields extracted from a raw RFC 5322 email message.
struct ParsedMessage {
    /// `From` header value.
    from: String,
    /// `To` header value.
    to: String,
    /// `Subject` header value.
    subject: String,
    /// `Date` header value.
    date: String,
    /// Plain body text after the blank header separator line.
    body: String,
}

/// Parses basic RFC 5322 headers (`From`, `To`, `Subject`, `Date`) and body.
fn parse_raw_email(raw: &str) -> ParsedMessage {
    let normalized = raw.replace("\r\n", "\n");
    let (header_block, body) = match normalized.split_once("\n\n") {
        Some((h, b)) => (h, b.to_string()),
        None => (normalized.as_str(), String::new()),
    };
    let mut msg = ParsedMessage {
        from: String::new(),
        to: String::new(),
        subject: String::new(),
        date: String::new(),
        body,
    };
    for line in header_block.lines() {
        if let Some((k, v)) = line.split_once(':') {
            let val = v.trim().to_string();
            match k.trim().to_ascii_lowercase().as_str() {
                "from" => msg.from = val,
                "to" => msg.to = val,
                "subject" => msg.subject = val,
                "date" => msg.date = val,
                _ => {}
            }
        }
    }
    msg
}

impl NodeSpec for EmailMessagesInput {
    const TYPE: &'static str = "email_messages_input";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "mail";
    type Config = EmailMessagesInputConfig;
    const DESCRIPTION: &'static str = "Reads email messages from a POP3 or IMAP mailbox and emits parsed headers and body as records.";
    const EXAMPLE: &'static str = r#"- id: read_inbox
  type: email_messages_input
  protocol: imap
  host: mail.example.com
  username: ingest@example.com
  password: ${secret:MAIL_PASS}
  folder: INBOX
  max_messages: 50
"#;

    /// Validates non-blank `host` and `username`.
    fn build(c: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if c.host.trim().is_empty() {
            return Err(
                Diagnostic::error("`host` must not be blank.").at_path(KeyPath::root().key("host"))
            );
        }
        if c.username.trim().is_empty() {
            return Err(Diagnostic::error("`username` must not be blank.")
                .at_path(KeyPath::root().key("username")));
        }
        Ok(Box::new(EmailInputRunner(c)))
    }
}

/// Runnable form of [`EmailMessagesInput`].
struct EmailInputRunner(EmailMessagesInputConfig);

impl Node for EmailInputRunner {
    /// Connects to POP3/IMAP, parses fetched messages, and emits one `RecordBatch`.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let cfg = self.0;
            let raw_msgs = fetch_raw_messages(FetchMailParams {
                protocol: cfg.protocol,
                host: cfg.host.trim(),
                port: cfg.port,
                username: cfg.username.trim(),
                password: &cfg.password,
                folder: cfg.folder.trim(),
                max_messages: cfg.max_messages,
                delete: cfg.delete_after_fetch,
                timeout_ms: cfg.timeout_ms,
            })
            .await?;

            if raw_msgs.is_empty() {
                return Ok(());
            }

            let mut idx_col = Vec::with_capacity(raw_msgs.len());
            let mut from_col = Vec::with_capacity(raw_msgs.len());
            let mut to_col = Vec::with_capacity(raw_msgs.len());
            let mut subj_col = Vec::with_capacity(raw_msgs.len());
            let mut date_col = Vec::with_capacity(raw_msgs.len());
            let mut body_col = Vec::with_capacity(raw_msgs.len());

            for (i, raw) in raw_msgs.iter().enumerate() {
                let parsed = parse_raw_email(raw);
                idx_col.push((i + 1) as i64);
                from_col.push(parsed.from);
                to_col.push(parsed.to);
                subj_col.push(parsed.subject);
                date_col.push(parsed.date);
                body_col.push(parsed.body);
            }

            let schema = Arc::new(Schema::new(vec![
                Field::new("message_index", DataType::Int64, false),
                Field::new("from", DataType::Utf8, false),
                Field::new("to", DataType::Utf8, false),
                Field::new("subject", DataType::Utf8, false),
                Field::new("date", DataType::Utf8, false),
                Field::new("body", DataType::Utf8, false),
            ]));
            let arrays: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from(idx_col)),
                Arc::new(StringArray::from(from_col)),
                Arc::new(StringArray::from(to_col)),
                Arc::new(StringArray::from(subj_col)),
                Arc::new(StringArray::from(date_col)),
                Arc::new(StringArray::from(body_col)),
            ];
            let batch = RecordBatch::try_new(schema, arrays)
                .map_err(|e| Diagnostic::error(format!("email_messages_input batch error: {e}")))?;
            let _ = io.output.send(batch).await;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn reads_messages_from_mock_pop3_server() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        tokio::spawn(async move {
            if let Ok((sock, _)) = listener.accept().await {
                let (r, mut w) = sock.into_split();
                let mut lines = BufReader::new(r).lines();
                let _ = w.write_all(b"+OK mock pop3\r\n").await;
                while let Ok(Some(line)) = lines.next_line().await {
                    let upper = line.to_ascii_uppercase();
                    if upper.starts_with("USER") || upper.starts_with("PASS") {
                        let _ = w.write_all(b"+OK\r\n").await;
                    } else if upper.starts_with("LIST") {
                        let _ = w.write_all(b"+OK 1 messages\r\n1 100\r\n.\r\n").await;
                    } else if upper.starts_with("RETR") {
                        let _ = w
                            .write_all(
                                b"+OK\r\nFrom: alice@example.com\r\nTo: bob@example.com\r\nSubject: Hello\r\n\r\nBody text\r\n.\r\n",
                            )
                            .await;
                    } else if upper.starts_with("QUIT") {
                        let _ = w.write_all(b"+OK bye\r\n").await;
                        break;
                    }
                }
            }
        });

        let node = EmailMessagesInput::build(config(json!({
            "protocol": "pop3",
            "host": "127.0.0.1",
            "port": port,
            "username": "alice",
            "password": "secret"
        })))
        .expect("build");

        let out = collect(node, vec![]).await.expect("run");
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].num_rows(), 1);
        let subj = out[0]
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert_eq!(subj.value(0), "Hello");
    }
}
