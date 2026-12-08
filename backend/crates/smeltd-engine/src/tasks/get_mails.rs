//! `get_mails_pop3_imap` task: retrieves email messages from a POP3 or IMAP
//! server and saves each message as an `.eml` file in a local folder.
//!
//! ```yaml
//! - id: fetch_mail
//!   type: get_mails_pop3_imap
//!   protocol: imap                # pop3 or imap
//!   host: mail.example.com
//!   port: 143                     # default 110 (pop3) or 143 (imap)
//!   username: ingest@example.com
//!   password: ${secret:MAIL_PASS}
//!   folder: INBOX                 # IMAP mailbox (default INBOX)
//!   target_folder: inbox_eml
//! ```

use std::path::PathBuf;
use std::time::Duration;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::TcpStream;

use super::file_mgmt::resolve_local;
use super::handed_on;
use crate::nodes::postgres::not_blank;
use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// Default timeout in milliseconds (15s).
const DEFAULT_TIMEOUT_MS: u64 = 15_000;

/// Mail retrieval protocol.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MailProtocol {
    /// Post Office Protocol v3 (default port 110).
    Pop3,
    /// Internet Message Access Protocol v4 (default port 143).
    #[default]
    Imap,
}

/// `get_mails_pop3_imap`: fetches emails from POP3 or IMAP into `.eml` files.
pub struct GetMailsPop3Imap;

/// Config of [`GetMailsPop3Imap`]. Its `Debug` hides `password`.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GetMailsPop3ImapConfig {
    /// Mail protocol (`pop3` or `imap`, default `imap`).
    #[serde(default)]
    pub protocol: MailProtocol,
    /// Mail server hostname or IP address.
    pub host: String,
    /// Optional port (defaults to 110 for POP3, 143 for IMAP).
    #[serde(default)]
    pub port: Option<u16>,
    /// Login username.
    pub username: String,
    /// Login password (use `${secret:NAME}`).
    pub password: String,
    /// IMAP mailbox folder (default `"INBOX"`).
    #[serde(default = "default_inbox")]
    pub folder: String,
    /// Local destination folder where `.eml` files are saved.
    pub target_folder: String,
    /// Optional maximum number of messages to retrieve.
    #[serde(default)]
    pub max_messages: Option<usize>,
    /// Delete retrieved messages from the server after saving (default `false`).
    #[serde(default)]
    pub delete_after_fetch: bool,
    /// Connection & I/O timeout in milliseconds (default `15000`).
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    /// Append saved `.eml` paths to `TaskResult.files` (default `false`).
    #[serde(default)]
    pub add_result_filenames: bool,
}

/// Default IMAP folder.
fn default_inbox() -> String {
    "INBOX".to_owned()
}

/// Default timeout in ms.
fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}

impl std::fmt::Debug for GetMailsPop3ImapConfig {
    /// Prints every field except `password`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GetMailsPop3ImapConfig")
            .field("protocol", &self.protocol)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("username", &self.username)
            .field("password", &"***")
            .field("folder", &self.folder)
            .field("target_folder", &self.target_folder)
            .field("max_messages", &self.max_messages)
            .field("delete_after_fetch", &self.delete_after_fetch)
            .field("timeout_ms", &self.timeout_ms)
            .field("add_result_filenames", &self.add_result_filenames)
            .finish()
    }
}

impl TaskSpec for GetMailsPop3Imap {
    const TYPE: &'static str = "get_mails_pop3_imap";
    const CATEGORY: Category = Category::Mail;
    const ICON: &'static str = "mail-open";
    type Config = GetMailsPop3ImapConfig;
    const DESCRIPTION: &'static str =
        "Retrieves email messages from a POP3 or IMAP server and saves them to a local folder.";
    const EXAMPLE: &'static str = r#"- id: fetch_mail
  type: get_mails_pop3_imap
  protocol: imap
  host: mail.example.com
  username: ingest@example.com
  password: ${secret:MAIL_PASS}
  target_folder: inbox_eml
"#;

    /// Validates server, credentials, target folder, and timeout.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        not_blank("host", &c.host)?;
        not_blank("username", &c.username)?;
        not_blank("folder", &c.folder)?;
        not_blank("target_folder", &c.target_folder)?;
        if c.timeout_ms == 0 {
            return Err(Diagnostic::error("\"timeout_ms\" must be at least 1.")
                .at_path(KeyPath::root().key("timeout_ms")));
        }
        Ok(Box::new(MailFetcher(c)))
    }
}

/// Runnable [`GetMailsPop3Imap`].
struct MailFetcher(GetMailsPop3ImapConfig);

impl Task for MailFetcher {
    /// Connects to the POP3/IMAP server, fetches messages, and writes `.eml` files.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let protocol = self.0.protocol;
        let host = self.0.host.clone();
        let port = self.0.port.unwrap_or(match protocol {
            MailProtocol::Pop3 => 110,
            MailProtocol::Imap => 143,
        });
        let username = self.0.username.clone();
        let password = self.0.password.clone();
        let folder = self.0.folder.clone();
        let target_folder = self.0.target_folder.clone();
        let max_messages = self.0.max_messages;
        let delete = self.0.delete_after_fetch;
        let timeout = Duration::from_millis(self.0.timeout_ms);
        let add_result = self.0.add_result_filenames;

        Box::pin(async move {
            let dir = resolve_local(&cx, &target_folder, "target_folder")?;
            std::fs::create_dir_all(&dir).map_err(|e| {
                Diagnostic::error(format!("Could not create folder \"{target_folder}\"."))
                    .with_detail(e.to_string())
            })?;

            let addr = format!("{host}:{port}");
            let stream = tokio::time::timeout(timeout, TcpStream::connect(&addr))
                .await
                .map_err(|_| {
                    Diagnostic::error(format!("Timed out connecting to mail server \"{addr}\"."))
                })?
                .map_err(|e| {
                    Diagnostic::error(format!("Could not connect to mail server \"{addr}\"."))
                        .with_detail(e.to_string())
                })?;

            let saved = tokio::time::timeout(timeout, async {
                match protocol {
                    MailProtocol::Pop3 => {
                        fetch_pop3(stream, &username, &password, &dir, max_messages, delete).await
                    }
                    MailProtocol::Imap => {
                        fetch_imap(
                            stream,
                            &username,
                            &password,
                            &folder,
                            &dir,
                            max_messages,
                            delete,
                        )
                        .await
                    }
                }
            })
            .await
            .map_err(|_| Diagnostic::error("Timed out retrieving mail."))??;

            let mut out = handed_on(&cx);
            if add_result {
                out.files.extend(saved);
            }
            Ok(out)
        })
    }
}

/// Connection and query parameters for [`fetch_raw_messages`].
pub(crate) struct FetchMailParams<'a> {
    /// POP3 or IMAP protocol.
    pub protocol: MailProtocol,
    /// Mail server hostname or IP.
    pub host: &'a str,
    /// Optional port (defaults to 110 for POP3, 143 for IMAP).
    pub port: Option<u16>,
    /// Login username.
    pub username: &'a str,
    /// Login password.
    pub password: &'a str,
    /// IMAP mailbox folder name.
    pub folder: &'a str,
    /// Optional maximum number of messages to retrieve.
    pub max_messages: Option<usize>,
    /// Delete messages from the server after fetching.
    pub delete: bool,
    /// Timeout in milliseconds.
    pub timeout_ms: u64,
}

/// Connects to a POP3 or IMAP server and returns raw `.eml` message bodies.
pub(crate) async fn fetch_raw_messages(p: FetchMailParams<'_>) -> Result<Vec<String>, Diagnostic> {
    let port = p.port.unwrap_or(match p.protocol {
        MailProtocol::Pop3 => 110,
        MailProtocol::Imap => 143,
    });
    let timeout = Duration::from_millis(p.timeout_ms);
    let tmp = tempfile::tempdir()
        .map_err(|e| Diagnostic::error(format!("Failed to create mail temp dir: {e}")))?;
    let addr = format!("{}:{port}", p.host);
    let stream = tokio::time::timeout(timeout, TcpStream::connect(&addr))
        .await
        .map_err(|_| Diagnostic::error(format!("Timed out connecting to mail server \"{addr}\".")))?
        .map_err(|e| {
            Diagnostic::error(format!("Could not connect to mail server \"{addr}\"."))
                .with_detail(e.to_string())
        })?;

    let saved = tokio::time::timeout(timeout, async {
        match p.protocol {
            MailProtocol::Pop3 => {
                fetch_pop3(
                    stream,
                    p.username,
                    p.password,
                    tmp.path(),
                    p.max_messages,
                    p.delete,
                )
                .await
            }
            MailProtocol::Imap => {
                fetch_imap(
                    stream,
                    p.username,
                    p.password,
                    p.folder,
                    tmp.path(),
                    p.max_messages,
                    p.delete,
                )
                .await
            }
        }
    })
    .await
    .map_err(|_| Diagnostic::error("Timed out retrieving mail."))??;

    let mut raw = Vec::with_capacity(saved.len());
    for path in saved {
        let txt = std::fs::read_to_string(&path)
            .map_err(|e| Diagnostic::error(format!("Failed to read fetched message: {e}")))?;
        raw.push(txt);
    }
    Ok(raw)
}

/// Fetches messages using the POP3 protocol.
async fn fetch_pop3(
    stream: TcpStream,
    user: &str,
    pass: &str,
    dir: &std::path::Path,
    limit: Option<usize>,
    delete: bool,
) -> Result<Vec<PathBuf>, Diagnostic> {
    let mut reader = BufReader::new(stream);
    pop3_expect_ok(&mut reader, "greeting").await?;
    pop3_cmd(&mut reader, &format!("USER {user}\r\n")).await?;
    pop3_cmd(&mut reader, &format!("PASS {pass}\r\n")).await?;

    pop3_cmd(&mut reader, "LIST\r\n").await?;
    let mut ids = Vec::new();
    loop {
        let line = read_line(&mut reader).await?;
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed == "." {
            break;
        }
        if let Some(id) = trimmed.split_whitespace().next() {
            ids.push(id.to_owned());
        }
    }
    if let Some(max) = limit {
        ids.truncate(max);
    }

    let mut saved = Vec::with_capacity(ids.len());
    for (idx, id) in ids.iter().enumerate() {
        pop3_cmd(&mut reader, &format!("RETR {id}\r\n")).await?;
        let mut body = String::new();
        loop {
            let line = read_line(&mut reader).await?;
            let trimmed = line.trim_end_matches(['\r', '\n']);
            if trimmed == "." {
                break;
            }
            let unstuffed = trimmed.strip_prefix("..").map_or(trimmed, |s| s);
            body.push_str(unstuffed);
            body.push('\n');
        }
        let path = dir.join(format!("message-{:05}.eml", idx + 1));
        std::fs::write(&path, body).map_err(|e| {
            Diagnostic::error(format!("Could not write \"{}\".", path.display()))
                .with_detail(e.to_string())
        })?;
        saved.push(path);
        if delete {
            pop3_cmd(&mut reader, &format!("DELE {id}\r\n")).await?;
        }
    }
    let _ = pop3_cmd(&mut reader, "QUIT\r\n").await;
    Ok(saved)
}

/// Fetches messages using the IMAP4 protocol.
async fn fetch_imap(
    stream: TcpStream,
    user: &str,
    pass: &str,
    folder: &str,
    dir: &std::path::Path,
    limit: Option<usize>,
    delete: bool,
) -> Result<Vec<PathBuf>, Diagnostic> {
    let mut reader = BufReader::new(stream);
    let _greeting = read_line(&mut reader).await?;
    imap_cmd(
        &mut reader,
        "A1",
        &format!("LOGIN \"{}\" \"{}\"", escape_imap(user), escape_imap(pass)),
    )
    .await?;
    imap_cmd(
        &mut reader,
        "A2",
        &format!("SELECT \"{}\"", escape_imap(folder)),
    )
    .await?;
    let search_lines = imap_cmd(&mut reader, "A3", "SEARCH ALL").await?;

    let mut ids: Vec<String> = Vec::new();
    for line in &search_lines {
        if let Some(rest) = line.strip_prefix("* SEARCH") {
            ids.extend(rest.split_whitespace().map(str::to_owned));
        }
    }
    if let Some(max) = limit {
        ids.truncate(max);
    }

    let mut saved = Vec::with_capacity(ids.len());
    for (idx, id) in ids.iter().enumerate() {
        let tag = format!("F{}", idx + 1);
        let cmd = format!("{tag} FETCH {id} BODY[]\r\n");
        reader
            .get_mut()
            .write_all(cmd.as_bytes())
            .await
            .map_err(|e| Diagnostic::error("IMAP write failed.").with_detail(e.to_string()))?;

        let mut msg_bytes = Vec::new();
        loop {
            let line = read_line(&mut reader).await?;
            let trimmed = line.trim_end_matches(['\r', '\n']);
            if let Some(size) = parse_imap_literal_size(trimmed) {
                let mut buf = vec![0u8; size];
                reader.read_exact(&mut buf).await.map_err(|e| {
                    Diagnostic::error("IMAP literal read failed.").with_detail(e.to_string())
                })?;
                msg_bytes = buf;
            } else if trimmed.starts_with(&format!("{tag} OK")) {
                break;
            } else if trimmed.starts_with(&format!("{tag} NO"))
                || trimmed.starts_with(&format!("{tag} BAD"))
            {
                return Err(Diagnostic::error(format!("IMAP FETCH failed: {trimmed}")));
            }
        }
        let path = dir.join(format!("message-{:05}.eml", idx + 1));
        std::fs::write(&path, &msg_bytes).map_err(|e| {
            Diagnostic::error(format!("Could not write \"{}\".", path.display()))
                .with_detail(e.to_string())
        })?;
        saved.push(path);
        if delete {
            let dtag = format!("D{}", idx + 1);
            let _ = imap_cmd(
                &mut reader,
                &dtag,
                &format!("STORE {id} +FLAGS (\\Deleted)"),
            )
            .await;
        }
    }
    if delete && !saved.is_empty() {
        let _ = imap_cmd(&mut reader, "E1", "EXPUNGE").await;
    }
    let _ = imap_cmd(&mut reader, "Z1", "LOGOUT").await;
    Ok(saved)
}

/// Sends a POP3 command and checks for `+OK`.
async fn pop3_cmd(reader: &mut BufReader<TcpStream>, cmd: &str) -> Result<String, Diagnostic> {
    reader
        .get_mut()
        .write_all(cmd.as_bytes())
        .await
        .map_err(|e| Diagnostic::error("POP3 write failed.").with_detail(e.to_string()))?;
    pop3_expect_ok(reader, cmd.trim()).await
}

/// Reads one POP3 response line and ensures it starts with `+OK`.
async fn pop3_expect_ok(reader: &mut BufReader<TcpStream>, op: &str) -> Result<String, Diagnostic> {
    let line = read_line(reader).await?;
    if !line.starts_with("+OK") {
        return Err(Diagnostic::error(format!(
            "POP3 {op} failed: {}",
            line.trim()
        )));
    }
    Ok(line)
}

/// Sends a tagged IMAP command and collects untagged lines until `<tag> OK`.
async fn imap_cmd(
    reader: &mut BufReader<TcpStream>,
    tag: &str,
    body: &str,
) -> Result<Vec<String>, Diagnostic> {
    let cmd = format!("{tag} {body}\r\n");
    reader
        .get_mut()
        .write_all(cmd.as_bytes())
        .await
        .map_err(|e| Diagnostic::error("IMAP write failed.").with_detail(e.to_string()))?;
    let mut untagged = Vec::new();
    loop {
        let line = read_line(reader).await?;
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.starts_with(&format!("{tag} OK")) {
            return Ok(untagged);
        }
        if trimmed.starts_with(&format!("{tag} NO")) || trimmed.starts_with(&format!("{tag} BAD")) {
            return Err(Diagnostic::error(format!("IMAP command failed: {trimmed}")));
        }
        untagged.push(trimmed.to_owned());
    }
}

/// Reads a single CRLF/LF-terminated line from `reader`.
async fn read_line(reader: &mut BufReader<TcpStream>) -> Result<String, Diagnostic> {
    let mut line = String::new();
    let n = reader.read_line(&mut line).await.map_err(|e| {
        Diagnostic::error("Mail connection read failed.").with_detail(e.to_string())
    })?;
    if n == 0 {
        return Err(Diagnostic::error(
            "Mail server closed the connection unexpectedly.",
        ));
    }
    Ok(line)
}

/// Extracts `{N}` literal byte count at the end of an IMAP FETCH response line.
fn parse_imap_literal_size(line: &str) -> Option<usize> {
    let open = line.rfind('{')?;
    let close = line.ends_with('}').then_some(line.len() - 1)?;
    line[open + 1..close].parse::<usize>().ok()
}

/// Escapes quotes and backslashes for IMAP quoted strings.
fn escape_imap(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::report::RunStatus;
    use crate::tasks::testing::{error, project, run};

    /// Config validation catches blank host/username/target_folder and zero timeout.
    #[test]
    fn checks_config() {
        assert_eq!(
            error::<GetMailsPop3Imap>(json!({
                "host": "", "username": "u", "password": "p", "target_folder": "out"
            }))
            .1,
            "host"
        );
        assert_eq!(
            error::<GetMailsPop3Imap>(json!({
                "host": "h", "username": "u", "password": "p", "target_folder": "out", "timeout_ms": 0
            }))
            .1,
            "timeout_ms"
        );
    }

    /// Fetches a message from a loopback mock POP3 server and saves it as `.eml`.
    #[tokio::test]
    async fn fetches_from_loopback_pop3() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let srv = tokio::spawn(async move {
            if let Ok((sock, _)) = listener.accept().await {
                let mut r = BufReader::new(sock);
                let _ = r.get_mut().write_all(b"+OK mock POP3\r\n").await;
                loop {
                    let mut line = String::new();
                    if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                        break;
                    }
                    let cmd = line.trim();
                    if cmd.starts_with("USER") || cmd.starts_with("PASS") || cmd.starts_with("DELE")
                    {
                        let _ = r.get_mut().write_all(b"+OK\r\n").await;
                    } else if cmd == "LIST" {
                        let _ = r.get_mut().write_all(b"+OK 1\r\n1 20\r\n.\r\n").await;
                    } else if cmd.starts_with("RETR") {
                        let _ = r
                            .get_mut()
                            .write_all(b"+OK\r\nSubject: Hi\r\n\r\nHello!\r\n.\r\n")
                            .await;
                    } else if cmd == "QUIT" {
                        let _ = r.get_mut().write_all(b"+OK bye\r\n").await;
                        break;
                    }
                }
            }
        });

        let dir = project("pop3", &[]);
        let task = format!(
            "{{ id: t, type: get_mails_pop3_imap, protocol: pop3, host: '127.0.0.1', port: {}, username: u, password: p, target_folder: mails }}",
            addr.port()
        );
        let r = run(&dir, &task).await;
        assert_eq!(r.status, RunStatus::Succeeded);
        let eml = std::fs::read_to_string(dir.join("mails/message-00001.eml")).expect("eml");
        assert!(eml.contains("Hello!"));
        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
