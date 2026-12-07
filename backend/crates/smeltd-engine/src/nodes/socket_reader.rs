//! `socket_reader`: connects to a TCP `socket_writer` server and decodes its
//! Arrow IPC stream into downstream record batches.
//!
//! ```yaml
//! - id: sock_in
//!   type: socket_reader
//!   host: 127.0.0.1
//!   port: 9100
//! ```

use std::io::Cursor;

use arrow_ipc::reader::StreamReader;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;
use tokio::io::AsyncReadExt as _;
use tokio::net::TcpStream;

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct SocketReader;

/// Config of [`SocketReader`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SocketReaderConfig {
    /// Hostname or IP of the `socket_writer` server.
    #[serde(default = "default_host")]
    pub host: String,
    /// TCP port of the `socket_writer` server.
    pub port: u16,
}

/// Default `host: "127.0.0.1"`.
fn default_host() -> String {
    "127.0.0.1".to_string()
}

impl NodeSpec for SocketReader {
    const TYPE: &'static str = "socket_reader";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "network";
    type Config = SocketReaderConfig;
    const DESCRIPTION: &'static str = "Connects to a `socket_writer` TCP endpoint and decodes its Arrow IPC stream into record batches.";
    const EXAMPLE: &'static str = r#"- id: sock_in
  type: socket_reader
  host: 127.0.0.1
  port: 9100
"#;

    /// Builds the TCP socket reader node.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `socket_reader` node.
struct Runner {
    /// Validated config.
    config: SocketReaderConfig,
}

impl Node for Runner {
    /// Connects over TCP, reads the Arrow IPC stream, and emits decoded batches.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let addr = format!("{}:{}", self.config.host, self.config.port);
            let mut sock = TcpStream::connect(&addr).await.map_err(|e| {
                Diagnostic::error(format!("Cannot connect socket_reader to {addr}: {e}"))
            })?;
            let mut buf = Vec::new();
            sock.read_to_end(&mut buf)
                .await
                .map_err(|e| Diagnostic::error(format!("socket_reader read failed: {e}")))?;
            if buf.is_empty() {
                return Ok(());
            }

            let reader = StreamReader::try_new(Cursor::new(buf), None).map_err(|e| {
                Diagnostic::error("Invalid Arrow IPC stream from socket.")
                    .with_detail(e.to_string())
            })?;
            for batch_res in reader {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let batch = batch_res.map_err(|e| {
                    Diagnostic::error("Failed decoding Arrow IPC batch from socket.")
                        .with_detail(e.to_string())
                })?;
                if batch.num_rows() > 0 && !io.output.send(batch).await {
                    break;
                }
            }
            Ok(())
        })
    }
}
