//! `socket_writer`: opens a TCP server socket and streams incoming Arrow IPC
//! record batches to a connected `socket_reader` client.
//!
//! ```yaml
//! - id: sock_out
//!   type: socket_writer
//!   host: 127.0.0.1
//!   port: 9100
//! ```

use arrow_ipc::writer::StreamWriter;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpListener;

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct SocketWriter;

/// Config of [`SocketWriter`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SocketWriterConfig {
    /// Interface/host to bind on (default `"127.0.0.1"`).
    #[serde(default = "default_host")]
    pub host: String,
    /// TCP port to listen on.
    pub port: u16,
}

/// Default `host: "127.0.0.1"`.
fn default_host() -> String {
    "127.0.0.1".to_string()
}

impl NodeSpec for SocketWriter {
    const TYPE: &'static str = "socket_writer";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "network";
    type Config = SocketWriterConfig;
    const DESCRIPTION: &'static str = "Listens on a TCP socket and streams incoming Arrow IPC record batches to a connected `socket_reader`.";
    const EXAMPLE: &'static str = r#"- id: sock_out
  type: socket_writer
  host: 127.0.0.1
  port: 9100
"#;

    /// Builds the TCP socket writer node.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `socket_writer` node.
struct Runner {
    /// Validated config.
    config: SocketWriterConfig,
}

impl Node for Runner {
    /// Accepts one TCP client, serializes incoming batches as an Arrow IPC stream, and sends them.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let addr = format!("{}:{}", self.config.host, self.config.port);
            let listener = TcpListener::bind(&addr).await.map_err(|e| {
                Diagnostic::error(format!("Cannot bind socket_writer on {addr}: {e}"))
            })?;

            let mut batches = Vec::new();
            while let Some(b) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                let _ = io.output.send(b.clone()).await;
                batches.push(b);
            }

            let mut payload = Vec::new();
            if let Some(first) = batches.first() {
                let mut writer = StreamWriter::try_new(&mut payload, first.schema().as_ref())
                    .map_err(|e| {
                        Diagnostic::error("Failed creating Arrow IPC stream writer.")
                            .with_detail(e.to_string())
                    })?;
                for b in &batches {
                    writer.write(b).map_err(|e| {
                        Diagnostic::error("Failed encoding Arrow IPC batch.")
                            .with_detail(e.to_string())
                    })?;
                }
                writer.finish().map_err(|e| {
                    Diagnostic::error("Failed finishing Arrow IPC stream.")
                        .with_detail(e.to_string())
                })?;
            }

            let (mut sock, _) = tokio::select! {
                () = io.env.cancel.cancelled() => return Ok(()),
                res = listener.accept() => res.map_err(|e| {
                    Diagnostic::error(format!("socket_writer accept failed: {e}"))
                })?,
            };
            sock.write_all(&payload)
                .await
                .map_err(|e| Diagnostic::error(format!("socket_writer send failed: {e}")))?;
            let _ = sock.shutdown().await;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use serde_json::json;

    use super::*;
    use crate::nodes::socket_reader::{SocketReader, SocketReaderConfig};
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn round_trips_batches_over_tcp_socket() {
        // Reserve a free ephemeral port, then drop the probe listener.
        let probe = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = probe.local_addr().expect("addr").port();
        drop(probe);

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("msg", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["hi", "bye"])),
            ],
        )
        .expect("batch");

        let w_cfg: SocketWriterConfig = config(json!({ "host": "127.0.0.1", "port": port }));
        let r_cfg: SocketReaderConfig = config(json!({ "host": "127.0.0.1", "port": port }));

        let w_batch = batch.clone();
        let writer_task = tokio::spawn(async move {
            collect(SocketWriter::build(w_cfg).expect("w"), vec![w_batch])
                .await
                .expect("write")
        });

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let read = collect(SocketReader::build(r_cfg).expect("r"), vec![])
            .await
            .expect("read");
        writer_task.await.expect("join");

        assert_eq!(read.len(), 1);
        assert_eq!(read[0], batch);
    }
}
