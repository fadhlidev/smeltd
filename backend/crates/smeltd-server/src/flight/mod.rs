//! Arrow Flight gRPC transport for distributed node execution across workers.
//!
//! When a pipeline splits nodes across multiple workers, upstream stages push
//! Arrow [`RecordBatch`]es into a [`SmeltdFlightService`] via `DoPut` (keyed
//! by `<run_id>/<link_id>`) and downstream workers stream them out zero-copy
//! via `DoGet`.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::RecordBatch;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use futures_util::{Stream, StreamExt, TryStreamExt};
use smeltd_core::Diagnostic;
use smeltd_engine::pipeline::{Node, NodeFuture, NodeIo};
use tokio::sync::Notify;
use tonic::transport::{Channel, Server};
use tonic::{Request, Response, Status, Streaming};

/// Boxed async stream returned by [`FlightService`] streaming RPCs.
type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

/// In-memory buffer for one distributed remote link channel (`<run_id>/<link_id>`).
#[derive(Default)]
struct LinkChannel {
    /// Queued Arrow Flight frames (schema frame followed by record batch frames).
    frames: Vec<FlightData>,
    /// Set to `true` once the upstream `DoPut` stream finishes.
    closed: bool,
    /// Wakes a waiting `DoGet` consumer whenever frames arrive or the stream closes.
    notify: Arc<Notify>,
}

/// Shared registry of active Arrow Flight remote link channels.
#[derive(Clone, Default)]
pub struct SmeltdFlightService {
    /// Active channels keyed by `<run_id>/<link_id>`.
    channels: Arc<Mutex<HashMap<String, LinkChannel>>>,
}

impl SmeltdFlightService {
    /// Creates a new empty [`SmeltdFlightService`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Wraps this service into a tonic [`FlightServiceServer`] ready to serve.
    pub fn into_server(self) -> FlightServiceServer<Self> {
        FlightServiceServer::new(self)
    }

    /// Starts serving this Flight gRPC service on `listener` until `shutdown` fires.
    ///
    /// # Errors
    /// Returns a tonic transport error if the gRPC server fails to start.
    pub async fn serve_on_listener(
        self,
        listener: tokio::net::TcpListener,
        shutdown: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> Result<(), tonic::transport::Error> {
        let incoming = tokio_stream_from_listener(listener);
        Server::builder()
            .add_service(self.into_server())
            .serve_with_incoming_shutdown(incoming, shutdown)
            .await
    }
}

/// Adapts a [`tokio::net::TcpListener`] into an incoming stream for tonic.
fn tokio_stream_from_listener(
    listener: tokio::net::TcpListener,
) -> impl Stream<Item = Result<tokio::net::TcpStream, std::io::Error>> {
    futures_util::stream::unfold(listener, |l| async move {
        let res = l.accept().await.map(|(stream, _)| stream);
        Some((res, l))
    })
}

#[tonic::async_trait]
impl FlightService for SmeltdFlightService {
    type HandshakeStream = BoxStream<HandshakeResponse>;
    type ListFlightsStream = BoxStream<FlightInfo>;
    type DoGetStream = BoxStream<FlightData>;
    type DoPutStream = BoxStream<PutResult>;
    type DoActionStream = BoxStream<arrow_flight::Result>;
    type ListActionsStream = BoxStream<ActionType>;
    type DoExchangeStream = BoxStream<FlightData>;

    async fn handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        Err(Status::unimplemented("handshake not used"))
    }

    async fn list_flights(
        &self,
        _request: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        let keys: Vec<FlightInfo> = {
            let guard = self.channels.lock().unwrap_or_else(PoisonError::into_inner);
            guard
                .keys()
                .map(|k| FlightInfo {
                    flight_descriptor: Some(FlightDescriptor::new_path(vec![k.clone()])),
                    ..Default::default()
                })
                .collect()
        };
        let stream = futures_util::stream::iter(keys.into_iter().map(Ok));
        Ok(Response::new(Box::pin(stream)))
    }

    async fn get_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        Err(Status::unimplemented("get_flight_info not used"))
    }

    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("poll_flight_info not used"))
    }

    async fn get_schema(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        Err(Status::unimplemented("get_schema not used"))
    }

    /// Streams Arrow [`FlightData`] frames from the channel named by `ticket`.
    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        let key = String::from_utf8(request.into_inner().ticket.to_vec())
            .map_err(|_| Status::invalid_argument("ticket must be UTF-8 channel key"))?;
        let channels = Arc::clone(&self.channels);

        let stream =
            futures_util::stream::unfold((channels, key, 0usize), |(ch, key, idx)| async move {
                loop {
                    let (next_frame, closed, notify) = {
                        let mut guard = ch.lock().unwrap_or_else(PoisonError::into_inner);
                        let entry = guard.entry(key.clone()).or_default();
                        if idx < entry.frames.len() {
                            (Some(entry.frames[idx].clone()), entry.closed, None)
                        } else if entry.closed {
                            // Drained and closed: clean up channel memory.
                            guard.remove(&key);
                            (None, true, None)
                        } else {
                            (None, false, Some(Arc::clone(&entry.notify)))
                        }
                    };

                    if let Some(frame) = next_frame {
                        return Some((Ok(frame), (ch, key, idx + 1)));
                    }
                    if closed {
                        return None;
                    }
                    if let Some(n) = notify {
                        n.notified().await;
                    }
                }
            });

        Ok(Response::new(Box::pin(stream)))
    }

    /// Receives Arrow [`FlightData`] frames from an upstream worker into a link channel.
    async fn do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        let mut incoming = request.into_inner();
        let mut channel_key: Option<String> = None;

        while let Some(frame) = incoming.message().await? {
            if channel_key.is_none()
                && let Some(desc) = &frame.flight_descriptor
                && !desc.path.is_empty()
            {
                channel_key = Some(desc.path.join("/"));
            }
            let Some(ref key) = channel_key else {
                return Err(Status::invalid_argument(
                    "first FlightData message must include a path FlightDescriptor",
                ));
            };

            let notify = {
                let mut guard = self.channels.lock().unwrap_or_else(PoisonError::into_inner);
                let entry = guard.entry(key.clone()).or_default();
                entry.frames.push(frame);
                Arc::clone(&entry.notify)
            };
            notify.notify_waiters();
        }

        if let Some(ref key) = channel_key {
            let notify = {
                let mut guard = self.channels.lock().unwrap_or_else(PoisonError::into_inner);
                let entry = guard.entry(key.clone()).or_default();
                entry.closed = true;
                Arc::clone(&entry.notify)
            };
            notify.notify_waiters();
        }

        let ack = futures_util::stream::once(async { Ok(PutResult::default()) });
        Ok(Response::new(Box::pin(ack)))
    }

    async fn do_action(
        &self,
        _request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        Err(Status::unimplemented("do_action not used"))
    }

    async fn list_actions(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        Err(Status::unimplemented("list_actions not used"))
    }

    async fn do_exchange(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("do_exchange not used"))
    }
}

/// Client for pushing and pulling Arrow [`RecordBatch`]es across a remote
/// worker link via gRPC Arrow Flight.
pub struct FlightLinkClient {
    /// Underlying tonic Flight gRPC client.
    inner: FlightServiceClient<Channel>,
}

impl FlightLinkClient {
    /// Connects to a [`SmeltdFlightService`] endpoint (e.g. `http://127.0.0.1:50051`).
    ///
    /// # Errors
    /// Returns an error string if the gRPC connection cannot be established.
    pub async fn connect(endpoint: &str) -> Result<Self, String> {
        let ep = tonic::transport::Endpoint::from_shared(endpoint.to_string())
            .map_err(|e| format!("invalid Arrow Flight endpoint `{endpoint}`: {e}"))?;
        let channel = ep
            .connect()
            .await
            .map_err(|e| format!("failed to connect to Arrow Flight endpoint `{endpoint}`: {e}"))?;
        Ok(Self {
            inner: FlightServiceClient::new(channel),
        })
    }

    /// Pushes `batches` into `channel_key` over gRPC `DoPut` and returns total rows sent.
    ///
    /// # Errors
    /// Returns an error string if encoding or gRPC transport fails.
    pub async fn push_batches(
        &mut self,
        channel_key: &str,
        batches: Vec<RecordBatch>,
    ) -> Result<u64, String> {
        let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
        let descriptor = FlightDescriptor::new_path(vec![channel_key.to_string()]);
        let batch_stream =
            futures_util::stream::iter(batches.into_iter().map(Ok::<RecordBatch, FlightError>));
        let flight_stream = FlightDataEncoderBuilder::new()
            .with_flight_descriptor(Some(descriptor))
            .build(batch_stream)
            .filter_map(|res| async move { res.ok() });

        let resp = self
            .inner
            .do_put(Request::new(flight_stream))
            .await
            .map_err(|e| format!("Arrow Flight DoPut failed: {e}"))?;
        let mut ack_stream = resp.into_inner();
        while ack_stream
            .message()
            .await
            .map_err(|e| format!("Arrow Flight DoPut ack error: {e}"))?
            .is_some()
        {}
        Ok(rows)
    }

    /// Pulls all [`RecordBatch`]es from `channel_key` over gRPC `DoGet`.
    ///
    /// # Errors
    /// Returns an error string if gRPC transport or Arrow IPC decoding fails.
    pub async fn pull_batches(&mut self, channel_key: &str) -> Result<Vec<RecordBatch>, String> {
        let ticket = Ticket::new(channel_key.to_string());
        let resp = self
            .inner
            .do_get(Request::new(ticket))
            .await
            .map_err(|e| format!("Arrow Flight DoGet failed: {e}"))?;
        let flight_stream = resp
            .into_inner()
            .map_err(|status| FlightError::Tonic(Box::new(status)));
        let mut batch_stream = FlightRecordBatchStream::new_from_flight_data(flight_stream);
        let mut out = Vec::new();
        while let Some(batch) = batch_stream
            .try_next()
            .await
            .map_err(|e| format!("Arrow Flight decode error: {e}"))?
        {
            out.push(batch);
        }
        Ok(out)
    }
}

/// Engine sink node that ships incoming batches to a remote worker over Arrow Flight.
pub struct FlightSinkNode {
    /// Target Arrow Flight gRPC endpoint.
    pub endpoint: String,
    /// Unique distributed channel key (`<run_id>/<link_id>`).
    pub channel_key: String,
}

impl Node for FlightSinkNode {
    /// Collects incoming batches and streams them to the Flight gRPC service.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut batches = Vec::new();
            while let Some(batch) = io.input.recv().await {
                if batch.num_rows() > 0 {
                    batches.push(batch);
                }
            }
            let mut client = FlightLinkClient::connect(&self.endpoint)
                .await
                .map_err(Diagnostic::error)?;
            client
                .push_batches(&self.channel_key, batches)
                .await
                .map_err(Diagnostic::error)?;
            Ok(())
        })
    }
}

/// Engine source node that pulls Arrow batches from a remote worker over Arrow Flight.
pub struct FlightSourceNode {
    /// Source Arrow Flight gRPC endpoint.
    pub endpoint: String,
    /// Unique distributed channel key (`<run_id>/<link_id>`).
    pub channel_key: String,
}

impl Node for FlightSourceNode {
    /// Streams batches from the Flight gRPC service into the downstream pipeline stage.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut client = FlightLinkClient::connect(&self.endpoint)
                .await
                .map_err(Diagnostic::error)?;
            let batches = client
                .pull_batches(&self.channel_key)
                .await
                .map_err(Diagnostic::error)?;
            for batch in batches {
                if !io.output.send(batch).await {
                    break;
                }
            }
            Ok(())
        })
    }
}
