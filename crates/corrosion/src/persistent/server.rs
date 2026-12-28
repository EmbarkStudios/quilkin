use crate::{
    Peer, codec,
    persistent::proto,
    pubsub::{self, PubsubContext},
};
use quilkin_types::IcaoCode;
use quinn::{RecvStream, SendStream};
use std::net::{IpAddr, SocketAddr};
use tokio_stream::StreamExt;
use tracing::Instrument as _;

use super::{error::ErrorCode, update_metric};

/// The current version of the server stream
///
/// - 0: Invalid
/// - 1: The initial version
///   The first frame is a request with a magic number and version
///   All frames after are u16 length prefixed JSON
pub const VERSION: u16 = 1;

/// How often a connected node's registration is renewed.
///
/// Must stay below the reaper's threshold, which is checked where both are
/// known.
pub const NODE_REFRESH: std::time::Duration = std::time::Duration::from_secs(60);

/// Trait used by a server implementation to perform database mutations
#[async_trait::async_trait]
pub trait DbMutator: Sync + Send + Clone {
    /// A new mutation client has connected
    async fn connected(&self, peer: Peer, icao: IcaoCode, qcmp_port: u16);
    /// A node joined gossip, by either stream kind. Unlike
    /// [`Self::connected`] this says nothing about what the node serves.
    async fn joined(
        &self,
        peer: Peer,
        icao: IcaoCode,
        qcmp_port: u16,
        capabilities: quilkin_types::Capabilities,
    );
    /// A node's gossip connection ended, by either stream kind.
    async fn left(&self, peer: Peer);
    /// Queues 1 or more database mutations, returning a channel that receives
    /// the result once committed
    ///
    /// Mutations are applied in submission order, so pipelined requests can be
    /// submitted before earlier results have been received
    async fn submit(
        &self,
        peer: Peer,
        statements: &[proto::v1::ServerChange],
    ) -> tokio::sync::oneshot::Receiver<corro_types::api::ExecResponse>;
    /// A mutation client has disconnected
    async fn disconnected(&self, peer: Peer);
}

pub struct Server {
    endpoint: quinn::Endpoint,
    task: tokio::task::JoinHandle<()>,
    local_addr: SocketAddr,
    pubsub_ctx: PubsubContext,
}

struct ValidRequest {
    send: SendStream,
    recv: RecvStream,
    peer: Peer,
    request: proto::Request,
}

#[derive(thiserror::Error, Debug)]
enum InitialConnectionError {
    #[error(transparent)]
    Connection(#[from] quinn::ConnectionError),
    #[error(transparent)]
    Read(#[from] codec::LengthReadError),
    #[error(transparent)]
    Handshake(#[from] proto::Error),
    #[error(transparent)]
    Write(#[from] quinn::WriteError),
}

impl From<quinn::ReadError> for InitialConnectionError {
    fn from(value: quinn::ReadError) -> Self {
        Self::Read(codec::LengthReadError::Read(value))
    }
}

impl InitialConnectionError {
    fn is_clean_disconnect(&self) -> bool {
        matches!(
            self,
            Self::Connection(
                quinn::ConnectionError::ApplicationClosed(_)
                    | quinn::ConnectionError::LocallyClosed
            )
        )
    }
}

#[derive(thiserror::Error, Debug)]
enum IoLoopError {
    #[error(transparent)]
    Read(#[from] codec::LengthReadError),
    #[error(transparent)]
    Serialization(#[from] std::io::Error),
    #[error(transparent)]
    Write(#[from] quinn::WriteError),
}

impl IoLoopError {
    fn is_clean_peer_reset(&self) -> bool {
        let ok = ErrorCode::Ok as u64;
        match self {
            Self::Read(
                codec::LengthReadError::Read(quinn::ReadError::Reset(code))
                | codec::LengthReadError::ReadExact(quinn::ReadExactError::ReadError(
                    quinn::ReadError::Reset(code),
                )),
            )
            | Self::Write(quinn::WriteError::Stopped(code)) => code.into_inner() == ok,
            _ => false,
        }
    }
}

impl From<IoLoopError> for ErrorCode {
    fn from(value: IoLoopError) -> Self {
        match value {
            IoLoopError::Read(read) => (&read).into(),
            IoLoopError::Write(_) => Self::ClientClosed,
            IoLoopError::Serialization(_) => Self::InternalServerError,
        }
    }
}

impl Server {
    fn transport_config() -> quinn::TransportConfig {
        let mut tc = quinn::TransportConfig::default();
        // By default quinn uses an idle timeout of 30 seconds
        tc.keep_alive_interval(Some(std::time::Duration::from_secs(20)));
        tc
    }

    /// `qcmp_port` is advertised to subscribers so they can measure this
    /// server; `None` when it serves no QCMP.
    pub fn new_unencrypted(
        addr: SocketAddr,
        mutator: impl DbMutator + 'static,
        subs: PubsubContext,
        metrics: super::Metrics,
        qcmp_port: Option<u16>,
    ) -> std::io::Result<Self> {
        let mut sc = quinn_plaintext::server_config();
        sc.transport_config(std::sync::Arc::new(Self::transport_config()));

        let endpoint = quinn::Endpoint::server(sc, addr)?;

        let local_addr = endpoint.local_addr()?;
        let ep = endpoint.clone();
        let pubsub_ctx = subs.clone();

        let task = tokio::task::spawn(async move {
            while let Some(inc) = ep.accept().await {
                if !inc.remote_address_validated() {
                    let _impossible = inc.retry();
                    continue;
                }

                let peer_ip = inc.remote_address();
                let mutator = mutator.clone();
                let usbs = subs.clone();
                let metrics = metrics.clone();

                tokio::spawn(async move {
                    let peer = match inc.remote_address().ip() {
                        IpAddr::V4(v4) => v4.to_ipv6_mapped(),
                        IpAddr::V6(v6) => v6,
                    };

                    let peer = std::net::SocketAddrV6::new(peer, inc.remote_address().port(), 0, 0);
                    tracing::debug!("accepting peer connection");

                    let connection = match inc.await {
                        Ok(c) => c,
                        Err(error) => {
                            tracing::warn!(%error, "failed to establish connection from remote peer");
                            return;
                        }
                    };

                    metrics.active.with_label_values::<&str>(&[]).inc();

                    // Periodically update the tx/rx stats of this connection
                    let mut metrics_update = tokio::time::interval(std::time::Duration::from_secs(10));

                    let stats = connection.stats();

                    let mut tx_count = 0;
                    let mut tx_bytes = 0;
                    let mut rx_count = 0;
                    let mut rx_bytes = 0;

                    update_metric(&metrics.tx_count, &mut tx_count, stats.udp_tx.datagrams);
                    update_metric(&metrics.tx_bytes, &mut tx_bytes, stats.udp_tx.bytes);
                    update_metric(&metrics.rx_count, &mut rx_count, stats.udp_rx.datagrams);
                    update_metric(&metrics.rx_bytes, &mut rx_bytes, stats.udp_rx.bytes);

                    loop {
                        tokio::select! {
                            res = connection.accept_bi() => {
                                let (send, recv) = match res {
                                    Ok(streams) => streams,
                                    Err(error) => {
                                        let error = InitialConnectionError::from(error);
                                        if !error.is_clean_disconnect() {
                                            tracing::warn!(%peer_ip, %error, "error accepting peer stream");
                                        }
                                        break;
                                    }
                                };

                                let mutator = mutator.clone();
                                let usbs = usbs.clone();

                                // Read in the task: reading a frame is not cancel safe
                                tokio::spawn(async move {
                                    match Self::read_request(peer, send, recv).await {
                                        Ok(vr) => {
                                            Self::handle_request(vr, mutator, usbs, qcmp_port).await;
                                        }
                                        Err(error) => {
                                            if !error.is_clean_disconnect() {
                                                tracing::warn!(%peer_ip, %error, "error handling peer handshake");
                                            }
                                        }
                                    }
                                });
                            }
                            _ = metrics_update.tick() => {
                                let stats = connection.stats();
                                update_metric(&metrics.tx_count, &mut tx_count, stats.udp_tx.datagrams);
                                update_metric(&metrics.tx_bytes, &mut tx_bytes, stats.udp_tx.bytes);
                                update_metric(&metrics.rx_count, &mut rx_count, stats.udp_rx.datagrams);
                                update_metric(&metrics.rx_bytes, &mut rx_bytes, stats.udp_rx.bytes);
                            }
                            reason = connection.closed() => {
                                tracing::info!(%reason, "peer closed connection");
                                break;
                            }
                        }
                    }

                    metrics.active.with_label_values::<&str>(&[]).dec();
                }.instrument(tracing::info_span!("remote connection", %peer_ip))
                );
            }
        });

        Ok(Self {
            endpoint,
            task,
            local_addr,
            pubsub_ctx,
        })
    }

    async fn read_request(
        peer: std::net::SocketAddrV6,
        send: quinn::SendStream,
        mut recv: quinn::RecvStream,
    ) -> Result<ValidRequest, InitialConnectionError> {
        macro_rules! bad_request {
            ($op:expr) => {
                match $op {
                    Ok(o) => o,
                    Err(error) => {
                        Self::close(peer, ErrorCode::BadRequest, send, recv).await;
                        return Err(error.into());
                    }
                }
            };
        }

        let request = bad_request!(codec::read_length_prefixed(&mut recv).await);
        let vb = bad_request!(proto::VersionedBuf::try_parse(&request));
        let request = bad_request!(vb.deserialize_request());

        Ok(ValidRequest {
            send,
            recv,
            peer,
            request,
        })
    }

    /// Handles a single request (really, stream)
    async fn handle_request(
        req: ValidRequest,
        mutator: impl DbMutator + 'static,
        subs: PubsubContext,
        qcmp_port: Option<u16>,
    ) {
        let ValidRequest {
            send,
            recv,
            peer,
            request,
        } = req;

        let (send, recv, result) = match request {
            proto::Request::V1(inner) => {
                v1_impl::handle_stream(inner, peer, send, recv, mutator, subs, qcmp_port).await
            }
        };

        let code = if let Err(error) = result {
            if !error.is_clean_peer_reset() {
                tracing::warn!(%peer, %error, "error handling peer connection");
            }
            error.into()
        } else {
            ErrorCode::Ok
        };

        Self::close(peer, code, send, recv).await;
    }

    #[inline]
    async fn close(peer: Peer, code: ErrorCode, mut send: SendStream, recv: RecvStream) {
        tracing::debug!(%peer, %code, "closing peer connection...");
        let _ = send.finish();
        let _ = send.reset(code.into());
        drop(recv);
        tracing::debug!(%peer, "waiting for peer to stop");
        drop(send.stopped().await);
        tracing::debug!(%peer, "peer connection closed");
    }

    /// Closes every connection, waiting up to 5s for the peers to be told.
    pub async fn shutdown(self, reason: &str) {
        self.endpoint
            .close(quinn::VarInt::from_u32(0), reason.as_bytes());
        drop(self.task.await);

        if tokio::time::timeout(std::time::Duration::from_secs(5), self.endpoint.wait_idle())
            .await
            .is_err()
        {
            tracing::warn!("connections did not close within 5s");
        }

        // Cleans up all of the subscription databases
        self.pubsub_ctx.shutdown().await;
    }

    #[inline]
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }
}

#[inline]
async fn send_response<T: proto::VersionedResponse>(
    ss: &mut SendStream,
    response: T,
) -> Result<(), IoLoopError> {
    let bytes = response.write()?;
    Ok(ss.write_chunk(bytes).await?)
}

mod v1_impl {
    use super::*;
    use proto::v1;

    /// The maximum number of requests that can be executing before the server
    /// stops reading new ones from the stream
    const MAX_INFLIGHT: usize = 64;

    async fn handle_mutate(
        req: v1::MutateRequest,
        peer: Peer,
        mut send: SendStream,
        mut recv: RecvStream,
        mutator: impl DbMutator + 'static,
    ) -> (SendStream, RecvStream, Result<(), IoLoopError>) {
        mutator.connected(peer, req.icao, req.qcmp_port).await;
        mutator
            .joined(peer, req.icao, req.qcmp_port, req.capabilities)
            .await;

        if let Err(error) = send_response(
            &mut send,
            v1::Response::Ok(v1::OkResponse::Mutate(v1::MutateResponse)),
        )
        .await
        {
            mutator.disconnected(peer).await;
            mutator.left(peer).await;
            return (send, recv, Err(error));
        }

        // Renewal runs beside the read loop rather than in a select with it:
        // reading a length prefixed frame is not cancel safe, and dropping that
        // future part way through would desynchronise the stream.
        let renewal = tokio::spawn({
            let mutator = mutator.clone();
            let (icao, qcmp_port, capabilities) = (req.icao, req.qcmp_port, req.capabilities);

            async move {
                let mut renew = tokio::time::interval_at(
                    tokio::time::Instant::now() + NODE_REFRESH,
                    NODE_REFRESH,
                );

                loop {
                    renew.tick().await;
                    mutator.joined(peer, icao, qcmp_port, capabilities).await;
                }
            }
        });

        // Responses must be sent in request order, so the reader queues each
        // request's result channel and the writer drains them in FIFO order,
        // allowing requests to execute while earlier results are being written
        let (resp_tx, mut resp_rx) = tokio::sync::mpsc::channel::<
            tokio::sync::oneshot::Receiver<corro_types::api::ExecResponse>,
        >(MAX_INFLIGHT);

        let writer = tokio::spawn(async move {
            let mut result = Ok(());
            while let Some(rx) = resp_rx.recv().await {
                let response = rx.await.unwrap_or_else(|_| corro_types::api::ExecResponse {
                    results: vec![corro_types::api::ExecResult::Error {
                        error: "mutation was dropped before being committed".into(),
                    }],
                    time: 0.0,
                    version: None,
                    actor_id: None,
                });

                let response = match codec::write_length_prefixed_json(&response) {
                    Ok(r) => r,
                    Err(error) => {
                        result = Err(IoLoopError::Serialization(error));
                        break;
                    }
                };
                if let Err(error) = send.write_chunk(response.freeze()).await {
                    result = Err(IoLoopError::Write(error));
                    break;
                }
            }

            (send, result)
        });

        let read_result = loop {
            let to_exec =
                match codec::read_length_prefixed_json::<Vec<v1::ServerChange>>(&mut recv).await {
                    Ok(to_exec) => to_exec,
                    Err(error) => break Err(IoLoopError::Read(error)),
                };

            let rx = mutator.submit(peer, &to_exec).await;
            if resp_tx.send(rx).await.is_err() {
                // the writer only ends early on error, which it will report
                break Ok(());
            }
        };

        // let the writer drain the responses for requests already submitted
        drop(resp_tx);
        let (send, write_result) = match writer.await {
            Ok(sr) => sr,
            Err(error) => {
                renewal.abort();
                mutator.disconnected(peer).await;
                mutator.left(peer).await;
                if error.is_panic() {
                    std::panic::resume_unwind(error.into_panic());
                }

                // Only runtime shutdown cancels the writer, which also
                // cancels this task
                let _never: std::convert::Infallible = std::future::pending().await;
            }
        };

        renewal.abort();
        mutator.disconnected(peer).await;
        mutator.left(peer).await;

        // a read error is either the client closing the stream or a bad frame,
        // both of which take precedence over any downstream write error
        let res = read_result.and(write_result);
        (send, recv, res)
    }

    async fn handle_subscribe(
        req: v1::SubscribeRequest,
        peer: Peer,
        mut send: SendStream,
        subs: PubsubContext,
        qcmp_port: Option<u16>,
        mutator: impl DbMutator + 'static,
    ) -> (SendStream, Result<(), IoLoopError>) {
        // Deregister on every exit path, but only for a subscriber that was
        // registered in the first place.
        let registered = req.qcmp_port.is_some() && req.icao.is_some();
        let res =
            handle_subscribe_inner(req, peer, &mut send, subs, qcmp_port, mutator.clone()).await;

        if registered {
            mutator.left(peer).await;
        }

        (send, res)
    }

    async fn handle_subscribe_inner(
        req: v1::SubscribeRequest,
        peer: Peer,
        send: &mut SendStream,
        subs: PubsubContext,
        qcmp_port: Option<u16>,
        mutator: impl DbMutator + 'static,
    ) -> Result<(), IoLoopError> {
        let max_buffer = req.params.max_buffer;
        let max_time = req.params.max_time;
        let capabilities = req.capabilities;

        // A subscriber that told us how to reach it is registered as a node, the
        // same as a mutating peer; one that did not stays invisible.
        let registration = req.qcmp_port.zip(req.icao);
        if let Some((port, icao)) = registration {
            mutator.joined(peer, icao, port, req.capabilities).await;
        }

        match subs.subscribe(req.params).await {
            Ok(sub) => {
                send_response(
                    send,
                    v1::Response::Ok(v1::OkResponse::Subscribe(v1::SubscribeResponse {
                        id: sub.id,
                        query_hash: sub.query_hash.clone(),
                        qcmp_port,
                        start: sub.start,
                    })),
                )
                .await?;

                let sub_id = sub.id;

                let mut bs = pubsub::BufferingSubStream::new(sub, max_buffer, max_time);

                // The registration carries a timestamp the reaper measures
                // against, so a connection outliving the reap threshold has to
                // renew or it would be collected while still live.
                let mut renew = tokio::time::interval_at(
                    tokio::time::Instant::now() + NODE_REFRESH,
                    NODE_REFRESH,
                );

                let mut io_loop = async || -> Result<(), IoLoopError> {
                    loop {
                        tokio::select! {
                            _ = renew.tick(), if registration.is_some() => {
                                let (port, icao) = registration.expect("guarded above");
                                mutator.joined(peer, icao, port, capabilities).await;
                            }
                            buf = bs.next() => {
                                if let Some(buf) = buf {
                                    send.write_chunk(buf).await?;
                                } else {
                                    tracing::info!(%peer, %sub_id, "subscription sender was closed");
                                    // This should maybe be an error?
                                    return Ok(());
                                }
                            }
                            res = send.stopped() => {
                                match res {
                                    Ok(code) => {
                                        tracing::info!(%peer, %sub_id, ?code, "subscriber disconnected with code");
                                    }
                                    Err(_) => {
                                        tracing::info!(%peer, %sub_id, "subscriber disconnected");
                                    }
                                }
                                return Ok(());
                            }
                        }
                    }
                };

                let res = io_loop().await;
                tracing::debug!(result = ?res, "subscription stream ended");

                res
            }
            Err(err) => {
                use pubsub::{MatcherError as Me, MatcherUpsertError as E};

                let err_str = err.to_string();
                let code = match err {
                    E::Pool(_) | E::Sqlite(_) | E::MissingBroadcaster => {
                        ErrorCode::InternalServerError
                    }
                    E::CouldNotExpand | E::NormalizeStatement(_) => ErrorCode::BadRequest,
                    E::Matcher(me) => {
                        match me {
                            Me::Lexer(_) | Me::StatementRequired |  Me::TableRequired | Me::QualificationRequired { .. } | Me::AggPrimaryKeyMissing(_, _) => ErrorCode::BadRequest,
                            Me::TableNotFound(_) | Me::TableForColumnNotFound { .. }=> ErrorCode::NotFound,
                            Me::UnsupportedStatement | Me::UnsupportedExpr { .. } | Me::JoinOnExprUnsupported { .. } => ErrorCode::Unsupported,
                            Me::Sqlite(_) | Me::NoPrimaryKey(_) | Me::TableStarNotFound { .. } | Me::MissingPrimaryKeys | Me::ChangeQueueClosedOrFull /* this could maybe be serviceunavailable */ | Me::NoChangeInserted | Me::EventReceiverClosed | Me::Unpack(_) | Me::InsertSub | Me::FromSql(_) | Me::Io(_) | Me::ChangesetEncode(_) | Me::QueueFull | Me::CannotRestoreExisting | Me::WritePermitAcquire(_) | Me::NotRunning | Me::MissingSql => ErrorCode::InternalServerError,
                        }
                    }
                };

                send_response(
                    send,
                    v1::Response::Err {
                        code: code as u16,
                        message: err_str,
                    },
                )
                .await
            }
        }
    }

    pub(super) async fn handle_stream(
        request: proto::v1::Request,
        peer: Peer,
        send: SendStream,
        recv: RecvStream,
        mutator: impl DbMutator + 'static,
        subs: PubsubContext,
        qcmp_port: Option<u16>,
    ) -> (SendStream, RecvStream, Result<(), IoLoopError>) {
        match request {
            v1::Request::Mutate(mreq) => handle_mutate(mreq, peer, send, recv, mutator).await,
            v1::Request::Subscribe(sreq) => {
                let query = sreq.params.query.query().to_owned();
                let (send, res) = handle_subscribe(sreq, peer, send, subs, qcmp_port, mutator)
                    .instrument(
                        tracing::debug_span!("subscribe", %peer, id = recv.id().index(), query),
                    )
                    .await;
                (send, recv, res)
            }
        }
    }
}
