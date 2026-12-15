//! Reimplementation of some pieces of <https://github.com/superfly/corrosion/blob/main/crates/corro-agent/src/api/public/pubsub.rs>
//!
//! The Corrosion code was too linked to HTTP, which we may or may not use

use crate::{codec::PrefixedBuf, db::SplitPoolReadExt};
use bytes::Bytes;
use camino::Utf8PathBuf as PathBuf;
use corro_api_types::{QueryEventMeta, Statement};
use corro_types::{agent::SplitPool, pubsub::MatcherLoopConfig, schema::Schema, updates::Handle};
pub use corro_types::{
    api::{ChangeId, QueryEvent, TypedQueryEvent, sqlite::ChangeType},
    pubsub::{MatchCandidates, MatcherError, MatcherHandle, SubsManager},
};
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{broadcast, mpsc},
    task::block_in_place,
};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, info, warn};
use tripwire::Tripwire;
use uuid::Uuid;

mod registry;

use registry::StreamEnd;
pub use registry::SubscriptionMetrics;

#[derive(Clone)]
pub struct SubscriptionEvent {
    pub buff: Bytes,
    pub meta: QueryEventMeta,
}

#[derive(Debug, thiserror::Error)]
pub enum MatcherUpsertError {
    #[error(transparent)]
    Pool(#[from] corro_types::sqlite::SqlitePoolError),
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
    #[error("could not expand sql statement")]
    CouldNotExpand,
    #[error(transparent)]
    NormalizeStatement(#[from] Box<corro_types::pubsub::NormalizeStatementError>),
    #[error(transparent)]
    Matcher(#[from] MatcherError),
    #[error("found a subscription, but missing broadcaster")]
    MissingBroadcaster,
}

#[derive(Debug, thiserror::Error)]
pub enum CatchUpError {
    #[error(transparent)]
    Pool(#[from] corro_types::sqlite::SqlitePoolError),
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
    #[error(transparent)]
    Send(#[from] mpsc::error::SendError<SubscriptionEvent>),
    #[error(transparent)]
    Serialization(#[from] std::io::Error),
    #[error(transparent)]
    Matcher(#[from] MatcherError),
    #[error(transparent)]
    Join(#[from] tokio::task::JoinError),
}

pub type BodySender = mpsc::Sender<Bytes>;

pub const SERVER_QUERY: &str = "SELECT endpoint,icao,token FROM servers";
pub const DC_QUERY: &str = "SELECT ip,port,icao FROM dc";
pub const FILTER_QUERY: &str = "SELECT filter FROM filter";
pub const NODE_QUERY: &str =
    "SELECT ip,port,icao,capabilities,dim,outgoing,incoming,round FROM node";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SubParamsv1 {
    /// The query being subscribed to
    #[serde(rename = "q")]
    pub query: Statement,
    /// Starts after this point instead of with a snapshot. Ignored if its matcher
    /// was removed or has purged the changes after it.
    #[serde(default, rename = "r", skip_serializing_if = "Option::is_none")]
    pub resume: Option<ResumePoint>,
    #[serde(default, rename = "s")]
    pub skip_rows: bool,
    /// The maximum amount in bytes that can be buffered before being sent
    ///
    /// If events are buffered below this threshold, they will be emitted on
    /// the next `max_time` interval
    #[serde(default = "max_buffer", rename = "mb")]
    pub max_buffer: u16,
    /// The maximum amount of time that buffered events beneath the `max_buffer`
    /// threshold will be kept before being sent
    ///
    /// Defaults to 10ms
    #[serde(default = "max_time", rename = "mt")]
    pub max_time: Duration,
    /// The [`Matcher`] will buffer change notifications up to this time before emitting
    /// them, or until the notification buffer reaches the [`Self::change_threshold`]
    ///
    /// Note that this will only apply to the matcher if this is the first subscriber
    /// as it affects the single unique [`Matcher`] for each query, not this
    /// individual subscriber
    #[serde(default = "process_interval", rename = "d")]
    pub process_interval: Duration,
    /// The [`Matcher`] will buffer change notifications up to this count before
    /// emitting them, or up until the next [`Self::process_interval`]
    ///
    /// Note that this will only apply to the matcher if this is the first subscriber
    /// as it affects the single unique [`Matcher`] for each query, not this
    /// individual subscriber
    #[serde(default = "change_threshold", rename = "t")]
    pub change_threshold: usize,
}

impl SubParamsv1 {
    /// Creates [`Self`] with the specified query and the rest of the items
    /// set to their default
    pub fn new(query: &str) -> Self {
        Self {
            query: query.into(),
            resume: None,
            skip_rows: false,
            max_buffer: max_buffer(),
            max_time: max_time(),
            process_interval: process_interval(),
            change_threshold: change_threshold(),
        }
    }
}

/// A position in the changes of a matcher.
///
/// Change ids are only valid for the matcher that assigned them.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumePoint {
    #[serde(rename = "m")]
    matcher: Uuid,
    #[serde(rename = "c")]
    change: ChangeId,
}

impl ResumePoint {
    /// The point after `change`, which was assigned by `matcher`.
    #[inline]
    pub fn new(matcher: Uuid, change: ChangeId) -> Self {
        Self { matcher, change }
    }

    #[inline]
    pub fn matcher(&self) -> Uuid {
        self.matcher
    }

    #[inline]
    pub fn change(&self) -> ChangeId {
        self.change
    }
}

/// The first events of a subscription stream.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum StreamStart {
    /// The current state of the query, then its changes.
    #[default]
    #[serde(rename = "s")]
    Snapshot,
    /// The changes after the requested [`ResumePoint`].
    #[serde(rename = "r")]
    Resumed,
}

/// Where a subscription to an existing matcher starts.
#[derive(Copy, Clone, Debug)]
enum CatchUp {
    Snapshot,
    /// The changes after this id.
    From(ChangeId),
}

/// The default [`SubParamsv1::process_interval`]
///
/// A committed change can sit in the matcher for up to this long before
/// subscribers are notified
#[inline]
pub const fn process_interval() -> Duration {
    Duration::from_millis(100)
}

/// The default [`SubParamsv1::change_threshold`]
#[inline]
pub const fn change_threshold() -> usize {
    1000
}

/// The default [`SubParamsv1::max_time`]
#[inline]
pub const fn max_time() -> Duration {
    Duration::from_millis(10)
}

/// The default [`SubParamsv1::max_buffer`]
#[inline]
pub const fn max_buffer() -> u16 {
    1500 /* Ethernet MTU */ - 20 /* max size of a quic header */
}

async fn expand_sql(sp: &SplitPool, stmt: &Statement) -> Result<String, MatcherUpsertError> {
    let conn = sp.read_readonly().await?;

    let mut prepped = conn.prepare(stmt.query())?;
    match stmt {
        Statement::Simple(_)
        | Statement::Verbose {
            params: None,
            named_params: None,
            ..
        } => {}
        Statement::WithParams(_, params)
        | Statement::Verbose {
            params: Some(params),
            ..
        } => {
            for (i, param) in params.iter().enumerate() {
                prepped.raw_bind_parameter(i + 1, param)?;
            }
        }
        Statement::WithNamedParams(_, params)
        | Statement::Verbose {
            named_params: Some(params),
            ..
        } => {
            for (k, v) in params.iter() {
                let idx = match prepped.parameter_index(k)? {
                    Some(idx) => idx,
                    None => continue,
                };
                prepped.raw_bind_parameter(idx, v)?;
            }
        }
    }

    prepped
        .expanded_sql()
        .ok_or(MatcherUpsertError::CouldNotExpand)
}

#[inline]
fn handle_sub_event(
    max_size: u16,
    buf: &mut PrefixedBuf,
    event: SubscriptionEvent,
    last_change_id: &mut ChangeId,
) -> Option<Bytes> {
    if let QueryEventMeta::EndOfQuery(Some(change_id)) | QueryEventMeta::Change(change_id) =
        event.meta
    {
        if !last_change_id.is_zero() && change_id > *last_change_id + 1 {
            warn!(
                ?change_id,
                ?last_change_id,
                "non-contiguous change id (> + 1) received"
            );
        } else if !last_change_id.is_zero() && change_id == *last_change_id {
            warn!(?change_id, ?last_change_id, "duplicate change id received");
        } else if change_id < *last_change_id {
            warn!(?change_id, ?last_change_id, "smaller change id received");
        }
        *last_change_id = change_id;
    }

    buf.extend_capped(&event.buff, max_size)
}

const MAX_EVENTS_BUFFER_SIZE: usize = 10240;

#[inline]
pub fn error_to_sub_event(
    buf: &mut PrefixedBuf,
    e: impl compact_str::ToCompactString,
) -> SubscriptionEvent {
    query_to_sub_event(buf, QueryEvent::Error(e.to_compact_string())).unwrap()
}

#[inline]
pub fn query_to_sub_event(
    buf: &mut PrefixedBuf,
    query_evt: QueryEvent,
) -> std::io::Result<SubscriptionEvent> {
    Ok(SubscriptionEvent {
        buff: buf.write_json(&query_evt)?,
        meta: query_evt.meta(),
    })
}

pub async fn catch_up_sub_from(
    matcher: &MatcherHandle,
    from: ChangeId,
    evt_tx: &mpsc::Sender<SubscriptionEvent>,
) -> Result<ChangeId, CatchUpError> {
    let (q_tx, mut q_rx) = mpsc::channel(MAX_EVENTS_BUFFER_SIZE);

    let task = tokio::spawn({
        let evt_tx = evt_tx.clone();
        async move {
            let mut buf = PrefixedBuf::new();
            while let Some(event) = q_rx.recv().await {
                evt_tx.send(query_to_sub_event(&mut buf, event)?).await?;
            }
            Ok::<_, CatchUpError>(())
        }
    });

    let last_change_id = {
        let conn = matcher.pool().get().await?;
        block_in_place(|| matcher.changes_since(from, &conn, q_tx))?
    };

    task.await??;

    Ok(last_change_id)
}

pub async fn catch_up_sub_anew(
    matcher: &MatcherHandle,
    evt_tx: &mpsc::Sender<SubscriptionEvent>,
) -> Result<ChangeId, CatchUpError> {
    let (q_tx, mut q_rx) = mpsc::channel(MAX_EVENTS_BUFFER_SIZE);

    let task = tokio::spawn({
        let evt_tx = evt_tx.clone();
        async move {
            let mut buf = PrefixedBuf::new();
            while let Some(event) = q_rx.recv().await {
                evt_tx.send(query_to_sub_event(&mut buf, event)?).await?;
            }
            Ok::<_, CatchUpError>(())
        }
    });

    let last_change_id = {
        let mut conn = matcher.pool().get().await?;
        block_in_place(|| {
            let conn_tx = conn.transaction()?;
            matcher.all_rows(&conn_tx, q_tx)
        })?
    };

    task.await??;

    Ok(last_change_id)
}

/// Forwards subscription events from the broadcaster to the individual subscriber
async fn forward_sub_to_sender(
    handle: MatcherHandle,
    mut sub_rx: broadcast::Receiver<SubscriptionEvent>,
    tx: mpsc::Sender<SubscriptionEvent>,
    skip_rows: bool,
) -> StreamEnd {
    info!(sub_id = %handle.id(), "forwarding subscription events to a sender");

    loop {
        // Biased so a closed subscriber takes precedence as the end reason
        let eve = tokio::select! {
            biased;
            _ = tx.closed() => {
                debug!(sub_id = %handle.id(), "subscriber closed, stopping forwarding");
                return StreamEnd::SubscriberLeft;
            },
            _ = handle.cancelled() => {
                info!(sub_id = %handle.id(), "subscription cancelled, aborting forwarding bytes to subscriber");
                return StreamEnd::MatcherStopped;
            },
            res = sub_rx.recv() => {
                match res {
                    Ok(eve) => eve,
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        warn!(sub_id = %handle.id(), skipped, "subscription skipped events");
                        return StreamEnd::Lagged;
                    },
                    Err(broadcast::error::RecvError::Closed) => {
                        info!(sub_id = %handle.id(), "events sender closed");
                        return StreamEnd::MatcherStopped;
                    },
                }
            },
        };

        if skip_rows
            && matches!(
                eve.meta,
                QueryEventMeta::Columns | QueryEventMeta::Row(_) | QueryEventMeta::EndOfQuery(_)
            )
        {
            continue;
        }
        if let Err(e) = tx.send(eve).await {
            tracing::debug!(sub_id = %handle.id(), "could not send subscription event to channel: {e}");
            return StreamEnd::SubscriberLeft;
        }
    }
}

/// A send failure means the subscriber closed.
fn catch_up_end(error: &CatchUpError) -> StreamEnd {
    if matches!(error, CatchUpError::Send(_)) {
        StreamEnd::SubscriberLeft
    } else {
        StreamEnd::CatchUpFailed
    }
}

/// Whether `matcher` holds every change after `change`. Matchers purge old changes.
async fn holds_changes_after(matcher: &MatcherHandle, change: ChangeId) -> bool {
    let conn = match matcher.pool().get().await {
        Ok(conn) => conn,
        Err(error) => {
            warn!(sub_id = %matcher.id(), %error, "failed to get subscription connection");
            return false;
        }
    };

    let min = block_in_place(|| {
        conn.query_row("SELECT COALESCE(MIN(id), 0) FROM changes", [], |row| {
            row.get::<_, u64>(0)
        })
    });

    match min {
        Ok(min) => change.0 + 1 >= min,
        Err(error) => {
            warn!(sub_id = %matcher.id(), %error, "failed to read subscription changes");
            false
        }
    }
}

/// Catches a subscriber up to an existing matcher, then forwards its events.
async fn catch_up_sub(
    matcher: MatcherHandle,
    catch_up: CatchUp,
    params: SubParamsv1,
    sub_rx: broadcast::Receiver<SubscriptionEvent>,
    evt_tx: mpsc::Sender<SubscriptionEvent>,
) -> StreamEnd {
    use futures::FutureExt as _;

    let subscriber = evt_tx.clone();
    let handle = matcher.clone();

    match catch_up_and_forward(matcher, catch_up, params, sub_rx, evt_tx).await {
        // A closed subscriber or stopped matcher also fails the catch up
        StreamEnd::CatchUpFailed if subscriber.is_closed() => StreamEnd::SubscriberLeft,
        StreamEnd::CatchUpFailed if handle.cancelled().now_or_never().is_some() => {
            StreamEnd::MatcherStopped
        }
        end => end,
    }
}

async fn catch_up_and_forward(
    matcher: MatcherHandle,
    catch_up: CatchUp,
    params: SubParamsv1,
    mut sub_rx: broadcast::Receiver<SubscriptionEvent>,
    evt_tx: mpsc::Sender<SubscriptionEvent>,
) -> StreamEnd {
    tracing::debug!(?params, "catching up sub");

    let mut buf = PrefixedBuf::new();

    // buffer events while we catch up...
    let (queue_tx, mut queue_rx) = mpsc::channel(MAX_EVENTS_BUFFER_SIZE);

    let cancel = CancellationToken::new();
    // just in case...
    let _drop_guard = cancel.clone().drop_guard();

    let queue_task = tokio::spawn({
        let cancel = cancel.clone();
        async move {
            loop {
                let eve = tokio::select! {
                    _ = cancel.cancelled() => {
                        break;
                    },
                    Ok(res) = sub_rx.recv() => res,
                    else => break
                };

                if let QueryEventMeta::Change(change_id) = eve.meta
                    && let Err(_e) = queue_tx.try_send((eve.buff, change_id))
                {
                    return Err(eyre::eyre!(
                        "catching up too slowly, gave up after buffering {MAX_EVENTS_BUFFER_SIZE} events"
                    ));
                }
            }
            Ok(sub_rx)
        }
    });

    let mut last_change_id = {
        let res = match catch_up {
            CatchUp::Snapshot => {
                if params.skip_rows {
                    let conn = match matcher.pool().get().await {
                        Ok(conn) => conn,
                        Err(e) => {
                            drop(evt_tx.send(error_to_sub_event(&mut buf, e)).await);
                            return StreamEnd::CatchUpFailed;
                        }
                    };
                    block_in_place(|| matcher.max_change_id(&conn)).map_err(CatchUpError::from)
                } else {
                    catch_up_sub_anew(&matcher, &evt_tx).await
                }
            }
            CatchUp::From(from) => catch_up_sub_from(&matcher, from, &evt_tx).await,
        };

        match res {
            Ok(change_id) => change_id,
            Err(e) => {
                let end = catch_up_end(&e);
                if end == StreamEnd::CatchUpFailed {
                    drop(evt_tx.send(error_to_sub_event(&mut buf, e)).await);
                }
                return end;
            }
        }
    };

    let mut min_change_id = last_change_id + 1;
    info!(sub_id = %matcher.id(), "minimum expected change id: {min_change_id:?}");

    let mut pending_event = None;

    let last_sub_change_id = match queue_rx.try_recv() {
        Ok((event_buf, change_id)) => {
            info!(sub_id = %matcher.id(), "last change id received by subscription: {change_id:?}");
            pending_event = Some((event_buf, change_id));
            Some(change_id)
        }
        Err(mpsc::error::TryRecvError::Empty) => {
            let last_change_id_sent = matcher.last_change_id_sent();
            info!(?last_change_id_sent, "last change id sent by subscription");
            if last_change_id_sent <= last_change_id {
                None
            } else {
                Some(last_change_id_sent)
            }
        }
        Err(mpsc::error::TryRecvError::Disconnected) => {
            // abnormal
            drop(
                evt_tx
                    .send(error_to_sub_event(&mut buf, "exceeded events buffer"))
                    .await,
            );
            return StreamEnd::CatchUpFailed;
        }
    };

    if let Some(change_id) = last_sub_change_id {
        debug!(sub_id = %matcher.id(), "got a change to check: {change_id:?}");
        for i in 0..5 {
            min_change_id = last_change_id + 1;

            if change_id >= min_change_id {
                // missed some updates!
                info!(sub_id = %matcher.id(), "attempt #{} to catch up subscription from change id: {change_id:?} (last: {last_change_id:?})", i+1);

                let res = catch_up_sub_from(&matcher, last_change_id, &evt_tx).await;

                match res {
                    Ok(new_last_change_id) => last_change_id = new_last_change_id,
                    Err(e) => {
                        let end = catch_up_end(&e);
                        if end == StreamEnd::CatchUpFailed {
                            drop(evt_tx.send(error_to_sub_event(&mut buf, e)).await);
                        }
                        return end;
                    }
                }
            } else {
                break;
            }
            // TODO: corrosion just has a comment "sleep for 100 milliseconds", which is utterly
            // useless, _WHY_ are we sleeping!?
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if change_id >= min_change_id {
            drop(
                evt_tx
                    .send(error_to_sub_event(
                        &mut buf,
                        "could not catch up to changes in 5 attempts",
                    ))
                    .await,
            );
            return StreamEnd::CatchUpFailed;
        }
    }

    info!(
        ?last_change_id,
        ?last_sub_change_id,
        "subscription is caught up, no gaps in change id"
    );

    if let Some((event_buf, change_id)) = pending_event {
        info!(sub_id = %matcher.id(), "had a pending event we popped from the queue, id: {change_id:?} (last change id: {last_change_id:?})");
        if change_id > last_change_id {
            info!(sub_id = %matcher.id(), "change was more recent, sending!");
            if let Err(_e) = evt_tx
                .send(SubscriptionEvent {
                    buff: event_buf,
                    meta: QueryEventMeta::Change(change_id),
                })
                .await
            {
                warn!("could not send buffered events to subscriber, receiver must be gone!");
                return StreamEnd::SubscriberLeft;
            }

            last_change_id = change_id;
        }
    }

    // cancel the task that was buffering changes as we've now caught up to where
    // the head change was when the queue started
    cancel.cancel();

    info!(?last_change_id, "processing buffered changes");
    while let Some((event_buf, change_id)) = queue_rx.recv().await {
        if change_id <= last_change_id {
            debug!(?change_id, "change already applied");
            continue;
        }

        debug!(?change_id, "buffered change");
        if let Err(_e) = evt_tx
            .send(SubscriptionEvent {
                buff: event_buf,
                meta: QueryEventMeta::Change(change_id),
            })
            .await
        {
            warn!(sub_id = %matcher.id(), "could not send buffered events to subscriber, receiver must be gone!");
            return StreamEnd::SubscriberLeft;
        }

        last_change_id = change_id;
    }

    let sub_rx = match queue_task.await {
        Ok(Ok(sub_rx)) => sub_rx,
        Ok(Err(e)) => {
            drop(evt_tx.send(error_to_sub_event(&mut buf, e)).await);
            return StreamEnd::CatchUpFailed;
        }
        Err(e) => {
            drop(evt_tx.send(error_to_sub_event(&mut buf, e)).await);
            return StreamEnd::CatchUpFailed;
        }
    };

    // The initial state was sent by the catch up, skip the matcher's copy
    forward_sub_to_sender(matcher, sub_rx, evt_tx, true).await
}

/// Broadcasts a matcher's events until it stops, then retires it.
async fn process_sub_channel(
    registry: registry::MatcherRegistry,
    handle: MatcherHandle,
    tx: broadcast::Sender<SubscriptionEvent>,
    mut evt_rx: mpsc::Receiver<QueryEvent>,
) {
    let mut buf = PrefixedBuf::new();

    while let Some(query_evt) = evt_rx.recv().await {
        match query_to_sub_event(&mut buf, query_evt) {
            // No receivers is not an error, subscribers may be catching up
            Ok(b) => drop(tx.send(b)),
            Err(e) => {
                drop(tx.send(error_to_sub_event(&mut buf, e)));
                break;
            }
        }
    }

    debug!(sub_id = %handle.id(), "subscription query channel done");
    registry.retire(&handle);
}

/// Corrosion uses a "tripwire" handle to signal to end async tasks, this just
/// wraps it so it's easier to use, and removes boilerplate
pub struct Trip {
    tripwire: tripwire::Tripwire,
    worker: tripwire::TripwireWorker<tokio_stream::wrappers::ReceiverStream<()>>,
    tx: tokio::sync::mpsc::Sender<()>,
}

impl Trip {
    #[inline]
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        let (tripwire, worker, tx) = tripwire::Tripwire::new_simple();
        Self {
            tripwire,
            worker,
            tx,
        }
    }

    #[inline]
    pub fn tripwire(&self) -> tripwire::Tripwire {
        self.tripwire.clone()
    }

    #[inline]
    pub async fn shutdown(self) {
        self.tx.send(()).await.ok();
        self.worker.await;
        spawn::wait_for_all_pending_handles().await;
    }
}

/// The context needed to create and manage subscriptions
///
/// Only one may exist per [`SubsManager`], clone it to share it.
#[derive(Clone)]
pub struct PubsubContext {
    schema: Arc<Schema>,
    pool: SplitPool,
    registry: registry::MatcherRegistry,
    /// The path where subscriptions are stored
    path: PathBuf,
    tripwire: Tripwire,
}

impl PubsubContext {
    /// Creates a new [`Self`], removing any existing subscriptions at `path`.
    ///
    /// Subscriptions are never restored, state of the world is required for
    /// both mutators and subscribers
    pub fn new(
        subs: SubsManager,
        path: PathBuf,
        pool: SplitPool,
        schema: Arc<Schema>,
        tripwire: Tripwire,
        metrics: SubscriptionMetrics,
    ) -> eyre::Result<Self> {
        if path.exists() {
            use eyre::WrapErr;
            std::fs::remove_dir_all(&path)
                .wrap_err_with(|| format!("failed to cleanup existing subscription path {path}"))?;
        }

        Ok(Self {
            registry: registry::MatcherRegistry::new(subs, metrics),
            path,
            pool,
            schema,
            tripwire,
        })
    }

    /// Creates a subscription for the specified [`PubsubContext`]
    ///
    /// Database mutations that match the query specified in the params will
    /// cause subscription events to be emitted to the receiver.
    pub async fn subscribe(&self, params: SubParamsv1) -> Result<Subscription, MatcherUpsertError> {
        let query = expand_sql(&self.pool, &params.query).await?;

        let (matcher, created) = self.registry.subscribe(
            &query,
            params.query.query(),
            registry::MatcherParams {
                path: &self.path,
                schema: &self.schema,
                pool: &self.pool,
                tripwire: self.tripwire.clone(),
                loop_config: MatcherLoopConfig {
                    changes_threshold: params.change_threshold,
                    process_buffer_interval: params.process_interval,
                    ..Default::default()
                },
            },
        )?;

        let handle = matcher.handle().clone();
        let events = matcher.events();
        // Before the event task starts, so the initial state is received
        let sub_rx = events.subscribe();
        let (tx, rx) = mpsc::channel(MAX_EVENTS_BUFFER_SIZE);

        let label = matcher.label();
        let registry = matcher.registry();
        let id = handle.id();

        let start = if let Some(created) = created {
            tokio::spawn(
                process_sub_channel(
                    registry.clone(),
                    handle.clone(),
                    events.clone(),
                    created.evt_rx,
                )
                .instrument(tracing::info_span!("process", sub_id = %id)),
            );

            tokio::spawn(
                async move {
                    let end = forward_sub_to_sender(handle, sub_rx, tx, params.skip_rows).await;
                    registry.record_end(label, end);
                }
                .instrument(tracing::info_span!("forward", sub_id = %id)),
            );

            StreamStart::Snapshot
        } else {
            let catch_up = match params.resume {
                Some(point)
                    if point.matcher == id && holds_changes_after(&handle, point.change).await =>
                {
                    CatchUp::From(point.change)
                }
                _ => CatchUp::Snapshot,
            };

            tokio::spawn(
                async move {
                    let end = catch_up_sub(handle, catch_up, params, sub_rx, tx).await;
                    registry.record_end(label, end);
                }
                .instrument(tracing::info_span!("catchup", sub_id = %id)),
            );

            match catch_up {
                CatchUp::Snapshot => StreamStart::Snapshot,
                CatchUp::From(_) => StreamStart::Resumed,
            }
        };

        Ok(Subscription {
            query_hash: matcher.handle().hash().to_owned(),
            id,
            start,
            rx,
            matcher,
        })
    }

    pub async fn shutdown(&self) {
        self.registry.shutdown().await;

        // Just to be sure, completely nuke the entire subscription directory
        match std::fs::remove_dir_all(&self.path) {
            Ok(_) => tracing::info!(path = %self.path, "removed subscription directory"),
            Err(error) => {
                tracing::error!(path = %self.path, %error, "failed to remove subscription directory");
            }
        }
    }
}

/// A subscription to a query.
///
/// Dropping it ends the subscription. Subscriptions to the same query share a
/// matcher, which is removed when the last one is dropped.
pub struct Subscription {
    /// The matcher id, the same for every subscription to the query.
    pub id: Uuid,
    pub query_hash: String,
    pub start: StreamStart,
    rx: mpsc::Receiver<SubscriptionEvent>,
    matcher: registry::MatcherRef,
}

impl Subscription {
    /// Receives the next event. `None` if the subscription has ended.
    #[inline]
    pub async fn recv(&mut self) -> Option<SubscriptionEvent> {
        self.rx.recv().await
    }
}

/// An async stream that buffers events, used by senders to batch changes
///
/// This buffers up to a maximum size, or a certain amount of time has passed
/// since the last emitted buffer set
pub struct BufferingSubStream {
    rx: mpsc::Receiver<SubscriptionEvent>,
    _matcher: Option<registry::MatcherRef>,
    id: Uuid,
    max_size: u16,
    max_time: Duration,
    sleep: std::pin::Pin<Box<tokio::time::Sleep>>,
    change_id: ChangeId,
    buffer: PrefixedBuf,
}

impl BufferingSubStream {
    /// Buffers the events of `sub`, which ends when this is dropped.
    #[inline]
    pub fn new(sub: Subscription, max_size: u16, max_time: Duration) -> Self {
        let mut this = Self::from_receiver(sub.rx, max_size, max_time);
        this.id = sub.id;
        this._matcher = Some(sub.matcher);
        this
    }

    /// Buffers the events of `rx`.
    #[inline]
    pub fn from_receiver(
        rx: mpsc::Receiver<SubscriptionEvent>,
        max_size: u16,
        max_time: Duration,
    ) -> Self {
        let sleep = Box::pin(tokio::time::sleep(max_time));

        Self {
            rx,
            _matcher: None,
            id: Uuid::nil(),
            max_size,
            max_time,
            sleep,
            change_id: ChangeId(0),
            buffer: PrefixedBuf::new(),
        }
    }

    /// Drains the stream, must be called until `None` is returned
    #[inline]
    pub async fn drain(&mut self) -> Option<Bytes> {
        let span = tracing::info_span!("sub event", sub_id = %self.id);
        {
            while let Some(event) = self.rx.recv().await {
                let _sg = span.enter();
                if let Some(bytes) =
                    handle_sub_event(self.max_size, &mut self.buffer, event, &mut self.change_id)
                {
                    return Some(bytes);
                }
            }
        }

        self.buffer.freeze()
    }

    #[inline]
    pub fn pop(&mut self) -> Option<Bytes> {
        self.rx
            .try_recv()
            .ok()
            .and_then(|event| handle_sub_event(0, &mut self.buffer, event, &mut self.change_id))
            .or_else(|| self.buffer.freeze())
    }
}

use std::task::Poll;

impl futures::Stream for BufferingSubStream {
    type Item = Bytes;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        // Drain all queued events; `poll_recv` only registers a waker when it
        // returns `Pending`, so we must poll it until then
        loop {
            match self.rx.poll_recv(cx) {
                Poll::Ready(Some(eve)) => {
                    let span = tracing::info_span!("sub event", sub_id = %self.id);

                    // We can't borrow multiple mutable fields from a pin, thus this weird copy
                    let mut cid = self.change_id;
                    let maybe_buf = span.in_scope(|| {
                        handle_sub_event(self.max_size, &mut self.buffer, eve, &mut cid)
                    });
                    self.change_id = cid;

                    // This will be Some if the buffer was over the configured maximum
                    if let Some(buf) = maybe_buf {
                        let new_time = tokio::time::Instant::now() + self.max_time;
                        self.sleep.as_mut().reset(new_time);
                        return Poll::Ready(Some(buf));
                    }
                }
                // Flush any still buffered events before ending the stream
                Poll::Ready(None) => return Poll::Ready(self.buffer.freeze()),
                Poll::Pending => break,
            }
        }

        // If we didn't receive a new buffer, check if we have buffered events
        // and the configured timeout has elapsed
        if let Poll::Ready(()) = self.sleep.as_mut().poll(cx) {
            let new_time = tokio::time::Instant::now() + self.max_time;
            self.sleep.as_mut().reset(new_time);

            if let Some(buf) = self.buffer.freeze() {
                return Poll::Ready(Some(buf));
            }
        }

        Poll::Pending
    }
}

/// Reads the next length-prefixed chunk from the bytes
///
/// Returns `Some` with the chunk if there is a complete chunk,
/// advancing the input to the next chunk
#[inline]
pub fn read_length_prefixed_bytes(b: &mut Bytes) -> Option<Bytes> {
    if b.len() < 2 {
        return None;
    }

    let len = u16::from_le_bytes([b[0], b[1]]) as usize;

    if len > b.len() - 2 {
        return None;
    }

    let _b = b.split_to(2);
    Some(b.split_to(len))
}

/// The read side of a [`BufferingSubStream`]
///
/// This is an iterator over the events in a discrete block of events
///
/// This is intentionally sans-io for easier testing
pub struct SubscriptionStream {
    buf: Bytes,
}

impl SubscriptionStream {
    #[inline]
    pub fn new(buf: Bytes) -> Self {
        Self { buf }
    }

    #[inline]
    pub fn length_prefixed(buf: &mut Bytes) -> Option<Self> {
        Some(Self {
            buf: read_length_prefixed_bytes(buf)?,
        })
    }
}

impl Iterator for SubscriptionStream {
    type Item = Result<QueryEvent, serde_json::Error>;

    fn next(&mut self) -> Option<Self::Item> {
        let b = read_length_prefixed_bytes(&mut self.buf)?;
        Some(serde_json::from_slice(&b))
    }
}
