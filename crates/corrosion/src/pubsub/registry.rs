//! Matchers shared by the subscriptions to the same query.
//!
//! A [`SharedMatcher`] is owned by the [`MatcherRef`]s of its subscriptions,
//! and is removed and stopped when the last one is dropped.

use super::{MatcherHandle, MatcherUpsertError, SubsManager, SubscriptionEvent};
use corro_types::{
    agent::SplitPool,
    pubsub::{MatcherCreated, MatcherLoopConfig},
    schema::Schema,
    updates::Handle as _,
};
use std::{
    collections::HashMap,
    sync::{Arc, Weak},
};
use tokio::sync::broadcast;
use tripwire::Tripwire;
use uuid::Uuid;

#[derive(Clone)]
pub struct SubscriptionMetrics {
    matchers: prometheus::IntGaugeVec,
    subscribers: prometheus::IntGaugeVec,
    ended: prometheus::IntCounterVec,
}

impl SubscriptionMetrics {
    pub fn new(registry: &'static prometheus::Registry) -> Self {
        static THIS: std::sync::OnceLock<SubscriptionMetrics> = std::sync::OnceLock::new();

        THIS.get_or_init(|| {
            let matchers = prometheus::register_int_gauge_vec_with_registry! {
                prometheus::opts! {
                    "corrosion_sub_matchers",
                    "Current number of subscription matchers",
                },
                &["query"],
                registry,
            }
            .unwrap();
            let subscribers = prometheus::register_int_gauge_vec_with_registry! {
                prometheus::opts! {
                    "corrosion_sub_subscribers",
                    "Current number of subscriptions",
                },
                &["query"],
                registry,
            }
            .unwrap();
            let ended = prometheus::register_int_counter_vec_with_registry! {
                prometheus::opts! {
                    "corrosion_sub_ended",
                    "Number of ended subscription streams",
                },
                &["query", "reason"],
                registry,
            }
            .unwrap();

            Self {
                matchers,
                subscribers,
                ended,
            }
        })
        .clone()
    }
}

/// The reason a subscription stream ended.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum StreamEnd {
    /// The subscription was dropped.
    SubscriberLeft,
    /// The matcher stopped.
    MatcherStopped,
    /// The subscription lagged behind the broadcast.
    Lagged,
    /// Catching up to the matcher failed.
    CatchUpFailed,
}

impl StreamEnd {
    fn as_str(self) -> &'static str {
        match self {
            Self::SubscriberLeft => "subscriber_left",
            Self::MatcherStopped => "matcher_stopped",
            Self::Lagged => "lagged",
            Self::CatchUpFailed => "catch_up_failed",
        }
    }
}

/// Queries are client supplied, so unknown queries share the `other` label.
fn query_label(query: &str) -> &'static str {
    match query {
        super::SERVER_QUERY => "servers",
        super::DC_QUERY => "dc",
        super::FILTER_QUERY => "filter",
        super::NODE_QUERY => "node",
        _ => "other",
    }
}

/// Cancels the matcher. Its task removes its database on exit.
fn stop(handle: &MatcherHandle) {
    use futures::FutureExt as _;

    // `cleanup` only cancels a token, so it completes on the first poll
    if handle.cleanup().now_or_never().is_none() {
        let handle = handle.clone();
        tokio::spawn(async move { handle.cleanup().await });
    }
}

struct RegistryState {
    subs: SubsManager,
    matchers: parking_lot::Mutex<HashMap<Uuid, Weak<SharedMatcher>>>,
    metrics: SubscriptionMetrics,
}

/// The shared matchers of a [`SubsManager`].
///
/// Only one registry may exist per [`SubsManager`]. A matcher created outside
/// of it can't be subscribed to.
#[derive(Clone)]
pub(super) struct MatcherRegistry {
    state: Arc<RegistryState>,
}

/// The parameters for creating a matcher.
pub(super) struct MatcherParams<'a> {
    pub(super) path: &'a camino::Utf8Path,
    pub(super) schema: &'a Schema,
    pub(super) pool: &'a SplitPool,
    pub(super) tripwire: Tripwire,
    pub(super) loop_config: MatcherLoopConfig,
}

impl MatcherRegistry {
    pub(super) fn new(subs: SubsManager, metrics: SubscriptionMetrics) -> Self {
        Self {
            state: Arc::new(RegistryState {
                subs,
                matchers: Default::default(),
                metrics,
            }),
        }
    }

    /// Returns a reference to the matcher for `query`, creating it if needed.
    ///
    /// `client_query` is the query before expansion, used for the metric label.
    /// [`MatcherCreated`] is `Some` if the matcher was created. Blocks while
    /// another matcher is created.
    pub(super) fn subscribe(
        &self,
        query: &str,
        client_query: &str,
        params: MatcherParams<'_>,
    ) -> Result<(MatcherRef, Option<MatcherCreated>), MatcherUpsertError> {
        let (matcher, created) = tokio::task::block_in_place(|| {
            self.get_or_create(query, query_label(client_query), params)
        })?;

        // Outside the lock, as dropping a `MatcherRef` takes it
        Ok((MatcherRef::new(matcher), created))
    }

    fn get_or_create(
        &self,
        query: &str,
        label: &'static str,
        params: MatcherParams<'_>,
    ) -> Result<(Arc<SharedMatcher>, Option<MatcherCreated>), MatcherUpsertError> {
        // Held across creation, so a matcher is never in `subs` without an entry here
        let mut matchers = self.state.matchers.lock();

        // The second pass follows removal of a matcher whose last reference is
        // being dropped
        for _ in 0..2 {
            let (handle, created) = self.state.subs.get_or_insert(
                query,
                params.path,
                params.schema,
                params.pool,
                params.tripwire.clone(),
                params.loop_config.clone(),
            )?;

            let id = handle.id();

            if let Some(created) = created {
                let (tx, _) = broadcast::channel(super::MAX_EVENTS_BUFFER_SIZE);
                let matcher = Arc::new(SharedMatcher {
                    handle,
                    tx,
                    label,
                    state: self.state.clone(),
                });

                matchers.insert(id, Arc::downgrade(&matcher));
                self.state
                    .metrics
                    .matchers
                    .with_label_values(&[label])
                    .inc();

                return Ok((matcher, Some(created)));
            }

            let Some(weak) = matchers.get(&id) else {
                return Err(MatcherUpsertError::MissingBroadcaster);
            };

            if let Some(matcher) = weak.upgrade() {
                return Ok((matcher, None));
            }

            matchers.remove(&id);
            self.state.subs.remove(&id);
            stop(&handle);
        }

        Err(MatcherUpsertError::MissingBroadcaster)
    }

    /// Removes and stops a matcher. Existing references stay valid until dropped.
    pub(super) fn retire(&self, handle: &MatcherHandle) {
        let id = handle.id();
        {
            let mut matchers = self.state.matchers.lock();
            matchers.remove(&id);
            self.state.subs.remove(&id);
        }
        stop(handle);
    }

    pub(super) fn record_end(&self, label: &'static str, end: StreamEnd) {
        self.state
            .metrics
            .ended
            .with_label_values(&[label, end.as_str()])
            .inc();
    }

    /// Stops every matcher.
    pub(super) async fn shutdown(&self) {
        self.state.subs.drop_handles().await;
    }
}

/// A matcher and the broadcaster for its events.
///
/// Removed from the registry and stopped on drop.
struct SharedMatcher {
    handle: MatcherHandle,
    tx: broadcast::Sender<SubscriptionEvent>,
    label: &'static str,
    state: Arc<RegistryState>,
}

impl Drop for SharedMatcher {
    fn drop(&mut self) {
        let id = self.handle.id();
        {
            // No-op if already retired or replaced, ids are unique
            let mut matchers = self.state.matchers.lock();
            matchers.remove(&id);
            self.state.subs.remove(&id);
        }

        stop(&self.handle);
        self.state
            .metrics
            .matchers
            .with_label_values(&[self.label])
            .dec();
    }
}

/// A subscription's reference to a [`SharedMatcher`].
pub(super) struct MatcherRef {
    matcher: Arc<SharedMatcher>,
}

impl MatcherRef {
    fn new(matcher: Arc<SharedMatcher>) -> Self {
        matcher
            .state
            .metrics
            .subscribers
            .with_label_values(&[matcher.label])
            .inc();
        Self { matcher }
    }

    #[inline]
    pub(super) fn handle(&self) -> &MatcherHandle {
        &self.matcher.handle
    }

    /// The broadcaster for the matcher's events.
    ///
    /// A clone keeps the broadcast open. Only the matcher's event task may hold one.
    #[inline]
    pub(super) fn events(&self) -> &broadcast::Sender<SubscriptionEvent> {
        &self.matcher.tx
    }

    #[inline]
    pub(super) fn label(&self) -> &'static str {
        self.matcher.label
    }

    #[inline]
    pub(super) fn registry(&self) -> MatcherRegistry {
        MatcherRegistry {
            state: self.matcher.state.clone(),
        }
    }
}

impl Drop for MatcherRef {
    fn drop(&mut self) {
        self.matcher
            .state
            .metrics
            .subscribers
            .with_label_values(&[self.matcher.label])
            .dec();
    }
}
