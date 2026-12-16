//! The local copy of the rows of a subscribed query.

use crate::{
    api::{QueryEvent, SqliteValue, sqlite::ChangeType},
    persistent::SubMetrics,
    pubsub::{ChangeId, ResumePoint, StreamStart, SubscriptionStream},
};
use std::{collections::HashSet, hash::Hash};
use uuid::Uuid;

/// The local state that a [`Replica`] writes rows to.
///
/// The store can hold entries written by others. A [`Replica`] only removes
/// the keys it wrote.
pub trait ReplicaStore {
    type Key: Eq + Hash + Clone;

    /// Inserts or updates the entry for `row`, returning its key.
    fn upsert(&mut self, row: &[SqliteValue]) -> eyre::Result<Self::Key>;
    /// Removes the entry for `row`, returning its key.
    fn remove(&mut self, row: &[SqliteValue]) -> eyre::Result<Self::Key>;
    /// Removes the entry for `key`, which is absent from a snapshot.
    fn remove_key(&mut self, key: &Self::Key);
}

/// The local copy of a query's rows, kept across subscription streams.
///
/// Tracks the resume point and the keys written to the store. At the end of a
/// snapshot, the written keys absent from it are removed.
pub struct Replica<K> {
    matcher: Option<Uuid>,
    change: Option<ChangeId>,
    written: HashSet<K>,
    /// The keys of the snapshot in progress.
    snapshot: Option<HashSet<K>>,
}

impl<K> Default for Replica<K> {
    fn default() -> Self {
        Self {
            matcher: None,
            change: None,
            written: HashSet::new(),
            snapshot: None,
        }
    }
}

impl<K: Eq + Hash + Clone> Replica<K> {
    /// The point to resume from in the next subscription.
    #[inline]
    pub fn resume_point(&self) -> Option<ResumePoint> {
        self.matcher
            .zip(self.change)
            .map(|(matcher, change)| ResumePoint::new(matcher, change))
    }

    /// Whether the store holds the query's rows: the stream resumed, or its
    /// snapshot ended.
    #[inline]
    pub fn is_synced(&self) -> bool {
        self.matcher.is_some() && self.snapshot.is_none()
    }

    /// Starts a stream from `matcher`. A snapshot discards the resume point.
    pub fn start(&mut self, matcher: Uuid, start: StreamStart) {
        let resumed = start == StreamStart::Resumed && self.matcher == Some(matcher);
        if !resumed {
            self.change = None;
        }

        self.matcher = Some(matcher);
        self.snapshot = (start == StreamStart::Snapshot).then(HashSet::new);
    }

    /// Applies a block of events to `store`.
    ///
    /// Failures are logged and counted in `subm`, and do not stop the block.
    pub fn apply<S: ReplicaStore<Key = K>>(
        &mut self,
        events: SubscriptionStream,
        store: &mut S,
        subm: &mut SubMetrics,
    ) {
        let mut successful = 0;

        for event in events {
            subm.total_events += 1;

            let event = match event {
                Ok(event) => event,
                Err(error) => {
                    tracing::error!(%error, "failed to deserialize event");
                    continue;
                }
            };

            let result = match event {
                QueryEvent::Change(ct, _, row, id) => self.apply_row(ct, &row, store).map(|()| {
                    self.change = Some(id);
                }),
                QueryEvent::Row(_, row) => self.apply_row(ChangeType::Insert, &row, store),
                QueryEvent::EndOfQuery { change_id, .. } => {
                    self.change = change_id.or(self.change);
                    self.finish_snapshot(store);
                    Ok(())
                }
                QueryEvent::Columns(_) => Ok(()),
                QueryEvent::Error(error) => Err(eyre::eyre!("error event: {error}")),
            };

            match result {
                Ok(()) => successful += 1,
                Err(error) => tracing::error!(%error, "failed to apply event"),
            }
        }

        subm.failures = subm.total_events - successful;
    }

    fn apply_row<S: ReplicaStore<Key = K>>(
        &mut self,
        ct: ChangeType,
        row: &[SqliteValue],
        store: &mut S,
    ) -> eyre::Result<()> {
        match ct {
            ChangeType::Insert | ChangeType::Update => {
                let key = store.upsert(row)?;
                if let Some(snapshot) = &mut self.snapshot {
                    snapshot.insert(key.clone());
                }
                self.written.insert(key);
            }
            ChangeType::Delete => {
                let key = store.remove(row)?;
                if let Some(snapshot) = &mut self.snapshot {
                    snapshot.remove(&key);
                }
                self.written.remove(&key);
            }
        }

        Ok(())
    }

    fn finish_snapshot<S: ReplicaStore<Key = K>>(&mut self, store: &mut S) {
        let Some(snapshot) = self.snapshot.take() else {
            return;
        };

        for key in self.written.difference(&snapshot) {
            store.remove_key(key);
        }
        self.written = snapshot;
    }
}
