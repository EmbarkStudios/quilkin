//! [`Replica`] applying subscription streams to a store.

use quilkin_corrosion::{
    api::{QueryEvent, SqliteValue, sqlite::ChangeType},
    codec::PrefixedBuf,
    persistent::{
        SubMetrics,
        replica::{Replica, ReplicaStore},
    },
    pubsub::{ResumePoint, StreamStart, SubscriptionStream, query_to_sub_event},
};
use std::collections::BTreeSet;
use uuid::Uuid;

/// Rows are a single integer key.
#[derive(Default)]
struct KeyStore(BTreeSet<i64>);

fn key(row: &[SqliteValue]) -> i64 {
    *row[0].as_integer().unwrap()
}

impl ReplicaStore for KeyStore {
    type Key = i64;

    fn upsert(&mut self, row: &[SqliteValue]) -> eyre::Result<i64> {
        self.0.insert(key(row));
        Ok(key(row))
    }

    fn remove(&mut self, row: &[SqliteValue]) -> eyre::Result<i64> {
        self.0.remove(&key(row));
        Ok(key(row))
    }

    fn remove_key(&mut self, key: &i64) {
        self.0.remove(key);
    }
}

fn apply(replica: &mut Replica<i64>, store: &mut KeyStore, events: Vec<QueryEvent>) {
    let mut buf = PrefixedBuf::new();
    let mut bytes = Vec::new();
    for event in events {
        bytes.extend_from_slice(&query_to_sub_event(&mut buf, event).unwrap().buff);
    }

    let mut subm = SubMetrics {
        total_events: 0,
        failures: 0,
    };
    replica.apply(SubscriptionStream::new(bytes.into()), store, &mut subm);
    assert_eq!(subm.failures, 0);
}

fn insert(key: i64, change: u64) -> QueryEvent {
    QueryEvent::Change(
        ChangeType::Insert,
        0.into(),
        vec![SqliteValue::Integer(key)],
        change.into(),
    )
}

fn row(key: i64) -> QueryEvent {
    QueryEvent::Row(0.into(), vec![SqliteValue::Integer(key)])
}

fn end_of_query(change: u64) -> QueryEvent {
    QueryEvent::EndOfQuery {
        time: 0.,
        change_id: Some(change.into()),
    }
}

/// A snapshot removes the written keys absent from it, and only those.
#[test]
fn snapshot_removes_written_keys_absent_from_it() {
    let mut store = KeyStore::default();
    store.0.insert(100); // written by something else

    let mut replica = Replica::default();
    replica.start(Uuid::from_u128(1), StreamStart::Snapshot);
    apply(
        &mut replica,
        &mut store,
        vec![row(1), row(2), end_of_query(0), insert(3, 1)],
    );

    replica.start(Uuid::from_u128(2), StreamStart::Snapshot);
    apply(
        &mut replica,
        &mut store,
        vec![row(1), row(4), end_of_query(0)],
    );

    assert_eq!(store.0, BTreeSet::from([1, 4, 100]));
}

/// The resume point only survives a stream resumed by the same matcher.
#[test]
fn resume_point_follows_the_matcher() {
    let (first, second) = (Uuid::from_u128(1), Uuid::from_u128(2));
    let mut store = KeyStore::default();
    let mut replica = Replica::default();
    assert_eq!(replica.resume_point(), None);

    replica.start(first, StreamStart::Snapshot);
    apply(
        &mut replica,
        &mut store,
        vec![row(1), end_of_query(5), insert(2, 6)],
    );
    assert_eq!(
        replica.resume_point(),
        Some(ResumePoint::new(first, 6.into()))
    );

    replica.start(first, StreamStart::Resumed);
    assert_eq!(
        replica.resume_point(),
        Some(ResumePoint::new(first, 6.into()))
    );

    replica.start(second, StreamStart::Resumed);
    assert_eq!(replica.resume_point(), None);

    replica.start(first, StreamStart::Snapshot);
    assert_eq!(replica.resume_point(), None);
}

/// A replica is synced once its snapshot ends, or on resuming.
#[test]
fn synced_after_snapshot_or_resume() {
    let matcher = Uuid::from_u128(1);
    let mut store = KeyStore::default();
    let mut replica = Replica::default();
    assert!(!replica.is_synced());

    replica.start(matcher, StreamStart::Snapshot);
    apply(&mut replica, &mut store, vec![row(1)]);
    assert!(!replica.is_synced());
    apply(&mut replica, &mut store, vec![end_of_query(1)]);
    assert!(replica.is_synced());

    replica.start(matcher, StreamStart::Snapshot);
    assert!(!replica.is_synced());

    replica.start(matcher, StreamStart::Resumed);
    assert!(replica.is_synced());
}
