use corro_api_types::{QueryEvent, TypedQueryEvent};
use corro_types::pubsub::ChangeType;
use corrosion::{
    codec,
    db::{
        read::{FromSqlValue, ServerRow},
        write,
    },
};
use corrosion_tests::TestSubsDb;
use quilkin_types::{Endpoint, IcaoCode, Token};
use std::{
    collections::BTreeMap,
    net::{Ipv4Addr, Ipv6Addr},
    time::Duration,
};
use tokio_stream::StreamExt;

#[derive(PartialEq, Debug, Clone)]
struct Server {
    icao: IcaoCode,
    token: Token,
}

use corrosion::pubsub;

async fn assert_all(subs: &mut [pubsub::Subscription], expected: TypedQueryEvent<ServerRow>) {
    for sub in subs {
        corrosion_tests::assert_sub_event_eq::<ServerRow>(sub, &expected).await;
    }
}

/// Subscriptions to the same query share a matcher. One leaving does not end
/// the others, and the last one leaving removes the matcher.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn multiple_subs() {
    qt::init_logging(qt::Level::TRACE, "corrosion");

    let pool = TestSubsDb::new(corrosion::schema::SCHEMA, "multiple_subs").await;
    let ctx = pool.pubsub_ctx();
    let mut previous_matcher = None;

    for _ in 0..2 {
        // The previous iteration's subscriptions were dropped, so this is a new matcher
        let mut cur_cid = 0;

        let original = ctx
            .subscribe(pubsub::SubParamsv1 {
                query: corro_api_types::Statement::Simple(pubsub::SERVER_QUERY.to_owned()),
                resume: None,
                skip_rows: false,
                max_buffer: 0,
                max_time: Duration::from_millis(10),
                change_threshold: 0,
                process_interval: Duration::from_secs(1),
            })
            .await
            .unwrap();

        assert_ne!(
            previous_matcher.replace(original.id),
            Some(original.id),
            "the matcher outlived its subscriptions"
        );

        let mut subs = vec![original];

        for _ in 0..10 {
            let ns = ctx
                .subscribe(pubsub::SubParamsv1 {
                    query: corro_api_types::Statement::Simple(pubsub::SERVER_QUERY.to_owned()),
                    resume: None,
                    skip_rows: false,
                    max_buffer: 0,
                    max_time: Duration::from_millis(10),
                    change_threshold: 0,
                    process_interval: Duration::from_secs(1),
                })
                .await
                .unwrap();

            assert_eq!(subs[0].id, ns.id);
            subs.push(ns);
        }

        // We always get a state of the world first, in our case the DB is empty
        assert_all(
            &mut subs,
            TypedQueryEvent::Columns(vec!["endpoint".into(), "icao".into(), "token".into()]),
        )
        .await;
        assert_all(
            &mut subs,
            TypedQueryEvent::EndOfQuery {
                time: 0.,
                change_id: Some(cur_cid.into()),
            },
        )
        .await;

        let peer = corrosion::Peer::new(Ipv6Addr::from_bits(0xaabbccddeeff), 15111, 0, 0);
        let mut server_set = BTreeMap::<Endpoint, Server>::new();

        let mut states = write::Statements::<30>::new();
        let key = Endpoint::new(Ipv4Addr::new(1, 2, 3, 4).into(), 7777);
        let icao = IcaoCode::new_testing([b'T'; 4]);
        let new_icao = IcaoCode::new_testing([b'N'; 4]);
        let token: Token = [8; 8].into();

        for i in 0..10 {
            // Insert
            {
                {
                    let mut s = write::Server::for_peer(peer, &mut states);

                    server_set.insert(
                        key.clone(),
                        Server {
                            icao,
                            token: token.clone(),
                        },
                    );
                    let srv = server_set.get(&key).unwrap();
                    s.upsert(&key, srv.icao, &srv.token);
                }

                pool.broadcast_changes(&mut states).await;
                cur_cid += 1;

                assert_all(
                    &mut subs,
                    TypedQueryEvent::Change(
                        ChangeType::Insert,
                        0.into(),
                        ServerRow {
                            icao,
                            endpoint: key.clone(),
                            token: token.clone(),
                        },
                        cur_cid.into(),
                    ),
                )
                .await;
            }

            // The subscription that created the matcher leaves
            if i == 0 {
                drop(subs.remove(0));
            }

            // Mutate
            {
                {
                    let mut s = write::Server::for_peer(peer, &mut states);

                    server_set.get_mut(&key).unwrap().icao = new_icao;
                    s.update(&key, Some(new_icao), None);
                }

                pool.broadcast_changes(&mut states).await;
                cur_cid += 1;

                assert_all(
                    &mut subs,
                    TypedQueryEvent::Change(
                        ChangeType::Update,
                        0.into(),
                        ServerRow {
                            icao: new_icao,
                            endpoint: key.clone(),
                            token: token.clone(),
                        },
                        cur_cid.into(),
                    ),
                )
                .await;
            }

            // Delete
            {
                {
                    let mut s = write::Server::for_peer(peer, &mut states);

                    server_set.remove(&key);
                    s.remove_immediate(&key);
                }

                pool.broadcast_changes(&mut states).await;
                cur_cid += 1;

                assert_all(
                    &mut subs,
                    TypedQueryEvent::Change(
                        ChangeType::Delete,
                        0.into(),
                        ServerRow {
                            icao: new_icao,
                            endpoint: key.clone(),
                            token: token.clone(),
                        },
                        cur_cid.into(),
                    ),
                )
                .await;
            }
        }
    }
}

/// Tests that [`pubsub::BufferingSubStream`] works correctly
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn buffers() {
    use pubsub::query_to_sub_event;

    async fn assert_events(bss: &mut pubsub::BufferingSubStream, exp: &[QueryEvent]) {
        let mut buf = tokio::time::timeout(Duration::from_millis(40), bss.next())
            .await
            .expect("didn't receive event in expected time")
            .expect("stream ended");

        let mut ss = pubsub::SubscriptionStream::length_prefixed(&mut buf).unwrap();
        let mut ex = exp.iter();

        loop {
            match (ss.next(), ex.next()) {
                (Some(ss), Some(ex)) => {
                    assert_eq!(&ss.expect("failed to deserialize queryevent"), ex);
                }
                (Some(ss), None) => {
                    panic!("unexpected event: {ss:?}");
                }
                (None, Some(ex)) => {
                    panic!("failed to receive expected event: {ex:?}");
                }
                (None, None) => {
                    break;
                }
            }
        }
    }

    let (tx, rx) = tokio::sync::mpsc::channel(100);

    let mut bss =
        pubsub::BufferingSubStream::from_receiver(rx, 1024, std::time::Duration::from_millis(20));

    let mut b = codec::PrefixedBuf::new();

    // A single small buffer will be buffered until the interval is reached
    {
        let tiny = QueryEvent::Row(0.into(), vec!["tiny".into()]);
        tx.send(query_to_sub_event(&mut b, tiny.clone()).unwrap())
            .await
            .unwrap();

        assert_events(&mut bss, &[tiny]).await;
    }

    // A single buffer that is over the maximum
    {
        let max = QueryEvent::Row(1.into(), vec![vec![8u8; 2048].into()]);
        tx.send(query_to_sub_event(&mut b, max.clone()).unwrap())
            .await
            .unwrap();

        assert_events(&mut bss, &[max]).await;
    }

    // A stream of equally sized buffers
    {
        let chunk = QueryEvent::Row(2.into(), vec![vec![8u8; 250].into()]);

        for _ in 0..100 {
            tx.send(query_to_sub_event(&mut b, chunk.clone()).unwrap())
                .await
                .unwrap();
        }

        let mut count = 0;
        while count < 100 {
            let mut buf = bss.next().await.unwrap();

            for schunk in pubsub::SubscriptionStream::length_prefixed(&mut buf).unwrap() {
                assert_eq!(schunk.unwrap(), chunk);
                count += 1;
            }
        }
    }

    // Push a trailing change
    let tiny = QueryEvent::Row(3.into(), vec!["tiny2".into()]);
    tx.send(query_to_sub_event(&mut b, tiny.clone()).unwrap())
        .await
        .unwrap();

    drop(tx);
    let mut last = bss.drain().await.unwrap();
    assert!(bss.drain().await.is_none());

    let mut ss = pubsub::SubscriptionStream::length_prefixed(&mut last).unwrap();
    assert_eq!(ss.next().unwrap().unwrap(), tiny);
    assert!(ss.next().is_none());
}

async fn next_event(sub: &mut pubsub::Subscription) -> QueryEvent {
    let event = tokio::time::timeout(Duration::from_secs(10), sub.recv())
        .await
        .expect("timed out waiting for an event")
        .expect("subscription ended");
    serde_json::from_slice(&event.buff[2..]).unwrap()
}

/// A resume point is honoured by the matcher that issued it. After that
/// matcher is replaced, the same point gets a snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn resume_point_is_honoured_only_by_its_matcher() {
    use pubsub::{ResumePoint, StreamStart};

    let pool = TestSubsDb::new(corrosion::schema::SCHEMA, "resume").await;
    let ctx = pool.pubsub_ctx();

    let endpoint = |port| Endpoint::new(Ipv4Addr::new(1, 2, 3, 4).into(), port);
    let upsert = async |port| {
        let peer = corrosion::Peer::new(Ipv6Addr::LOCALHOST, 1, 0, 0);
        let mut states = write::Statements::<1>::new();
        write::Server::for_peer(peer, &mut states).upsert(
            &endpoint(port),
            IcaoCode::new_testing([b'T'; 4]),
            &[port as u8].into(),
        );
        pool.broadcast_changes(&mut states).await;
    };
    let subscribe = async |resume| {
        let mut params = pubsub::SubParamsv1::new(pubsub::SERVER_QUERY);
        params.resume = resume;
        ctx.subscribe(params).await.unwrap()
    };

    upsert(1).await;

    // Keeps the matcher alive
    let keeper = subscribe(None).await;

    let mut first = subscribe(None).await;
    assert_eq!(first.start, StreamStart::Snapshot);
    let change = loop {
        if let QueryEvent::EndOfQuery { change_id, .. } = next_event(&mut first).await {
            break change_id.unwrap();
        }
    };
    let point = ResumePoint::new(first.id, change);
    drop(first);

    upsert(2).await;

    let mut resumed = subscribe(Some(point)).await;
    assert_eq!(resumed.start, StreamStart::Resumed);
    let QueryEvent::Change(ChangeType::Insert, _, row, _) = next_event(&mut resumed).await else {
        panic!("expected only the changes after the resume point");
    };
    assert_eq!(ServerRow::from_sql(&row).unwrap().endpoint, endpoint(2));

    // Replaces the matcher that issued `point`
    drop((resumed, keeper));
    let keeper = subscribe(None).await;

    let snapshot = subscribe(Some(point)).await;
    assert_eq!(snapshot.start, StreamStart::Snapshot);
    assert_eq!(snapshot.id, keeper.id);
    assert_ne!(snapshot.id, point.matcher());
}
