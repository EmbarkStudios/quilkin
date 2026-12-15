//! Tests for basic connection, operation, and disconnection between a UDP
//! server and clients

use std::time::Duration;

use corro_api_types::Statement;
use corro_types::base::CrsqlDbVersion;
use corrosion::{
    Peer, db,
    persistent::{
        ErrorCode, client,
        mutator::BroadcastingTransactor,
        proto::{ExecResponse, ExecResult, v1 as p},
        server,
    },
    pubsub,
};
use corrosion_tests::{self as ct, Cell};
use quilkin_types::{Endpoint, IcaoCode, Token};

#[derive(Clone)]
struct InstaPrinter {
    db: corro_types::agent::SplitPool,
    btx: BroadcastingTransactor,
}

impl InstaPrinter {
    async fn print(&self) -> String {
        let conn = self.db.read().await.unwrap();

        let statement = conn
            .prepare("SELECT endpoint,icao,json(contributors) FROM servers")
            .unwrap();
        let mut servers = ct::query_to_string(statement, |srow, prow| {
            prow.add_cell(Cell::new(&srow.get::<_, String>(0).unwrap()));
            prow.add_cell(Cell::new(&srow.get::<_, String>(1).unwrap()));
            prow.add_cell(Cell::new(&srow.get::<_, String>(2).unwrap()));
        });
        // Which servers a peer fed is read back from `servers.contributors`
        // above, the side that is written
        let statement = conn.prepare("SELECT ip,icao,port FROM dc").unwrap();
        let dc = ct::query_to_string(statement, |srow, prow| {
            prow.add_cell(Cell::new(&srow.get::<_, String>(0).unwrap()));
            prow.add_cell(Cell::new(&srow.get::<_, String>(1).unwrap()));
            prow.add_cell(Cell::new(&srow.get::<_, u16>(2).unwrap().to_string()));
        });

        servers.push('\n');
        servers.push_str(&dc);
        servers
    }

    async fn do_mutate(&self, ops: &[Statement]) -> (usize, Option<CrsqlDbVersion>, Duration) {
        self.btx
            .make_broadcastable_changes(None, |tx| {
                corrosion_tests::exec_interr(tx, ops.iter()).map_err(|e| {
                    corro_types::agent::ChangeError::Rusqlite {
                        source: e,
                        actor_id: None,
                        version: None,
                    }
                })
            })
            .await
            .unwrap()
    }
}

#[async_trait::async_trait]
impl server::DbMutator for InstaPrinter {
    async fn left(&self, peer: Peer) {
        let mut node = smallvec::SmallVec::<[_; 1]>::new();
        {
            let mut node = db::write::Node(&mut node);
            node.remove(peer);
        }

        self.do_mutate(&node).await;
    }

    async fn joined(
        &self,
        peer: Peer,
        icao: IcaoCode,
        qcmp_port: u16,
        capabilities: quilkin_types::Capabilities,
    ) {
        let mut node = smallvec::SmallVec::<[_; 1]>::new();
        {
            let mut node = db::write::Node(&mut node);
            node.upsert(peer, qcmp_port, icao, capabilities);
        }

        self.do_mutate(&node).await;
    }

    async fn connected(&self, peer: Peer, icao: IcaoCode, qcmp_port: u16) {
        let mut dc = smallvec::SmallVec::<[_; 1]>::new();
        {
            let mut dc = db::write::Datacenter(&mut dc);
            dc.insert(peer, qcmp_port, icao);
        }

        self.do_mutate(&dc).await;
    }

    async fn submit(
        &self,
        peer: Peer,
        statements: &[p::ServerChange],
    ) -> tokio::sync::oneshot::Receiver<ExecResponse> {
        let mut v = smallvec::SmallVec::<[_; 20]>::new();
        {
            for s in statements {
                match s {
                    p::ServerChange::Upsert(i) => {
                        let mut srv = db::write::Server::for_peer(peer, &mut v);
                        for i in i {
                            srv.upsert(&i.endpoint, i.icao, &i.token);
                        }
                    }
                    p::ServerChange::Remove(r) => {
                        let mut srv = db::write::Server::for_peer(peer, &mut v);
                        for r in r {
                            srv.remove_immediate(r);
                        }
                    }
                    p::ServerChange::Update(u) => {
                        let mut srv = db::write::Server::for_peer(peer, &mut v);
                        for u in u {
                            srv.update(&u.endpoint, u.icao, u.token.as_ref());
                        }
                    }
                    p::ServerChange::UpdateMutator(mu) => {
                        let mut dc = db::write::Datacenter(&mut v);
                        dc.update(peer, mu.qcmp_port, mu.icao);
                    }
                }
            }
        }

        let (rows_affected, version, dur) = self.do_mutate(&v).await;

        let (tx, rx) = tokio::sync::oneshot::channel();
        drop(tx.send(ExecResponse {
            results: vec![ExecResult::Execute {
                rows_affected,
                time: 0.,
            }],
            time: dur.as_secs_f64(),
            version: version.map(|v| v.0),
            actor_id: None,
        }));
        rx
    }

    async fn disconnected(&self, peer: Peer) {
        let mut dc = smallvec::SmallVec::<[_; 1]>::new();
        let mut dc = db::write::Datacenter(&mut dc);
        dc.remove(peer, None);

        {
            let mut conn = self.db.write_priority().await.unwrap();
            let tx = conn.transaction().unwrap();
            ct::exec(&tx, dc.0.iter()).unwrap();
            tx.commit().unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_quic_stream() {
    let db = ct::TestSubsDb::new(corrosion::schema::SCHEMA, "test_quic_stream").await;

    let ip = InstaPrinter {
        db: db.pool.clone(),
        btx: db.btx.clone(),
    };

    static SERVER_REG: std::sync::OnceLock<prometheus::Registry> = std::sync::OnceLock::new();
    let sreg = SERVER_REG.get_or_init(prometheus::Registry::new);

    let server = server::Server::new_unencrypted(
        (std::net::Ipv6Addr::LOCALHOST, 0).into(),
        ip.clone(),
        db.pubsub_ctx(),
        corrosion::persistent::Metrics::new(sreg),
        None,
    )
    .unwrap();

    let icao = IcaoCode::new_testing([b'Y'; 4]);

    static CLIENT_REG: std::sync::OnceLock<prometheus::Registry> = std::sync::OnceLock::new();
    let creg = CLIENT_REG.get_or_init(prometheus::Registry::new);

    let client = client::Client::connect_insecure(
        server.local_addr(),
        corrosion::persistent::Metrics::new(creg),
    )
    .await
    .unwrap();

    let mutator = client::MutationClient::connect(
        client.clone(),
        2001,
        icao,
        quilkin_types::Capabilities::GAMESERVERS,
    )
    .await
    .unwrap();
    insta::assert_snapshot!("connect", ip.print().await);

    // Connecting is what registers a node, so the row and the capabilities it
    // advertised are both there without anything else having to happen.
    {
        let conn = ip.db.read().await.unwrap();
        let (port, capabilities) = conn
            .query_row("SELECT port,capabilities FROM node", [], |row| {
                Ok((row.get::<_, u16>(0)?, row.get::<_, String>(1)?))
            })
            .unwrap();

        assert_eq!(port, 2001);
        assert_eq!(capabilities, "gameservers");
    }

    // TODO: Pull this out into an actual type used in quilkin when we integrate the corrosion stuff in
    let mut actual = std::collections::BTreeMap::<Endpoint, (IcaoCode, Token)>::new();
    let mut expected = std::collections::BTreeMap::<Endpoint, (IcaoCode, Token)>::new();

    let (subscriber, sub) = client::SubscriptionClient::connect(
        client,
        corrosion::pubsub::SubParamsv1 {
            query: corrosion::api::Statement::Simple(pubsub::SERVER_QUERY.into()),
            from: None,
            skip_rows: false,
            max_buffer: 0,
            max_time: Duration::from_millis(10),
            process_interval: Duration::from_millis(10),
            change_threshold: 0,
        },
        None,
    )
    .await
    .unwrap();

    let sub_dir = db.sub_path.join(sub.id.simple().to_string());

    let bytes_on_disk = || -> Option<u64> {
        if !sub_dir.exists() {
            return None;
        };

        let mut total = 0;

        for entry in std::fs::read_dir(&sub_dir).ok()? {
            if let Ok(entry) = entry
                && let Ok(ft) = entry.file_type()
                && ft.is_file()
                && let Ok(md) = entry.metadata()
            {
                total += md.len();
            }
        }

        Some(total)
    };

    // We should have bytes on disk even if we haven't actually mutated it yet
    assert!(bytes_on_disk().unwrap() > 0);

    let mut srx = sub.rx;

    let mut mutate = async |sc: &[p::ServerChange]| {
        for sc in sc {
            match sc {
                p::ServerChange::Upsert(up) => {
                    for u in up {
                        expected.insert(u.endpoint.clone(), (u.icao, u.token.clone()));
                    }
                }
                p::ServerChange::Update(up) => {
                    for u in up {
                        let s = expected
                            .get_mut(&u.endpoint)
                            .expect("failed to find expected endpoint");
                        if let Some(ic) = u.icao {
                            s.0 = ic;
                        }
                        if let Some(ts) = u.token.clone() {
                            s.1 = ts;
                        }
                    }
                }
                p::ServerChange::Remove(r) => {
                    for r in r {
                        expected.remove(r);
                    }
                }
                p::ServerChange::UpdateMutator(_) => unreachable!(),
            }
        }

        mutator
            .transactions(sc)
            .await
            .expect("failed to apply transactions");
    };

    let mut process_sub = async || -> bool {
        let changes = tokio::time::timeout(Duration::from_millis(10000), srx.recv())
            .await
            .expect("timed out waiting for server change")
            .expect("expected change");

        use corrosion::{
            api::{TypedQueryEvent as tqe, sqlite::ChangeType},
            db::read::{self, FromSqlValue},
        };

        for change in changes {
            let change = change.unwrap();
            let (cty, row) = match change {
                tqe::Change(cty, _, row, _) => (cty, row),
                tqe::Row(_, row) => (ChangeType::Insert, row),
                _ => return false,
            };

            let row = read::ServerRow::from_sql(&row).expect("failed to deserialize row");

            match cty {
                ChangeType::Insert => {
                    actual.insert(row.endpoint, (row.icao, row.token));
                }
                ChangeType::Update => {
                    let r = actual
                        .get_mut(&row.endpoint)
                        .expect("expected endpoint not found");
                    r.0 = row.icao;
                    r.1 = row.token;
                }
                ChangeType::Delete => {
                    actual.remove(&row.endpoint);
                }
            }
        }

        true
    };

    mutate(&[p::ServerChange::Upsert(vec![
        p::ServerUpsert {
            endpoint: Endpoint {
                address: std::net::Ipv4Addr::new(1, 2, 3, 4).into(),
                port: 2002,
            },
            icao,
            token: [20; 2].into(),
        },
        p::ServerUpsert {
            endpoint: Endpoint {
                address: std::net::Ipv4Addr::new(9, 9, 9, 9).into(),
                port: 2003,
            },
            icao,
            token: [30; 3].into(),
        },
        p::ServerUpsert {
            endpoint: Endpoint {
                address: std::net::Ipv6Addr::from_bits(0xf0ccac1a).into(),
                port: 2004,
            },
            icao,
            token: [40; 4].into(),
        },
        p::ServerUpsert {
            endpoint: Endpoint {
                address: quilkin_types::AddressKind::Name("game.boop.com".into()),
                port: 2005,
            },
            icao,
            token: [50; 5].into(),
        },
    ])])
    .await;

    for _ in 0..4 {
        while !process_sub().await {}
    }

    insta::assert_snapshot!("initial_insert", ip.print().await);

    mutate(&[
        p::ServerChange::Remove(vec![Endpoint {
            address: std::net::Ipv4Addr::new(9, 9, 9, 9).into(),
            port: 2003,
        }]),
        p::ServerChange::Update(vec![p::ServerUpdate {
            endpoint: Endpoint {
                address: std::net::Ipv6Addr::from_bits(0xf0ccac1a).into(),
                port: 2004,
            },
            icao: Some(IcaoCode::new_testing([b'X'; 4])),
            token: None,
        }]),
    ])
    .await;

    for _ in 0..2 {
        while !process_sub().await {}
    }

    insta::assert_snapshot!("remove_and_update", ip.print().await);

    mutator.shutdown().await;
    insta::assert_snapshot!("disconnect", ip.print().await);
    subscriber.shutdown(ErrorCode::Ok).await;

    // On my local machine this is "instant", but CI runs on potatoes, so...
    //assert!(bytes_on_disk().is_none());
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if bytes_on_disk().is_none() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("failed to cleanup sub dir in expected time");

    assert_eq!(expected, actual);
}

/// A subscriber leaving does not end other subscriptions to the same query.
/// The matcher is removed with the last subscriber.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn subscriber_leaving_keeps_shared_subscription() {
    use corrosion::{
        api::{TypedQueryEvent as tqe, sqlite::ChangeType},
        db::read::{self, FromSqlValue},
    };

    let db = ct::TestSubsDb::new(corrosion::schema::SCHEMA, "shared_subscription").await;

    let ip = InstaPrinter {
        db: db.pool.clone(),
        btx: db.btx.clone(),
    };

    static REG: std::sync::OnceLock<prometheus::Registry> = std::sync::OnceLock::new();
    let reg = REG.get_or_init(prometheus::Registry::new);
    let metrics = || corrosion::persistent::Metrics::new(reg);

    let server = server::Server::new_unencrypted(
        (std::net::Ipv6Addr::LOCALHOST, 0).into(),
        ip,
        db.pubsub_ctx(),
        metrics(),
        None,
    )
    .unwrap();

    // One connection per subscriber
    let subscribe = async || {
        let client = client::Client::connect_insecure(server.local_addr(), metrics())
            .await
            .unwrap();

        let (subscriber, mut sub) = client::SubscriptionClient::connect(
            client,
            pubsub::SubParamsv1::new(pubsub::SERVER_QUERY),
            None,
        )
        .await
        .unwrap();

        'initial: loop {
            let events = tokio::time::timeout(Duration::from_secs(10), sub.rx.recv())
                .await
                .expect("timed out waiting for initial state")
                .expect("subscription ended before the initial state");

            for event in events {
                if matches!(
                    event.unwrap(),
                    corrosion::api::QueryEvent::EndOfQuery { .. }
                ) {
                    break 'initial;
                }
            }
        }

        (subscriber, sub)
    };

    let (leaving, leaving_sub) = subscribe().await;
    let (staying, mut staying_sub) = subscribe().await;
    assert_eq!(
        leaving_sub.id, staying_sub.id,
        "the matcher should be shared"
    );

    let sub_dir = db.sub_path.join(staying_sub.id.simple().to_string());

    // Returns after the server has closed the stream
    leaving.shutdown(ErrorCode::Ok).await;

    let mutator = client::MutationClient::connect(
        client::Client::connect_insecure(server.local_addr(), metrics())
            .await
            .unwrap(),
        2001,
        IcaoCode::new_testing([b'Y'; 4]),
        quilkin_types::Capabilities::GAMESERVERS,
    )
    .await
    .unwrap();

    let endpoint = Endpoint {
        address: std::net::Ipv4Addr::new(1, 2, 3, 4).into(),
        port: 2002,
    };

    mutator
        .transactions(&[p::ServerChange::Upsert(vec![p::ServerUpsert {
            endpoint: endpoint.clone(),
            icao: IcaoCode::new_testing([b'Y'; 4]),
            token: [20; 2].into(),
        }])])
        .await
        .unwrap();

    'insert: loop {
        let events = tokio::time::timeout(Duration::from_secs(10), staying_sub.rx.recv())
            .await
            .expect("timed out waiting for the insert")
            .expect("subscription ended after another subscriber left");

        for event in events {
            if let tqe::Change(ChangeType::Insert, _, row, _) = event.unwrap()
                && read::ServerRow::from_sql(&row).unwrap().endpoint == endpoint
            {
                break 'insert;
            }
        }
    }

    assert!(sub_dir.exists(), "the matcher was removed while in use");

    staying.shutdown(ErrorCode::Ok).await;

    tokio::time::timeout(Duration::from_secs(2), async {
        while sub_dir.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the matcher was not removed after the last subscriber left");

    mutator.shutdown().await;
}
