#![allow(clippy::dbg_macro)]

use qt::*;
use quilkin::{
    filters::{self, *},
    net::endpoint::Endpoint,
    test::TestConfig,
};
use rand::SeedableRng;

trace_test!(relay_routing, {
    struct Token {
        inner: [u8; 3],
    }

    impl Token {
        fn new(rng: &mut rand::rngs::SmallRng) -> Self {
            const CHARS: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";

            use rand::prelude::IndexedRandom;

            let mut inner = [0; 3];
            for (v, slot) in CHARS.sample(rng, inner.len()).zip(inner.iter_mut()) {
                *slot = *v;
            }

            Self { inner }
        }
    }

    use std::fmt;
    impl fmt::Display for Token {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(std::str::from_utf8(&self.inner).unwrap())
        }
    }

    let mut sc = qt::sandbox_config!();

    sc.push("server", ServerPailConfig::default(), &[]);
    sc.push(
        "relay",
        RelayPailConfig {
            config: Some(TestConfig {
                filters: FilterChain::try_create([
                    Capture::as_filter_config(capture::Config {
                        metadata_key: filters::capture::CAPTURED_BYTES.into(),
                        strategy: filters::capture::Strategy::Suffix(capture::Suffix {
                            size: 3,
                            remove: true,
                        }),
                    })
                    .unwrap(),
                    TokenRouter::as_filter_config(None).unwrap(),
                ])
                .unwrap(),
                ..Default::default()
            }),
            ..Default::default()
        },
        &[],
    );
    sc.push(
        "agent",
        AgentPailConfig {
            endpoints: vec![("server", "")],
            ..Default::default()
        },
        &["server", "relay"],
    );
    sc.push("proxy", ProxyPailConfig::default(), &["relay"]);

    let mut sandbox = sc.spinup().await;

    let (mut server_rx, server_addr) = sandbox.server("server");
    let (proxy_address, _) = sandbox.proxy("proxy");
    let mut agent_config = sandbox.config_file("agent");

    let client = sandbox.client();

    let mut rng = rand::rngs::SmallRng::seed_from_u64(123);

    for _ in 0..5 {
        sandbox.sleep(50).await;

        let token = Token::new(&mut rng);

        agent_config.update(|config| {
            config.clusters.insert_default(
                [Endpoint::with_metadata(
                    server_addr.into(),
                    quilkin::net::endpoint::Metadata {
                        token: token.inner.into(),
                    },
                )]
                .into(),
            );
        });

        sandbox.sleep(580).await;

        let mut msg = b"hello".to_vec();
        msg.extend_from_slice(&token.inner);

        tracing::info!(%token, "sending packet");
        client.send_to(&msg, proxy_address).await.unwrap();

        assert_eq!(
            "hello",
            sandbox
                .timeout(RECV_TIMEOUT, server_rx.recv())
                .await
                .0
                .unwrap()
        );

        tracing::info!(%token, "received packet");

        tracing::info!(%token, "sending bad packet");
        // send an invalid packet
        client
            .send_to(b"hello\xFF\xFF\xFF", proxy_address)
            .await
            .unwrap();

        sandbox.expect_timeout(50, server_rx.recv()).await;
        tracing::info!(%token, "didn't receive bad packet");
    }
});

trace_test!(datacenter_discovery, {
    let mut sc = qt::sandbox_config!();

    let icao_code = "EIDW".parse().unwrap();

    sc.push("relay", RelayPailConfig::default(), &[]);
    sc.push(
        "agent",
        AgentPailConfig {
            icao_code,
            ..Default::default()
        },
        &["relay"],
    );
    sc.push("proxy", ProxyPailConfig::default(), &["relay"]);

    let mut sandbox = sc.spinup().await;
    sandbox.sleep(150).await;

    let (_, mut proxy_delta_rx) = sandbox.proxy("proxy");

    let Pail::Agent(AgentPail { qcmp_port, .. }) = &sandbox.pails["agent"] else {
        unreachable!()
    };

    let datacenter = quilkin::config::Datacenter {
        qcmp_port: *qcmp_port,
        icao_code,
    };

    let Pail::Relay(RelayPail {
        config: relay_config,
        ..
    }) = &sandbox.pails["relay"]
    else {
        unreachable!()
    };
    let Pail::Proxy(ProxyPail {
        config: proxy_config,
        ..
    }) = &sandbox.pails["proxy"]
    else {
        unreachable!()
    };

    #[track_caller]
    fn assert_config(
        which: &str,
        config: &quilkin::Config,
        datacenter: &quilkin::config::Datacenter,
        counter: u32,
    ) -> bool {
        let dcs = config.dyn_cfg.datacenters().unwrap().read();

        for i in dcs.iter() {
            dbg!(which, i.key(), i.value());
        }

        let ipv4_dc = dcs.get(&std::net::Ipv4Addr::LOCALHOST.into());
        let ipv6_dc = dcs.get(&std::net::Ipv6Addr::LOCALHOST.into());

        if counter > 0 {
            match (ipv4_dc, ipv6_dc) {
                (Some(dc), None) | (None, Some(dc)) => assert_eq!(&*dc, datacenter),
                (Some(dc1), Some(dc2)) => {
                    assert_eq!(&*dc1, datacenter);
                    assert_eq!(&*dc2, datacenter);
                }
                (None, None) => panic!("No datacenter found"),
            };
            true
        } else {
            match (ipv4_dc, ipv6_dc) {
                (Some(dc), None) | (None, Some(dc)) => &*dc == datacenter,
                (Some(dc1), Some(dc2)) => &*dc1 == datacenter && &*dc2 == datacenter,
                (None, None) => false,
            }
        }
    }

    loop {
        let rt = sandbox
            .timeout(RECV_TIMEOUT, proxy_delta_rx.recv())
            .await
            .0
            .unwrap();

        if matches!(rt.as_ref(), quilkin::xds::DATACENTER_TYPE) {
            break;
        }
    }
    assert_config("relay", relay_config, &datacenter, 0);

    if assert_config("proxy", proxy_config, &datacenter, 0) {
        return;
    }
    loop {
        let rt = sandbox
            .timeout(RECV_TIMEOUT, proxy_delta_rx.recv())
            .await
            .0
            .unwrap();

        if matches!(rt.as_ref(), quilkin::xds::DATACENTER_TYPE) {
            break;
        }
    }
    assert_config("proxy", proxy_config, &datacenter, 1);
});

trace_test!(datacenter_discovery_corrosion, {
    let mut sc = qt::sandbox_config!();

    let icao_code = "EIDW".parse().unwrap();

    sc.push("relay", RelayPailConfig::default(), &[]);
    sc.push(
        "agent",
        AgentPailConfig {
            icao_code,
            ..Default::default()
        },
        &["relay"],
    );
    sc.push(
        "proxy",
        ProxyPailConfig {
            corrosion: true,
            ..Default::default()
        },
        &["relay"],
    );

    let mut sandbox = sc.spinup().await;

    let Pail::Agent(AgentPail { qcmp_port, .. }) = &sandbox.pails["agent"] else {
        unreachable!()
    };
    let datacenter = quilkin::config::Datacenter {
        qcmp_port: *qcmp_port,
        icao_code,
    };
    let Pail::Proxy(ProxyPail { config, .. }) = &sandbox.pails["proxy"] else {
        unreachable!()
    };
    let config = config.clone();

    let has_datacenter = || {
        let dcs = config.dyn_cfg.datacenters().unwrap().read();
        dcs.iter().any(|dc| *dc.value() == datacenter)
    };
    async fn wait_until(condition: impl Fn() -> bool, what: &str) {
        tokio::time::timeout(std::time::Duration::from_millis(RECV_TIMEOUT), async {
            while !condition() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
    }

    wait_until(has_datacenter, "the agent's datacenter").await;

    sandbox.stop("agent").await;
    wait_until(|| !has_datacenter(), "the datacenter to be removed").await;
});

trace_test!(filter_update, {
    let mut sc = qt::sandbox_config!();

    sc.push("server", ServerPailConfig::default(), &[]);
    sc.push(
        "relay",
        RelayPailConfig {
            config: Some(TestConfig {
                filters: FilterChain::try_create([
                    Capture::as_filter_config(capture::Config {
                        metadata_key: filters::capture::CAPTURED_BYTES.into(),
                        strategy: filters::capture::Strategy::Suffix(capture::Suffix {
                            size: 0,
                            remove: true,
                        }),
                    })
                    .unwrap(),
                    TokenRouter::as_filter_config(None).unwrap(),
                ])
                .unwrap(),
                ..Default::default()
            }),
            ..Default::default()
        },
        &[],
    );
    sc.push(
        "agent",
        AgentPailConfig {
            endpoints: vec![("server", "")],
            ..Default::default()
        },
        &["server", "relay"],
    );
    sc.push("proxy", ProxyPailConfig::default(), &["relay"]);

    let mut sandbox = sc.spinup().await;

    let (mut server_rx, server_addr) = sandbox.server("server");
    let (proxy_address, mut proxy_delta_rx) = sandbox.proxy("proxy");

    let mut agent_config = sandbox.config_file("agent");
    let mut relay_config = sandbox.config_file("relay");

    let client = sandbox.client();

    let mut token = b"g".to_vec();

    sandbox.sleep(1000).await;
    loop {
        match proxy_delta_rx.try_recv() {
            Ok(_rt) => {}
            Err(tokio::sync::mpsc::error::TryRecvError::Empty) => break,
            Err(_) => unreachable!(),
        }
    }

    for _ in 0..100 {
        relay_config.update(|config| {
            config.filters = FilterChain::try_create([
                Capture::as_labeled_filter_config(
                    capture::Config {
                        metadata_key: filters::capture::CAPTURED_BYTES.into(),
                        strategy: filters::capture::Strategy::Suffix(capture::Suffix {
                            size: token.len() as _,
                            remove: true,
                        }),
                    },
                    token.len().to_string(),
                )
                .unwrap(),
                TokenRouter::as_filter_config(None).unwrap(),
            ])
            .unwrap();
        });

        agent_config.update(|config| {
            config.clusters.insert_default(
                [Endpoint::with_metadata(
                    server_addr.into(),
                    quilkin::net::endpoint::Metadata {
                        token: token.clone().into(),
                    },
                )]
                .into(),
            );
        });

        let mut updates = 0x0;
        while (updates & 0x11) != 0x11 {
            let rt = sandbox
                .timeout(RECV_TIMEOUT, proxy_delta_rx.recv())
                .await
                .0
                .unwrap();

            match rt.as_ref() {
                quilkin::xds::FILTER_CHAIN_TYPE => updates |= 0x1,
                quilkin::xds::CLUSTER_TYPE => updates |= 0x10,
                _ => {}
            }
        }

        let mut msg = b"hello".to_vec();
        msg.extend_from_slice(&token);

        tracing::info!(len = token.len(), "sending packet");
        client.send_to(&msg, proxy_address).await.unwrap();

        tracing::info!(len = token.len(), "received packet");
        assert_eq!(
            "hello",
            sandbox
                .timeout(RECV_TIMEOUT, server_rx.recv())
                .await
                .0
                .unwrap()
        );

        tracing::info!(len = token.len(), "sending bad packet");
        // send an invalid packet
        msg.truncate(5);
        msg.extend((0..token.len()).map(|_| b'b'));
        client.send_to(&msg, proxy_address).await.unwrap();

        sandbox.expect_timeout(50, server_rx.recv()).await;
        tracing::info!(len = token.len(), "didn't receive bad packet");

        token.push(b'g');
    }
});

trace_test!(
    /// A corrosion-pull proxy that reconnects to a restarted relay converges on
    /// its state, including changes made while disconnected.
    relay_restart,
    {
        let mut sc = qt::sandbox_config!();

        sc.push("server1", ServerPailConfig::default(), &[]);
        sc.push("server2", ServerPailConfig::default(), &[]);
        sc.push(
            "relay",
            RelayPailConfig {
                config: Some(TestConfig {
                    filters: FilterChain::try_create([
                        Capture::as_filter_config(capture::Config {
                            metadata_key: filters::capture::CAPTURED_BYTES.into(),
                            strategy: filters::capture::Strategy::Suffix(capture::Suffix {
                                size: 3,
                                remove: true,
                            }),
                        })
                        .unwrap(),
                        TokenRouter::as_filter_config(None).unwrap(),
                    ])
                    .unwrap(),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &[],
        );
        sc.push(
            "agent",
            AgentPailConfig {
                endpoints: vec![("server1", "aaa"), ("server2", "bbb")],
                ..Default::default()
            },
            &["server1", "server2", "relay"],
        );
        sc.push(
            "proxy",
            ProxyPailConfig {
                corrosion: true,
                ..Default::default()
            },
            &["relay"],
        );

        let mut sandbox = sc.spinup().await;

        let (proxy_address, _) = sandbox.proxy("proxy");
        let (mut server1_rx, _) = sandbox.server("server1");
        let (mut server2_rx, server2_addr) = sandbox.server("server2");
        let mut agent_config = sandbox.config_file("agent");
        let client = sandbox.client();

        sandbox
            .block_until_packet_gets_through(
                b"oneaaa",
                "one",
                &client,
                &proxy_address,
                &mut server1_rx,
            )
            .await;
        sandbox
            .block_until_packet_gets_through(
                b"twobbb",
                "two",
                &client,
                &proxy_address,
                &mut server2_rx,
            )
            .await;

        // Changed while the proxy can't receive it: server1 is removed and the
        // token of server2 is replaced. The restarted relay has an empty database.
        sandbox.stop("relay").await;
        agent_config.update(|config| {
            config.clusters.insert_default(
                [Endpoint::with_metadata(
                    server2_addr.into(),
                    quilkin::net::endpoint::Metadata {
                        token: b"ccc".into(),
                    },
                )]
                .into(),
            );
        });
        sandbox.start("relay").await;

        sandbox
            .block_until_packet_gets_through(
                b"twoccc",
                "two",
                &client,
                &proxy_address,
                &mut server2_rx,
            )
            .await;

        let Pail::Proxy(ProxyPail { config, .. }) = &sandbox.pails["proxy"] else {
            unreachable!()
        };
        let clusters = config.dyn_cfg.clusters().unwrap().read();
        for token in [b"aaa", b"bbb"] {
            let mut destination = None;
            clusters.destination_for_token(
                quilkin::net::cluster::TokenHash::new(token),
                &mut destination,
            );
            assert_eq!(destination, None, "a stale token still routes");
        }
    }
);
