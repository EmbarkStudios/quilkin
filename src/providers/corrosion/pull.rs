use super::*;

use corrosion::persistent::{
    self, SubMetrics,
    replica::{Replica, ReplicaStore},
};

struct Sub {
    #[allow(unused)]
    client: client::SubscriptionClient,
    stream: client::SubClientStream,
}

struct SubState {
    /// The root client, we need to keep this alive as long as we have
    /// subscriptions that use it
    #[allow(unused)]
    client: client::Client,
    /// Subscription to servers
    servers: Sub,
    /// Subscription to cluster agents
    clusters: Sub,
    /// Subscription to the filter config
    filter: Sub,
}

/// The local copies of the subscribed queries.
#[derive(Default)]
struct Replicas {
    servers: Replica<crate::net::EndpointAddress>,
    datacenters: Replica<std::net::IpAddr>,
    filter: Replica<()>,
}

impl Replicas {
    fn resume_points(&self) -> ResumePoints {
        let mut points = QuerySet::new();
        points[Which::Servers] = self.servers.resume_point();
        points[Which::Clusters] = self.datacenters.resume_point();
        points[Which::Filter] = self.filter.resume_point();
        points
    }

    fn is_synced(&self) -> bool {
        self.servers.is_synced() && self.datacenters.is_synced() && self.filter.is_synced()
    }

    fn start(&mut self, subs: &SubState) {
        let start = |sub: &Sub| (sub.stream.id, sub.stream.start);
        let (matcher, stream_start) = start(&subs.servers);
        self.servers.start(matcher, stream_start);
        let (matcher, stream_start) = start(&subs.clusters);
        self.datacenters.start(matcher, stream_start);
        let (matcher, stream_start) = start(&subs.filter);
        self.filter.start(matcher, stream_start);
    }
}

/// Writes `servers` rows to the `corrosion` locality.
pub struct ServerStore<'a>(pub crate::net::cluster::CorrosionWriter<'a>);

impl ServerStore<'_> {
    fn parse(
        row: &[SqliteValue],
    ) -> crate::Result<(crate::net::EndpointAddress, quilkin_types::Token)> {
        let row = corrosion::db::read::ServerRow::from_sql(row)?;
        let address = crate::net::EndpointAddress {
            host: row.endpoint.address,
            port: row.endpoint.port,
        };
        Ok((address, row.token))
    }
}

impl ReplicaStore for ServerStore<'_> {
    type Key = crate::net::EndpointAddress;

    fn upsert(&mut self, row: &[SqliteValue]) -> crate::Result<Self::Key> {
        let (address, token) = Self::parse(row)?;
        self.0.upsert(address.clone(), token);
        Ok(address)
    }

    fn remove(&mut self, row: &[SqliteValue]) -> crate::Result<Self::Key> {
        let (address, _) = Self::parse(row)?;
        if !self.0.remove(&address) {
            tracing::warn!(%address, "address not found for removal");
        }
        Ok(address)
    }

    fn remove_key(&mut self, key: &Self::Key) {
        self.0.remove(key);
    }
}

/// Writes `dc` rows to the datacenter map.
struct DatacenterStore<'a>(&'a crate::config::DatacenterMap);

impl ReplicaStore for DatacenterStore<'_> {
    type Key = std::net::IpAddr;

    fn upsert(&mut self, row: &[SqliteValue]) -> crate::Result<Self::Key> {
        let dc = corrosion::db::read::DatacenterRow::from_sql(row)?;
        self.0.insert(
            dc.ip,
            crate::config::Datacenter {
                qcmp_port: dc.qcmp_port,
                icao_code: dc.icao,
            },
        );
        Ok(dc.ip)
    }

    fn remove(&mut self, row: &[SqliteValue]) -> crate::Result<Self::Key> {
        let dc = corrosion::db::read::DatacenterRow::from_sql(row)?;
        self.0.remove(dc.ip);
        Ok(dc.ip)
    }

    fn remove_key(&mut self, key: &Self::Key) {
        self.0.remove(*key);
    }
}

/// Writes the `filter` row to the filter chain.
///
/// Deleting the row keeps the current chain.
struct FilterStore<'a>(&'a crate::config::filter::FilterChainConfig);

impl ReplicaStore for FilterStore<'_> {
    type Key = ();

    fn upsert(&mut self, row: &[SqliteValue]) -> crate::Result<Self::Key> {
        let column = row.first().context("missing 'filter' column")?;
        let filter = column.as_str().with_context(|| {
            format!(
                "'filter' column is {:?}, not a string",
                column.column_type()
            )
        })?;

        self.0
            .store(serde_json::from_str(filter).context("failed to deserialize filter")?);
        Ok(())
    }

    fn remove(&mut self, _row: &[SqliteValue]) -> crate::Result<Self::Key> {
        tracing::warn!("ignoring `filter` deletion event");
        Ok(())
    }

    fn remove_key(&mut self, _key: &Self::Key) {
        tracing::warn!("ignoring `filter` absent from snapshot");
    }
}

pub(super) async fn corrosion_subscribe(
    state: State,
    endpoints: CorrosionAddrs,
    hc: HealthCheck,
) -> crate::Result<()> {
    let mut replicas = Replicas::default();

    // Sent at subscribe so the server can register this node, letting others
    // measure it. Absent when this node serves no QCMP.
    let identity = state.dyn_cfg.qcmp_port().map(|port| {
        (
            port.load(),
            state.dyn_cfg.icao_code.load(),
            state.dyn_cfg.capabilities(),
        )
    });

    loop {
        let connect_to_corrosion = connect_first(&endpoints, |addr| {
            let points = replicas.resume_points();
            async move {
                connect_and_sub(&addr, &points, identity)
                    .instrument(tracing::debug_span!("connect_and_sub", address = %addr))
                    .await
            }
        });

        let (sstate, address) = match connect_to_corrosion
            .instrument(tracing::trace_span!("corrosion_subscribe"))
            .await
        {
            Ok(c) => c,
            Err(error) => {
                tracing::warn!(%error, "unable to subscribe to a corrosion server");
                continue;
            }
        };

        tracing::info!(%address, "successfully subscribed to corrosion server");
        replicas.start(&sstate);

        // Phoenix measures the relay it is subscribed to. Only that relay tells
        // us its QCMP port, so the set is whichever one we reached.
        if let Some(reference_hosts) = state.dyn_cfg.reference_hosts() {
            let host = match (sstate.servers.stream.qcmp_port, address.to_socket_addr()) {
                (Some(port), Ok(resolved)) => {
                    let host = std::net::SocketAddr::new(resolved.ip(), port);
                    tracing::info!(%host, "phoenix reference host advertised");
                    Some(host)
                }
                (None, _) => {
                    tracing::info!(%address, "corrosion server advertised no QCMP port");
                    None
                }
                (Some(_), Err(error)) => {
                    tracing::warn!(%address, %error, "cannot resolve the subscribed server");
                    None
                }
            };

            reference_hosts.store(host.into_iter().collect());
        }

        let result = {
            let _metrics = crate::metrics::ActiveProviderMetrics::new(address.to_string());

            process_subscription_events(&state, sstate, &mut replicas, &hc)
                .instrument(tracing::debug_span!("corrosion subscription events", %address))
                .await
        };

        tracing::info!(%address, ?result, "lost connection to corrosion server");

        hc.store(false, atomic::Ordering::Relaxed);
    }
}

/// Attempts to connect to and subscribe to the queries to keep this proxy up to
/// date with cluster status
async fn connect_and_sub(
    addr: &crate::net::EndpointAddress,
    resume_points: &ResumePoints,
    identity: Option<(u16, quilkin_types::IcaoCode, quilkin_types::Capabilities)>,
) -> crate::Result<SubState> {
    tracing::debug!("connecting to corrosion server");

    let addr = addr.to_socket_addr_async().await?;
    let root = client::Client::connect_insecure(
        addr,
        persistent::Metrics::new(crate::metrics::registry()),
    )
    .await
    .context("failed to connect")?;

    tracing::debug!("connected to corrosion server");

    let mut js = tokio::task::JoinSet::new();
    js.spawn({
        let root = root.clone();
        let resume = resume_points[Which::Servers];

        async move {
            let mut sp = SubParams::new(pubsub::SERVER_QUERY);
            sp.resume = resume;
            // Only the first subscription registers; the row is keyed by
            // address, so repeating it on the other two would just rewrite it.
            (
                client::SubscriptionClient::connect(root, sp, identity).await,
                Which::Servers,
            )
        }
    });
    js.spawn({
        let root = root.clone();
        let resume = resume_points[Which::Clusters];

        async move {
            let mut sp = SubParams::new(pubsub::DC_QUERY);
            sp.resume = resume;
            (
                client::SubscriptionClient::connect(root, sp, None).await,
                Which::Clusters,
            )
        }
    });
    js.spawn({
        let root = root.clone();
        let resume = resume_points[Which::Filter];

        async move {
            let mut sp = SubParams::new(pubsub::FILTER_QUERY);
            sp.resume = resume;
            (
                client::SubscriptionClient::connect(root, sp, None).await,
                Which::Filter,
            )
        }
    });

    let mut sub_set = QuerySet::new();

    while let Some(result) = js.join_next().await {
        let (result, which) = result.wrap_err("failed to join subscribe task")?;
        let (client, stream) =
            result.with_context(|| format!("failed to subscribe to '{which}' query"))?;
        sub_set[which] = Some(Sub { client, stream });
    }

    tracing::debug!("subscribed to corrosion server");

    let (servers, clusters, filter) = sub_set.assume_initialized();

    Ok(SubState {
        client: root,
        servers,
        clusters,
        filter,
    })
}

/// Applies the events of the subscriptions until one of them ends.
///
/// Marks `hc` healthy once every replica is synced.
async fn process_subscription_events(
    state: &State,
    mut subs: SubState,
    replicas: &mut Replicas,
    hc: &HealthCheck,
) -> crate::Result<()> {
    let mut healthy = false;

    loop {
        if !healthy && replicas.is_synced() {
            healthy = true;
            hc.store(true, atomic::Ordering::Relaxed);
        }

        let mut subm = SubMetrics {
            total_events: 0,
            failures: 0,
        };

        let stream = tokio::select! {
            biased;
            events = subs.servers.stream.rx.recv() => {
                let events = events.context("'servers' subscription was closed")?;
                if let Some(clusters) = state.dyn_cfg.clusters() {
                    let clusters = clusters.write();
                    let mut store = ServerStore(clusters.corrosion_writer());
                    replicas.servers.apply(events, &mut store, &mut subm);
                }
                "servers"
            }
            events = subs.clusters.stream.rx.recv() => {
                let events = events.context("'clusters' subscription was closed")?;
                if let Some(dcs) = state.dyn_cfg.datacenters() {
                    let dcs = dcs.write();
                    replicas.datacenters.apply(events, &mut DatacenterStore(&dcs), &mut subm);
                }
                "clusters"
            }
            events = subs.filter.stream.rx.recv() => {
                let events = events.context("'filter' subscription was closed")?;
                if let Some(filters) = state.dyn_cfg.filters() {
                    replicas.filter.apply(events, &mut FilterStore(filters), &mut subm);
                }
                "filter"
            }
        };

        crate::metrics::corrosion::subscription_events(stream).add(subm.total_events as i64);

        if subm.failures > 0 {
            crate::metrics::corrosion::subscription_failures(stream).add(subm.failures as i64);
        }
    }
}
