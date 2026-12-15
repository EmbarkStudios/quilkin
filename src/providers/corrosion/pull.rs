use super::*;

use corrosion::persistent;

/// The position of a subscription in the changes of its matcher.
struct Cursor {
    matcher: uuid::Uuid,
    change: Option<ChangeId>,
}

impl Cursor {
    /// `previous` is kept only if `stream` resumed from it.
    fn new(stream: &client::SubClientStream, previous: Option<ResumePoint>) -> Self {
        let change = match stream.start {
            StreamStart::Resumed => previous
                .filter(|point| point.matcher() == stream.id)
                .map(|point| point.change()),
            StreamStart::Snapshot => None,
        };

        Self {
            matcher: stream.id,
            change,
        }
    }

    #[inline]
    fn advance(&mut self, change: ChangeId) {
        self.change = Some(change);
    }

    #[inline]
    fn resume_point(&self) -> Option<ResumePoint> {
        self.change
            .map(|change| ResumePoint::new(self.matcher, change))
    }
}

struct Sub {
    #[allow(unused)]
    client: client::SubscriptionClient,
    stream: client::SubClientStream,
    cursor: Cursor,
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

impl SubState {
    fn resume_points(&self) -> ResumePoints {
        let mut points = QuerySet::new();
        points[Which::Servers] = self.servers.cursor.resume_point();
        points[Which::Clusters] = self.clusters.cursor.resume_point();
        points[Which::Filter] = self.filter.cursor.resume_point();
        points
    }
}

pub(super) async fn corrosion_subscribe(
    state: State,
    endpoints: CorrosionAddrs,
    hc: HealthCheck,
) -> crate::Result<()> {
    let mut resume_points = QuerySet::new();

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
            let points = resume_points.clone();
            async move {
                connect_and_sub(&addr, &points, identity)
                    .instrument(tracing::debug_span!("connect_and_sub", address = %addr))
                    .await
            }
        });

        let (mut sstate, address) = match connect_to_corrosion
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
        hc.store(true, atomic::Ordering::Relaxed);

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

        let _res = {
            let _metrics = crate::metrics::ActiveProviderMetrics::new(address.to_string());

            process_subscription_events(&state, &mut sstate)
                .instrument(tracing::debug_span!("corrosion subscription events", %address))
                .await
        };

        resume_points = sstate.resume_points();

        tracing::info!(%address, "lost connection to corrosion server");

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
        let cursor = Cursor::new(&stream, resume_points[which]);
        sub_set[which] = Some(Sub {
            client,
            stream,
            cursor,
        });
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

/// The actual core of the event loop, applies the events from the authoritative
/// server to reflect its state locally
async fn process_subscription_events(state: &State, sstate: &mut SubState) -> crate::Result<()> {
    use corrosion::{db::read as db, persistent::SubMetrics, pubsub::SubscriptionStream};
    use pubsub::ChangeType;

    let process_server_events = |events: Option<SubscriptionStream>,
                                 cursor: &mut Cursor,
                                 subm: &mut SubMetrics|
     -> crate::Result<()> {
        let events = events.context("subscription was closed")?;
        let Some(servers) = state.dyn_cfg.clusters() else {
            return Ok(());
        };

        if let Some(change) = servers.write().corrosion_apply(events, subm) {
            cursor.advance(change);
        }
        Ok(())
    };

    let process_cluster_events = |events: Option<SubscriptionStream>,
                                  cursor: &mut Cursor,
                                  subm: &mut SubMetrics|
     -> crate::Result<()> {
        let events = events.context("subscription was closed")?;
        let Some(dcs) = state.dyn_cfg.datacenters() else {
            // TODO: Don't subscribe if we don't have this
            return Ok(());
        };

        use crate::config::Datacenter;

        process_events(events, cursor, subm, |ct, row| {
            let dc =
                db::DatacenterRow::from_sql(row).context("failed to deserialize datacenter row")?;

            match ct {
                ChangeType::Insert | ChangeType::Update => {
                    dcs.modify(|dcs| {
                        dcs.insert(
                            dc.ip,
                            Datacenter {
                                qcmp_port: dc.qcmp_port,
                                icao_code: dc.icao,
                            },
                        );
                    });
                }
                ChangeType::Delete => {
                    dcs.modify(|dcs| {
                        dcs.remove(dc.ip);
                    });
                }
            }

            Ok(())
        });

        Ok(())
    };

    let process_filter_events = |events: Option<SubscriptionStream>,
                                 cursor: &mut Cursor,
                                 subm: &mut SubMetrics|
     -> crate::Result<()> {
        let events = events.context("subscription was closed")?;
        let Some(fcf) = state.dyn_cfg.filters() else {
            // TODO: Don't subscribe if we don't have this
            return Ok(());
        };

        process_events(events, cursor, subm, |ct, row| {
            match ct {
                ChangeType::Insert | ChangeType::Update => {
                    let column = row.first().context("missing 'filter' column")?;

                    let filter = column.as_str().with_context(|| {
                        format!(
                            "'filter' column is {:?}, not a string",
                            column.column_type()
                        )
                    })?;

                    fcf.store(
                        serde_json::from_str(filter).context("failed to deserialize filter")?,
                    );
                }
                ChangeType::Delete => {
                    // TODO: what do we actually want to do here?
                    tracing::warn!("ignoring `filter` deletion event");
                }
            }

            Ok(())
        });

        Ok(())
    };

    loop {
        let mut subm = persistent::SubMetrics {
            total_events: 0,
            failures: 0,
        };

        let res = tokio::select! {
            biased;
            sc = sstate.servers.stream.rx.recv() => {
                let span = tracing::info_span!("servers");
                let _s = span.enter();
                process_server_events(sc, &mut sstate.servers.cursor, &mut subm).context("processing 'servers' event").map(|_|"servers")
            }
            dc = sstate.clusters.stream.rx.recv() => {
                let span = tracing::info_span!("clusters");
                let _s = span.enter();
                process_cluster_events(dc, &mut sstate.clusters.cursor, &mut subm).context("processing 'clusters' event").map(|_|"clusters")
            }
            fc = sstate.filter.stream.rx.recv() => {
                let span = tracing::info_span!("filter");
                let _s = span.enter();
                process_filter_events(fc, &mut sstate.filter.cursor, &mut subm).context("processing 'filter' event").map(|_|"filter")
            }
        };

        match res {
            Ok(stream) => {
                crate::metrics::corrosion::subscription_events(stream)
                    .add(subm.total_events as i64);

                if subm.failures > 0 {
                    crate::metrics::corrosion::subscription_failures(stream)
                        .add(subm.failures as i64);
                }
            }
            Err(error) => {
                tracing::error!(?error, "error processing subscription event");
                return Err(error);
            }
        }
    }
}

/// Applies a block of subscription events, advancing `cursor`.
///
/// `apply` is called with each row that changed, receiving [`ChangeType::Insert`]
/// for rows in the initial query state. Application failures are logged and
/// counted, but don't stop processing of the remaining events.
fn process_events(
    events: corrosion::pubsub::SubscriptionStream,
    cursor: &mut Cursor,
    subm: &mut corrosion::persistent::SubMetrics,
    mut apply: impl FnMut(pubsub::ChangeType, &[SqliteValue]) -> crate::Result<()>,
) {
    use pubsub::{ChangeType, QueryEvent};

    let mut successful = 0;

    for event in events {
        subm.total_events += 1;

        let event = match event {
            Ok(e) => e,
            Err(error) => {
                tracing::error!(%error, "failed to deserialize event");
                continue;
            }
        };

        match event {
            // The state of a row that matches our query changed
            QueryEvent::Change(ct, _rid, row, id) => {
                if let Err(error) = apply(ct, &row) {
                    tracing::error!(%error, "failed to apply change");
                    continue;
                }

                cursor.advance(id);
            }
            // The state of a row in the initial query
            QueryEvent::Row(_rid, row) => {
                if let Err(error) = apply(ChangeType::Insert, &row) {
                    tracing::error!(%error, "failed to apply row");
                    continue;
                }
            }
            QueryEvent::Error(error) => {
                tracing::error!(%error, "error event from subscription");
                continue;
            }
            // Marks the end of the initial query to catch us up to the current state of the server
            QueryEvent::EndOfQuery { time, change_id } => {
                tracing::debug!(elapsed = ?Duration::from_secs_f64(time), ?change_id, "received initial state");
                if let Some(change) = change_id {
                    cursor.advance(change);
                }
            }
            QueryEvent::Columns(_) => {
                // irrelevant
            }
        }

        successful += 1;
    }

    subm.failures = subm.total_events - successful;
}
