use super::*;
use corrosion::persistent::{self, client, proto::v1};
use quilkin_types::{Endpoint, IcaoCode, Token};
use std::{collections::BTreeMap, sync::Arc};
use tokio::sync::{broadcast, mpsc};

pub(super) fn corrosion_mutate(
    qcmp: &crate::config::qcmp::QcmpPort,
    icao: &crate::config::NotifyingIcaoCode,
    capabilities: quilkin_types::Capabilities,
    endpoints: CorrosionAddrs,
    hc: HealthCheck,
) -> (ServerMutator, Pusher) {
    let (tx, rx) = mpsc::unbounded_channel();
    let ls = Arc::new(LocalState::default());

    let agent_info = AgentInfo {
        qcmp: qcmp.load(),
        icao: icao.load(),
        capabilities,
    };

    (
        ServerMutator {
            state: ls.clone(),
            tx,
        },
        Pusher {
            hc,
            endpoints,
            state: ls,
            rx: Some(rx),
            agent_info,
            qcmp: qcmp.subscribe(),
            icao: icao.subscribe(),
        },
    )
}

#[derive(Copy, Clone)]
struct AgentInfo {
    qcmp: u16,
    icao: IcaoCode,
    capabilities: quilkin_types::Capabilities,
}

pub enum Mutation {
    Upsert(uuid::Uuid),
    Update(uuid::Uuid),
    Remove(Endpoint),
}

/// Keeps track of server state, publishing changes to a remote corrosion database
///
/// Unlike the xDS version of tracking, this specializes for the k8s usecase, so
/// servers are locally uniquely identified by their [uid](https://kubernetes.io/docs/concepts/overview/working-with-objects/names/#uids)
/// rather than their endpoint
#[derive(Clone)]
pub struct ServerMutator {
    state: Arc<LocalState>,
    tx: mpsc::UnboundedSender<Mutation>,
}

impl ServerMutator {
    /// Creates a mutator for tests
    #[inline]
    pub fn testing(state: Arc<LocalState>) -> (Self, mpsc::UnboundedReceiver<Mutation>) {
        let (tx, rx) = mpsc::unbounded_channel();
        (Self { state, tx }, rx)
    }

    /// Upserts the server, updating it if it already exists and 1 or more details
    /// differ from the current state, or adding it if it doesn't exist
    #[inline]
    pub fn upsert_server(&self, id: uuid::Uuid, endpoint: Endpoint, tok: Token) {
        match self.state.servers.entry(id) {
            dashmap::Entry::Vacant(ve) => {
                ve.insert((endpoint, tok));
                self.send(Mutation::Upsert(id));
            }
            dashmap::Entry::Occupied(mut oc) => {
                let v = oc.get_mut();
                // This would indicate we got a new pod with a different endpoint
                // address with the same uuid as a different pod that wasn't deleted
                // which should be impossible, honor it, but emit a warning
                if v.0 != endpoint {
                    tracing::warn!(%id, old = %v.0, new = %endpoint, "uuid endpoint has changed, replacing the endpoint");
                    self.send(Mutation::Remove(std::mem::replace(&mut v.0, endpoint)));
                    v.1 = tok;
                    self.send(Mutation::Upsert(id));
                } else if v.1 == tok {
                    tracing::debug!(%id, %endpoint, "ignoring server upsert, token is the same");
                } else {
                    v.1 = tok;
                    self.send(Mutation::Update(id));
                }
            }
        }
    }

    /// Does a full replacement of the local state
    ///
    /// This is used when k8s does an `Init` -> `InitApply` -> `InitDone` which
    /// is essentially a full state reset, so this can both add, update, and
    /// delete servers
    #[inline]
    pub fn replace(&self, set: BTreeMap<uuid::Uuid, (Endpoint, Token)>) {
        // Remove servers that aren't part of the replacement set
        let mut to_remove = Vec::new();
        for entry in self.state.servers.iter() {
            if !set.contains_key(entry.key()) {
                to_remove.push(*entry.key());
            }
        }

        for uid in to_remove {
            self.remove_server(uid);
        }

        for (uid, (ep, ts)) in set {
            self.upsert_server(uid, ep, ts);
        }
    }

    /// Removes the server with the specified `UUID`
    #[inline]
    pub fn remove_server(&self, id: uuid::Uuid) {
        let Some((_, v)) = self.state.servers.remove(&id) else {
            return;
        };

        self.send(Mutation::Remove(v.0));
    }

    #[inline]
    fn send(&self, to_send: Mutation) {
        drop(self.tx.send(to_send));
    }
}

/// Accumulates mutations to the local state so we can batch mutations when
/// sending to a remote server
pub struct Accumulator {
    upserts: Vec<v1::ServerUpsert>,
    updates: Vec<v1::ServerUpdate>,
    removes: Vec<Endpoint>,
    icao: IcaoCode,
}

impl Accumulator {
    #[inline]
    pub fn new(icao: IcaoCode) -> Self {
        Self {
            upserts: Vec::new(),
            updates: Vec::new(),
            removes: Vec::new(),
            icao,
        }
    }

    /// Adds this mutation if it is still valid
    #[inline]
    pub fn accumulate(&mut self, state: &LocalState, mutation: Mutation) {
        match mutation {
            Mutation::Upsert(id) => {
                if let Some(server) = state.servers.get(&id) {
                    self.upserts.push(v1::ServerUpsert {
                        endpoint: server.0.clone(),
                        icao: self.icao,
                        token: server.1.clone(),
                    });
                }
            }
            Mutation::Update(id) => {
                if let Some(server) = state.servers.get(&id) {
                    self.updates.push(v1::ServerUpdate {
                        endpoint: server.0.clone(),
                        token: Some(server.1.clone()),
                        icao: None,
                    });
                }
            }
            Mutation::Remove(ep) => {
                self.removes.push(ep);
            }
        }
    }

    /// Resets the accumulator, returning any mutations
    #[inline]
    #[allow(clippy::type_complexity)]
    pub fn take(
        &mut self,
    ) -> (
        Option<Vec<v1::ServerUpsert>>,
        Option<Vec<v1::ServerUpdate>>,
        Option<Vec<Endpoint>>,
    ) {
        let up = (!self.upserts.is_empty()).then_some(std::mem::take(&mut self.upserts));
        let u = (!self.updates.is_empty()).then_some(std::mem::take(&mut self.updates));
        let r = (!self.removes.is_empty()).then_some(std::mem::take(&mut self.removes));

        (up, u, r)
    }
}

#[derive(Default)]
pub struct LocalState {
    servers: dashmap::DashMap<uuid::Uuid, (Endpoint, Token)>,
}

impl LocalState {
    /// For testing, converts the current state to an endpoint -> token map
    #[inline]
    pub fn to_map(&self) -> BTreeMap<Endpoint, Token> {
        self.servers
            .iter()
            .map(|srv| (srv.0.clone(), srv.1.clone()))
            .collect()
    }
}

/// Pushes changes to a remote server
pub struct Pusher {
    hc: HealthCheck,
    endpoints: CorrosionAddrs,
    state: Arc<LocalState>,
    /// `None` once the [`ServerMutator`] is dropped. The connection, and the
    /// registration it holds, stays open.
    rx: Option<mpsc::UnboundedReceiver<Mutation>>,
    qcmp: broadcast::Receiver<u16>,
    icao: broadcast::Receiver<IcaoCode>,
    agent_info: AgentInfo,
}

/// How long shutdown waits for the stream to end.
const CLOSE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);

impl Pusher {
    /// Pushes changes until `shutdown` is cancelled, reconnecting as needed.
    pub async fn push_changes(
        mut self,
        shutdown: tokio_util::sync::CancellationToken,
    ) -> crate::Result<()> {
        loop {
            let connect_to_corrosion = connect_first(&self.endpoints, |addr| {
                let info = self.agent_info;
                async move { connect(&addr, info).await }
            });

            let connected = tokio::select! {
                connected = connect_to_corrosion
                    .instrument(tracing::trace_span!("corrosion_connect")) => connected,
                () = shutdown.cancelled() => return Ok(()),
            };

            let (client, address) = match connected {
                Ok(c) => c,
                Err(error) => {
                    tracing::warn!(%error, "unable to connect to a corrosion server");
                    continue;
                }
            };

            tracing::info!(%address, "successfully connected to corrosion server");
            self.hc.store(true, atomic::Ordering::Relaxed);

            self.push(client, &shutdown)
                .instrument(tracing::debug_span!("corrosion mutation events", %address))
                .await;

            self.hc.store(false, atomic::Ordering::Relaxed);

            if shutdown.is_cancelled() {
                return Ok(());
            }
        }
    }

    /// Pushes changes until the connection closes or `shutdown` is cancelled.
    ///
    /// On shutdown, sends the changes passed to the publisher, then ends the
    /// stream, which tells the server. Batched changes are dropped.
    async fn push(
        &mut self,
        client: client::MutationClient,
        shutdown: &tokio_util::sync::CancellationToken,
    ) {
        // TODO: we could eventually be smarter about this and not send state of
        // of the world if we've previously been connected to this server (or
        // one that had some or all of the same state), but for now it is much
        // simpler to send state of the world upon initial connection
        if let Some(rx) = &mut self.rx {
            while rx.try_recv().is_ok() {}
        }

        let closed = client.closed();
        tokio::pin!(closed);

        // Transmit the entirety of our current state
        let mut upserts = Vec::with_capacity(self.state.servers.len());
        let icao = self.agent_info.icao;

        for entry in self.state.servers.iter() {
            upserts.push(v1::ServerUpsert {
                endpoint: entry.0.clone(),
                icao,
                token: entry.1.clone(),
            });
        }

        let Ok(iter) = v1::ServerIter::new(v1::ServerChange::Upsert(upserts)) else {
            unreachable!()
        };

        if let Err(error) = client.send_batch(iter).await {
            tracing::warn!(%error, "failed to upsert initial server set");
            return;
        }

        let mut accumulator = Accumulator::new(icao);

        // How long mutations are batched before being flushed, starting from
        // the first accumulated mutation
        const BATCH_WINDOW: std::time::Duration = std::time::Duration::from_millis(50);
        let mut flush_deadline: Option<tokio::time::Instant> = None;

        let (tx, rx) = mpsc::channel(64);

        // Spawn a separate task to do the actual serialization and transmission to the remote server
        let publisher = tokio::task::spawn(async move {
            async fn publish_changes(
                client: &client::MutationClient,
                mut rx: mpsc::Receiver<v1::ServerChange>,
            ) -> Result<(), client::TransactionError> {
                while let Some(change) = rx.recv().await {
                    match v1::ServerIter::new(change) {
                        Ok(iter) => {
                            client.send_batch(iter).await?;
                        }
                        Err(mutate) => {
                            client.transactions(&[mutate]).await?;
                        }
                    }
                }

                Ok(())
            }

            if let Err(error) = publish_changes(&client, rx).await {
                tracing::error!(%error, "failed to push changes to server");
            }

            client.shutdown().await;
        });

        macro_rules! send {
            ($item:expr) => {
                if tx.send($item).await.is_err() {
                    tracing::warn!("lost connection to remote server");
                    return;
                }
            };
        }

        macro_rules! flush {
            () => {
                flush_deadline = None;
                let (up, u, r) = accumulator.take();

                if let Some(upserts) = up {
                    send!(v1::ServerChange::Upsert(upserts));
                }

                if let Some(removes) = r {
                    send!(v1::ServerChange::Remove(removes));
                }

                if let Some(updates) = u {
                    send!(v1::ServerChange::Update(updates));
                }
            };
        }

        // Transmit mutations. If we received mutations in the time between
        // the connection was made we might send duplicate data.
        loop {
            let flush_elapsed = async {
                match flush_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            };

            tokio::select! {
                biased;

                () = shutdown.cancelled() => {
                    drop(tx);
                    if tokio::time::timeout(CLOSE_TIMEOUT, publisher).await.is_err() {
                        tracing::warn!("connection did not close within {CLOSE_TIMEOUT:?}");
                    }
                    return;
                }
                () = &mut closed => {
                    tracing::warn!("lost connection to remote server");
                    return;
                }
                change = next_mutation(&mut self.rx) => {
                    let Some(change) = change else {
                        tracing::info!("mutation channel closed");
                        self.rx = None;
                        continue;
                    };

                    accumulator.accumulate(&self.state, change);

                    // `biased` polls this branch first, so flush inline if the
                    // window elapsed while mutations kept arriving
                    match flush_deadline {
                        Some(deadline) if deadline <= tokio::time::Instant::now() => {
                            flush!();
                        }
                        Some(_) => {}
                        None => {
                            flush_deadline = Some(tokio::time::Instant::now() + BATCH_WINDOW);
                        }
                    }
                }
                _ = flush_elapsed => {
                    flush!();
                }
                qcmp = self.qcmp.recv() => {
                    let Ok(qcmp) = qcmp else {
                        tracing::warn!("QCMP broadcaster has been closed");
                        continue;
                    };
                    if self.agent_info.qcmp != qcmp {
                        self.agent_info.qcmp = qcmp;
                        send!(v1::ServerChange::UpdateMutator(v1::MutatorUpdate {
                            qcmp_port: Some(qcmp),
                            icao: None,
                        }));
                    }
                }
                icao = self.icao.recv() => {
                    let Ok(icao) = icao else {
                        tracing::warn!("ICAO broadcaster has been closed");
                        continue;
                    };
                    if self.agent_info.icao != icao {
                        self.agent_info.icao = icao;
                        accumulator.icao = icao;
                        send!(v1::ServerChange::UpdateMutator(v1::MutatorUpdate {
                            icao: Some(icao),
                            qcmp_port: None,
                        }));
                    }
                }
            }
        }
    }
}

/// The next mutation, pending forever without a receiver.
async fn next_mutation(rx: &mut Option<mpsc::UnboundedReceiver<Mutation>>) -> Option<Mutation> {
    match rx {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

async fn connect(
    addr: &crate::net::EndpointAddress,
    info: AgentInfo,
) -> crate::Result<client::MutationClient> {
    let addr = addr.to_socket_addr_async().await?;
    let root = client::Client::connect_insecure(
        addr,
        persistent::Metrics::new(crate::metrics::registry()),
    )
    .await
    .context("failed to connect")?;

    Ok(client::MutationClient::connect(root, info.qcmp, info.icao, info.capabilities).await?)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Shutdown waits for the pusher, so it must return while unable to connect.
    #[tokio::test]
    async fn cancelled_pusher_returns_while_connecting() {
        // Bound and never read, so connecting times out
        let socket = std::net::UdpSocket::bind((std::net::Ipv6Addr::LOCALHOST, 0)).unwrap();
        let (_mutator, pusher) = corrosion_mutate(
            &crate::config::qcmp::QcmpPort::new(7600),
            &crate::config::NotifyingIcaoCode::default(),
            quilkin_types::Capabilities::empty(),
            vec![socket.local_addr().unwrap().into()],
            Default::default(),
        );

        let shutdown = tokio_util::sync::CancellationToken::new();
        let task = tokio::spawn(pusher.push_changes(shutdown.clone()));
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        shutdown.cancel();

        tokio::time::timeout(std::time::Duration::from_secs(1), task)
            .await
            .expect("pusher did not return")
            .unwrap()
            .unwrap();
    }
}
