/*
 * Copyright 2024 Google LLC All Rights Reserved.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

pub mod agones;

use eyre::ContextCompat;
use futures::Stream;
use k8s_openapi::api::core::v1::ConfigMap;
use kube::{
    core::DeserializeGuard,
    runtime::{WatchStreamExt as _, watcher::Event},
};

use agones::GameServer;

use crate::{config, metrics};

const CONFIGMAP: &str = "v1/ConfigMap";
const GAMESERVER: &str = "agones.dev/v1/GameServer";

#[inline]
fn track_event<T>(kind: &'static str, event: Event<T>) -> Event<T> {
    let ty = match &event {
        Event::Apply(_) => "apply",
        Event::Init => "init",
        Event::InitApply(_) => "init-apply",
        Event::InitDone => "init-done",
        Event::Delete(_) => "done",
    };

    metrics::k8s::events_total(kind, ty).inc();
    event
}

/// Client-side inactivity timeout for apiserver connections.
///
/// A watch connection that goes silent yields neither events nor errors, so this
/// is the only thing that detects one: kube's stream parks on `Pending` and the
/// tracked `resourceVersion` goes stale until the socket times out.
///
/// Bounded on both sides:
/// - above the apiserver's bookmark cadence (`defaultBookmarkFrequency`, 60s),
///   so an idle namespace is not read as a dead connection
/// - below the watch deadline (`timeoutSeconds`, 290s -- see
///   `gameserver_events`), or the connection is recycled before this can fire
///
/// kube's defaults pair a 290s deadline with a 295s read timeout; shorten one
/// only alongside the other.
const WATCH_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(90);

/// Builds a kube client that fails fast when a connection goes silent.
///
/// Prefer over [`kube::Client::try_default`], which leaves the read timeout at
/// kube's 295s default. See [`WATCH_IDLE_TIMEOUT`].
pub async fn client() -> crate::Result<kube::Client> {
    let mut config = kube::Config::infer().await?;
    config.read_timeout = Some(WATCH_IDLE_TIMEOUT);
    Ok(kube::Client::try_from(config)?)
}

const LEADER_LEASE_DURATION: kube_lease_manager::DurationSeconds = 3;
const LEADER_LEASE_RENEW_INTERVAL: kube_lease_manager::DurationSeconds = 1;

pub(crate) async fn update_leader_lock(
    client: kube::Client,
    namespace: impl AsRef<str>,
    lease_name: impl Into<String>,
    holder_id: impl Into<String>,
    leader_lock: config::LeaderLock,
    mut shutdown: tokio::sync::watch::Receiver<()>,
) -> crate::Result<()> {
    let manager = kube_lease_manager::LeaseManagerBuilder::new(client, lease_name)
        .with_namespace(namespace.as_ref())
        .with_identity(holder_id)
        .with_grace(LEADER_LEASE_RENEW_INTERVAL)
        .with_duration(LEADER_LEASE_DURATION)
        .build()
        .await?;

    loop {
        tokio::select! {
            lock_state = manager.changed() => {
                match lock_state {
                    Ok(state) => {
                        leader_lock.store(state);
                    },
                    Err(error) => {
                        tracing::error!(%error, "lease manager error");
                    },
                }
            }
            _ = shutdown.changed() => {
                // Release lock gracefully
                leader_lock.store(false);
                if let Err(error) = manager.release().await {
                    tracing::error!(%error, "error releasing lock");
                }
                break
            }
        }
    }
    Ok(())
}

/// Stores the filters of the `ConfigMap` `quilkin.yaml` entry.
///
/// If `resolve_pending`, a missing `ConfigMap`, or one without filters, resolves
/// a pending filter chain as empty.
pub fn update_filters_from_configmap(
    client: kube::Client,
    namespace: impl AsRef<str>,
    filters: config::filter::FilterChainConfig,
    resolve_pending: bool,
) -> impl Stream<Item = crate::Result<(), eyre::Error>> {
    async_stream::stream! {
        let mut cmap = None;
        for await event in configmap_events(client, namespace) {
            tracing::trace!("new configmap event");

            let event = match event {
                Ok(event) => event,
                Err(error) => {
                    metrics::k8s::errors_total(CONFIGMAP, "watch_error").inc();
                    yield Err(error.into());
                    continue;
                }
            };

            let configmap = match track_event(CONFIGMAP, event) {
                Event::Apply(configmap) => configmap,
                Event::Init => { yield Ok(()); continue; }
                Event::InitApply(configmap) => {
                    if cmap.is_none() {
                        cmap = Some(configmap);
                    }
                    yield Ok(());
                    continue;
                }
                Event::InitDone => {
                    if let Some(cmap) = cmap.take() {
                        cmap
                    } else {
                        if resolve_pending {
                            filters.resolve_pending();
                        }
                        yield Ok(());
                        continue;
                    }
                }
                Event::Delete(_) => {
                    metrics::k8s::filters(false);
                    filters.store(Default::default());
                    yield Ok(());
                    continue;
                }
            };

            let data = configmap.data.context("configmap data missing")?;
            let data = data.get("quilkin.yaml").context("quilkin.yaml property not found")?;
            let data: serde_json::Map<String, serde_json::Value> = serde_yaml::from_str(data)?;

            if let Some(de_filters) = data
                .get("filters")
                    .cloned()
                    .map(serde_json::from_value)
                    .transpose()?
            {
                metrics::k8s::filters(true);
                filters.store(de_filters);
            } else if resolve_pending {
                filters.resolve_pending();
            }

            yield Ok(());
        }
    }
}

fn configmap_events(
    client: kube::Client,
    namespace: impl AsRef<str>,
) -> impl Stream<Item = Result<Event<ConfigMap>, kube::runtime::watcher::Error>> {
    let config_namespace = namespace.as_ref();
    let configmap: kube::Api<ConfigMap> = kube::Api::namespaced(client, config_namespace);
    let config_writer = kube::runtime::reflector::store::Writer::<ConfigMap>::default();
    kube::runtime::watcher(
        configmap,
        kube::runtime::watcher::Config::default().labels("quilkin.dev/configmap=true"),
    )
    .default_backoff()
    .reflect(config_writer)
}

fn gameserver_events(
    client: kube::Client,
    namespace: impl AsRef<str>,
) -> impl Stream<Item = Result<Event<DeserializeGuard<GameServer>>, kube::runtime::watcher::Error>>
{
    let gameservers_namespace = namespace.as_ref();
    let gameservers: kube::Api<DeserializeGuard<GameServer>> =
        kube::Api::namespaced(client, gameservers_namespace);
    let gs_writer =
        kube::runtime::reflector::store::Writer::<DeserializeGuard<GameServer>>::default();
    // `timeout` is left at kube's default (`timeoutSeconds=290`). It caps how
    // long the apiserver holds the connection open, not event latency -- events
    // stream as they arrive -- so lowering it adds reconnect churn for no gain
    // in reactivity. Connection liveness is `WATCH_IDLE_TIMEOUT`'s job.
    let config = kube::runtime::watcher::Config {
        // Retreive unbounded results.
        page_size: None,
        ..Default::default()
    };

    kube::runtime::watcher(gameservers, config)
        .default_backoff()
        .reflect(gs_writer)
}

#[inline]
fn get_uid(res: &DeserializeGuard<GameServer>) -> Option<uuid::Uuid> {
    res.0.as_ref().ok().and_then(|gs| {
        let Some(uid) = gs.metadata.uid.as_ref() else {
            tracing::warn!("gameserver does not have a uid field");
            return None;
        };

        match uuid::Uuid::parse_str(uid) {
            Ok(uid) => Some(uid),
            Err(error) => {
                tracing::warn!(uid, %error, "failed to parse uid field");
                None
            }
        }
    })
}

#[inline]
fn get_simple_endpoint_and_token(
    endpoint: &crate::net::endpoint::Endpoint,
) -> (quilkin_types::Endpoint, quilkin_types::Token) {
    (
        quilkin_types::Endpoint::new(endpoint.address.host.clone(), endpoint.address.port),
        endpoint.metadata.known.token.clone(),
    )
}

pub struct EventProcessor {
    pub namespace: String,
    pub address_selector: Option<config::AddressSelector>,
    pub mutator: Option<crate::providers::corrosion::ServerMutator>,
    pub cluster_update_batcher: crate::net::cluster::ClusterUpdateBatcher,
    /// Keeps track of servers added during `InitApply`
    pub servers: std::collections::BTreeMap<crate::net::endpoint::Endpoint, Option<uuid::Uuid>>,
}

impl EventProcessor {
    // Returns an Endpoint metadata filter that returns true if the endpoint was generated by this
    // EventProcessor
    fn metadata_source_filter(&self) -> impl Fn(&crate::net::endpoint::EndpointMetadata) -> bool {
        let namespace: serde_json::Value = self.namespace.clone().into();
        move |metadata| {
            if let Some(md_namespace) = metadata.unknown.get("namespace") {
                *md_namespace == namespace
            } else {
                false
            }
        }
    }

    /// Processes a kubernetes game server event, applying it to update our
    /// state snapshot
    pub fn process_event(&mut self, event: Event<DeserializeGuard<GameServer>>) {
        use crate::net::cluster::EndpointSetUpdateAction::{
            RemoveByEndpoint, RemoveByName, Upsert,
        };
        match event {
            Event::Apply(result) => {
                let span = tracing::trace_span!("k8s::gameservers::apply");
                let _enter = span.enter();
                let uid = get_uid(&result);
                let Some(endpoint) = self.validate_gameserver(result) else {
                    return;
                };
                tracing::debug!(namespace=%self.namespace, endpoint=%serde_json::to_value(&endpoint).unwrap(), "Adding endpoint");
                metrics::k8s::gameservers_total_valid();

                if let Some(mutator) = self.mutator.as_ref() {
                    if let Some(uid) = uid {
                        let (ep, tok) = get_simple_endpoint_and_token(&endpoint);
                        mutator.upsert_server(uid, ep, tok);
                    } else {
                        tracing::warn!(namespace=%self.namespace, "apply event gameserverspec did not specify a valid UID");
                    }
                }

                self.cluster_update_batcher.push(Upsert(endpoint));
            }
            Event::Init => {}
            Event::InitApply(result) => {
                let span = tracing::trace_span!("k8s::gameservers::init_apply");
                let _enter = span.enter();
                let uid = get_uid(&result);
                let Some(endpoint) = self.validate_gameserver(result) else {
                    return;
                };

                tracing::trace!(namespace=%self.namespace, %endpoint.address, endpoint.metadata=serde_json::to_string(&endpoint.metadata).unwrap(), "applying server");
                metrics::k8s::gameservers_total_valid();
                self.servers.insert(endpoint, uid);
            }
            Event::InitDone => {
                let span = tracing::trace_span!("k8s::gameservers::init_done");
                let _enter = span.enter();
                tracing::debug!(namespace=%self.namespace, "received restart event from k8s");

                tracing::trace!(
                    namespace=%self.namespace,
                    num_endpoints = self.servers.len(),
                    "Restarting with endpoints"
                );

                if let Some(mutator) = self.mutator.as_ref() {
                    // If we already have servers, we need to remove them if
                    // they weren't part of the set streamed during the init
                    let new_set = self
                        .servers
                        .iter()
                        .filter_map(|(ep, uid)| {
                            let Some(uid) = uid else {
                                return None;
                            };
                            let data = get_simple_endpoint_and_token(ep);
                            Some((*uid, data))
                        })
                        .collect();

                    mutator.replace(new_set);
                }

                let servers = std::mem::take(&mut self.servers).into_keys().collect();
                self.cluster_update_batcher.partial_replace(
                    crate::net::cluster::EndpointSet::new(servers),
                    self.metadata_source_filter(),
                );
            }
            Event::Delete(result) => {
                let span = tracing::trace_span!("k8s::gameservers::delete");
                let _enter = span.enter();
                let uid = get_uid(&result);
                let server = match result.0 {
                    Ok(server) => server,
                    Err(error) => {
                        metrics::k8s::errors_total(GAMESERVER, "invalid_object").inc();
                        tracing::debug!(namespace=%self.namespace, %error, metadata=serde_json::to_string(&error.metadata).unwrap(), "couldn't decode gameserver event");
                        return;
                    }
                };

                if let Some((uid, mutator)) = uid.zip(self.mutator.as_ref()) {
                    mutator.remove_server(uid);
                }

                let endpoint = server.endpoint(self.address_selector.as_ref());
                if let Some(endpoint) = endpoint {
                    self.cluster_update_batcher.push(RemoveByEndpoint(endpoint));
                } else if let Some(name) = server.metadata.name {
                    self.cluster_update_batcher.push(RemoveByName(name));
                } else {
                    tracing::warn!(
                        namespace=%self.namespace,
                        server.metadata =
                            serde_json::to_string(&server.metadata).unwrap_or(String::new()),
                        "couldn't delete gameserver without endpoint or name"
                    );
                }
            }
        }
    }

    pub fn validate_gameserver(
        &self,
        result: DeserializeGuard<GameServer>,
    ) -> Option<crate::net::endpoint::Endpoint> {
        match result.0 {
            Ok(server) => {
                if server.is_allocated() {
                    if let Some(ep) = server.endpoint(self.address_selector.as_ref()) {
                        tracing::trace!(namespace=%self.namespace, endpoint=%ep.address, metadata=serde_json::to_string(&ep.metadata).unwrap(), "applying server");
                        metrics::k8s::gameservers_total_valid();
                        Some(ep)
                    } else {
                        tracing::warn!(
                            namespace=%self.namespace,
                            server = serde_json::to_string(&server).unwrap(),
                            "skipping invalid server"
                        );
                        metrics::k8s::gameservers_total_invalid();
                        None
                    }
                } else {
                    tracing::debug!(
                        namespace=%self.namespace,
                        server = serde_json::to_string(&server).unwrap(),
                        "skipping unallocated server"
                    );
                    metrics::k8s::gameservers_total_unallocated();
                    None
                }
            }
            Err(error) => {
                tracing::debug!(namespace=%self.namespace, error=%error.error, metadata=serde_json::to_string(&error.metadata).unwrap(), "couldn't decode gameserver event");
                metrics::k8s::errors_total(GAMESERVER, "invalid_object").inc();
                None
            }
        }
    }
}

pub fn update_endpoints_from_gameservers(
    client: kube::Client,
    namespace: impl AsRef<str>,
    mut processor: EventProcessor,
) -> impl Stream<Item = crate::Result<(), eyre::Error>> {
    async_stream::stream! {
        metrics::k8s::active(true);

        for await event in gameserver_events(client, namespace) {
            let event = match event {
                Ok(event) => event,
                Err(error) => {
                    metrics::k8s::errors_total(GAMESERVER, "watch_error").inc();
                    tracing::warn!(namespace=%processor.namespace, %error, "gameserver watch error");
                    continue;
                }
            };

            processor.process_event(track_event(GAMESERVER, event));

            yield Ok(());
        }

        metrics::k8s::active(false);
    }
}
