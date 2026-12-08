use quilkin_xds::config::Applied;
use std::net::IpAddr;

pub struct BridgeInner {
    tx: super::DbTx,
    statements: Vec<corrosion::sql::Statement>,
}

impl BridgeInner {
    fn new(config: &super::Config) -> Option<Self> {
        let tx = config.dyn_cfg.db_tx()?;

        Some(Self {
            tx,
            statements: Vec::new(),
        })
    }
}

impl Drop for BridgeInner {
    fn drop(&mut self) {
        let statements = std::mem::take(&mut self.statements);

        if !statements.is_empty() {
            let count = statements.len();

            if self.tx.tx.send(statements).is_ok() {
                tracing::debug!(count, "sent statements from bridge");
            } else {
                use std::sync::atomic;

                static OUTPUT: atomic::AtomicBool = atomic::AtomicBool::new(false);

                if OUTPUT.load(atomic::Ordering::Relaxed) {
                    return;
                }

                tracing::error!("xds bridge can no longer send updates, the receiver was closed");
                OUTPUT.store(true, atomic::Ordering::Relaxed);
            }
        } else {
            tracing::trace!("no statements to send");
        }
    }
}

pub struct Bridge<'m> {
    maps: Option<(
        super::watch::WatchGuard<'m, super::DatacenterMap>,
        super::watch::WatchGuard<'m, crate::net::ClusterMap>,
    )>,
    b: Option<BridgeInner>,
    applied: Applied,
}

impl<'m> Bridge<'m> {
    pub fn new(config: &'m super::Config) -> Self {
        Self {
            maps: config
                .dyn_cfg
                .datacenters()
                .map(|dc| dc.write())
                .zip(config.dyn_cfg.clusters().map(|c| c.write())),
            b: BridgeInner::new(config),
            applied: Applied::All,
        }
    }

    /// How much of what the bridge was given it took on.
    pub fn applied(&self) -> Applied {
        self.applied
    }

    pub fn insert_dc(&mut self, ip: IpAddr, dc: super::Datacenter) {
        let Some((wdc, wsrv)) = &self.maps else {
            return;
        };

        wdc.insert(ip, dc);

        let Some(bri) = &mut self.b else {
            return;
        };

        let peer = corrosion::ip_to_peer(ip);

        let mut sv = corrosion::SmallVec::<[_; 100]>::new();
        {
            let mut d = corrosion::db::write::Datacenter(&mut sv);
            d.insert(peer, dc.qcmp_port, dc.icao_code);
        }

        // We may have inserted clusters already from this DC, if so, insert all of them
        if let Some(locality) = wsrv.locality_for_ip(ip)
            && let Some(endpoints) = wsrv.get(&Some(locality))
        {
            let mut s = corrosion::db::write::Server::for_peer(peer, &mut sv);

            for ep in endpoints.value().endpoint_iter() {
                s.upsert(
                    &quilkin_types::Endpoint {
                        address: ep.address.host.clone(),
                        port: ep.address.port,
                    },
                    dc.icao_code,
                    &ep.metadata.known.token,
                );
            }
        }

        bri.statements.extend(sv);
    }

    pub fn remove_dc(&mut self, ip: IpAddr) {
        let Some((wdc, _wsrv)) = &self.maps else {
            return;
        };

        wdc.remove(ip);

        let Some(bri) = &mut self.b else {
            return;
        };

        let peer = corrosion::ip_to_peer(ip);

        let mut sv = corrosion::SmallVec::<[_; 2]>::new();
        {
            let mut d = corrosion::db::write::Datacenter(&mut sv);
            d.remove(peer, None);
        }

        bri.statements.extend(sv);
    }

    /// Drops an agent whose stream closed, in memory and in the database
    ///
    /// The servers it fed stay routable until the reaper collects them, giving
    /// a restarting agent time to renew them
    pub fn remove_agent(&mut self, ip: IpAddr) {
        // The janitor may have dropped the entry already; the row outlives it
        self.remove_dc(ip);

        let Some((_wdc, wsrv)) = &self.maps else {
            return;
        };

        wsrv.remove_contributor(Some(ip));
    }

    pub fn remove_locality(
        &mut self,
        ip: Option<IpAddr>,
        locality: &Option<quilkin_xds::locality::Locality>,
    ) {
        let Some((_wdc, wsrv)) = &self.maps else {
            return;
        };

        let Some(es) = wsrv.remove_locality(ip, locality) else {
            return;
        };

        let Some((bri, ip)) = self.b.as_mut().zip(ip) else {
            return;
        };

        let peer = corrosion::ip_to_peer(ip);

        let mut statements = corrosion::SmallVec::<[_; 100]>::new();
        {
            let mut stx = corrosion::db::write::Server::for_peer(peer, &mut statements);

            for rm_srv in es.into_endpoints() {
                stx.remove_deferred(&rm_srv);
            }
        }

        bri.statements.extend(statements);
    }

    pub fn apply_changes(
        &mut self,
        ip: Option<IpAddr>,
        locality: Option<quilkin_xds::locality::Locality>,
        icao: Option<quilkin_types::IcaoCode>,
        es: crate::config::cluster::EndpointSet,
    ) {
        let Some((_wdc, wsrv)) = &self.maps else {
            return;
        };

        let mut rm = Vec::new();
        let mut up = Vec::new();

        if let Err(error) = wsrv.apply(ip, locality, es, &mut rm, &mut up) {
            // Held back rather than rejected: the sender can't do anything about
            // it, and will be asked for these endpoints again once it can be
            tracing::warn!(%error, "held back an endpoint update");
            self.applied = Applied::Partial;
            return;
        }

        let Some((bri, peer)) = self.b.as_mut().zip(ip.map(corrosion::ip_to_peer)) else {
            return;
        };

        if icao.is_none() {
            tracing::debug!(%peer, "applying endpoints for an unknown datacenter");
        }

        let mut statements = corrosion::SmallVec::<[_; 100]>::new();
        {
            let mut stx = corrosion::db::write::Server::for_peer(peer, &mut statements);

            for rm_srv in rm {
                stx.remove_deferred(&rm_srv);
            }

            for (ep, tok) in up {
                stx.upsert(&ep, icao, &tok);
            }
        }

        bri.statements.extend(statements);
    }
}
