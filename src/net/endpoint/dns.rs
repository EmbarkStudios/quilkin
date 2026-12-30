/*
 * Copyright 2026 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

use std::{
    net::IpAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use hickory_resolver::TokioResolver;
use once_cell::sync::Lazy;

const CACHE_TTL: Duration = Duration::from_secs(60);
const RETRY_BACKOFF: Duration = Duration::from_secs(5);
const REFRESH_QUEUE_CAPACITY: usize = 64;
const REFRESH_WORKERS: usize = 2;
const PRUNE_THRESHOLD: usize = 1024;

struct CacheEntry {
    ip: IpAddr,
    expires_at: Instant,
    refreshing: AtomicBool,
}

#[derive(Debug, PartialEq, Eq)]
enum CacheLookup {
    Fresh(IpAddr),
    Stale { ip: IpAddr, refresh: bool },
    Miss,
}

struct DnsCache {
    entries: dashmap::DashMap<String, CacheEntry>,
}

impl DnsCache {
    fn new() -> Self {
        Self {
            entries: dashmap::DashMap::new(),
        }
    }

    fn lookup(&self, key: &str) -> CacheLookup {
        self.lookup_at(key, Instant::now())
    }

    fn lookup_at(&self, key: &str, now: Instant) -> CacheLookup {
        let Some(entry) = self.entries.get(key) else {
            return CacheLookup::Miss;
        };

        if entry.expires_at > now {
            return CacheLookup::Fresh(entry.ip);
        }

        let refresh = entry
            .refreshing
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok();
        CacheLookup::Stale {
            ip: entry.ip,
            refresh,
        }
    }

    fn insert(&self, key: String, ip: IpAddr) {
        self.insert_at(key, ip, Instant::now());
    }

    fn insert_at(&self, key: String, ip: IpAddr, now: Instant) {
        if self.entries.len() > PRUNE_THRESHOLD {
            self.entries.retain(|_, entry| {
                entry.expires_at + CACHE_TTL > now || entry.refreshing.load(Ordering::Acquire)
            });
        }
        self.entries.insert(
            key,
            CacheEntry {
                ip,
                expires_at: now + CACHE_TTL,
                refreshing: AtomicBool::new(false),
            },
        );
    }

    fn finish_refresh(&self, key: &str, ip: Option<IpAddr>) {
        self.finish_refresh_at(key, ip, Instant::now());
    }

    fn finish_refresh_at(&self, key: &str, ip: Option<IpAddr>, now: Instant) {
        match ip {
            Some(ip) => self.insert_at(key.to_string(), ip, now),
            None => {
                if let Some(mut entry) = self.entries.get_mut(key)
                    && entry.refreshing.load(Ordering::Acquire)
                {
                    entry.expires_at = now + RETRY_BACKOFF;
                    entry.refreshing.store(false, Ordering::Release);
                }
            }
        }
    }

    fn abort_refresh(&self, key: &str) {
        if let Some(entry) = self.entries.get(key) {
            entry.refreshing.store(false, Ordering::Release);
        }
    }
}

struct RefreshGuard<'a> {
    cache: &'a DnsCache,
    key: Option<String>,
}

impl<'a> RefreshGuard<'a> {
    fn new(cache: &'a DnsCache, key: String) -> Self {
        Self {
            cache,
            key: Some(key),
        }
    }

    fn key(&self) -> &str {
        self.key.as_deref().unwrap_or_default()
    }

    fn finish(mut self, ip: Option<IpAddr>) {
        if let Some(key) = self.key.take() {
            self.cache.finish_refresh(&key, ip);
        }
    }
}

impl Drop for RefreshGuard<'_> {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            self.cache.abort_refresh(&key);
        }
    }
}

/// Fixed-TTL DNS cache with stale-while-revalidate refresh, shared by sync and
/// async paths without requiring a Tokio runtime.
static DNS_CACHE: Lazy<DnsCache> = Lazy::new(DnsCache::new);

static REFRESH_TX: Lazy<mpsc::SyncSender<(String, u16)>> = Lazy::new(|| {
    let (tx, rx) = mpsc::sync_channel::<(String, u16)>(REFRESH_QUEUE_CAPACITY);
    let rx = Arc::new(Mutex::new(rx));

    for i in 0..REFRESH_WORKERS {
        let rx = Arc::clone(&rx);
        if let Err(err) = std::thread::Builder::new()
            .name(format!("dns-refresh-{i}"))
            .spawn(move || {
                loop {
                    let job = rx.lock().unwrap_or_else(|e| e.into_inner()).recv();
                    let Ok((name, port)) = job else {
                        break;
                    };
                    let guard = RefreshGuard::new(&DNS_CACHE, name);
                    let ip = lookup_blocking(guard.key(), port).ok();
                    guard.finish(ip);
                }
            })
        {
            tracing::warn!(%err, worker = i, "failed to spawn dns-refresh thread");
        }
    }

    tx
});

fn lookup_blocking(name: &str, port: u16) -> std::io::Result<IpAddr> {
    use std::net::ToSocketAddrs as _;

    let mut first = None;
    for addr in (name, port).to_socket_addrs()? {
        let ip = addr.ip();
        if ip.is_ipv6() {
            return Ok(ip);
        }
        first.get_or_insert(ip);
    }

    first.ok_or_else(|| std::io::Error::other("no ip address found"))
}

async fn lookup_async(name: &str) -> std::io::Result<IpAddr> {
    static DNS: Lazy<TokioResolver> =
        Lazy::new(|| TokioResolver::builder_tokio().unwrap().build().unwrap());

    match DNS.lookup_ip(name).await {
        Ok(lookup) => {
            // Prefer v6 addresses
            lookup
                .iter()
                .find(|ip| ip.is_ipv6())
                .or_else(|| lookup.iter().next())
                .ok_or_else(|| {
                    // This should never be hit, hickory-resolver will return an error if there are no records
                    // for the query
                    std::io::Error::other("no ip address found")
                })
        }
        Err(err) => {
            if err.is_no_records_found() {
                Err(std::io::Error::other("no ip address found"))
            } else {
                Err(std::io::Error::other(err))
            }
        }
    }
}

fn schedule_refresh(name: String, port: u16) {
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(async move {
            let guard = RefreshGuard::new(&DNS_CACHE, name);
            let ip = lookup_async(guard.key()).await.ok();
            guard.finish(ip);
        });
    } else if let Err(err) = REFRESH_TX.try_send((name, port)) {
        let (name, _) = match err {
            mpsc::TrySendError::Full(item) | mpsc::TrySendError::Disconnected(item) => item,
        };
        DNS_CACHE.abort_refresh(&name);
    }
}

pub(super) fn resolve(name: &str, port: u16) -> std::io::Result<IpAddr> {
    match DNS_CACHE.lookup(name) {
        CacheLookup::Fresh(ip) => Ok(ip),
        CacheLookup::Stale { ip, refresh } => {
            if refresh {
                schedule_refresh(name.to_owned(), port);
            }
            Ok(ip)
        }
        CacheLookup::Miss => {
            if let Ok(handle) = tokio::runtime::Handle::try_current()
                && handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
            {
                // block_on panics on a runtime thread; block_in_place hands off
                // other tasks so the nested wait is safe.
                tokio::task::block_in_place(|| handle.block_on(resolve_async(name, port)))
            } else {
                let ip = lookup_blocking(name, port)?;
                DNS_CACHE.insert(name.to_owned(), ip);
                Ok(ip)
            }
        }
    }
}

pub(super) async fn resolve_async(name: &str, port: u16) -> std::io::Result<IpAddr> {
    match DNS_CACHE.lookup(name) {
        CacheLookup::Fresh(ip) => Ok(ip),
        CacheLookup::Stale { ip, refresh } => {
            if refresh {
                schedule_refresh(name.to_owned(), port);
            }
            Ok(ip)
        }
        CacheLookup::Miss => {
            let ip = lookup_async(name).await?;
            DNS_CACHE.insert(name.to_owned(), ip);
            Ok(ip)
        }
    }
}

#[cfg(test)]
pub(super) fn insert_cached(name: String, ip: IpAddr) {
    DNS_CACHE.insert(name, ip);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    #[test]
    fn swr_singleflight_retry_backoff_and_guard_drop() {
        let cache = DnsCache::new();
        let old_ip = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 10));
        let new_ip = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 20));
        let t0 = Instant::now();

        cache.insert_at("gameserver.example".into(), old_ip, t0);

        // Repeated reads must not extend the expiry.
        assert_eq!(
            cache.lookup_at("gameserver.example", t0 + Duration::from_secs(30)),
            CacheLookup::Fresh(old_ip)
        );
        assert_eq!(
            cache.lookup_at("gameserver.example", t0 + Duration::from_secs(59)),
            CacheLookup::Fresh(old_ip)
        );

        // At expiry, only the first caller triggers a refresh (singleflight).
        let t_exp = t0 + CACHE_TTL;
        assert_eq!(
            cache.lookup_at("gameserver.example", t_exp),
            CacheLookup::Stale {
                ip: old_ip,
                refresh: true,
            }
        );
        assert_eq!(
            cache.lookup_at("gameserver.example", t_exp),
            CacheLookup::Stale {
                ip: old_ip,
                refresh: false,
            }
        );

        // Failed refresh keeps serving the last known IP with retry backoff.
        cache.finish_refresh_at("gameserver.example", None, t_exp);
        assert_eq!(
            cache.lookup_at("gameserver.example", t_exp + Duration::from_secs(1)),
            CacheLookup::Fresh(old_ip)
        );
        let t_retry = t_exp + RETRY_BACKOFF;
        assert_eq!(
            cache.lookup_at("gameserver.example", t_retry),
            CacheLookup::Stale {
                ip: old_ip,
                refresh: true,
            }
        );

        // Successful refresh swaps to the new IP and starts a fresh TTL.
        cache.finish_refresh_at("gameserver.example", Some(new_ip), t_retry);
        assert_eq!(
            cache.lookup_at("gameserver.example", t_retry + Duration::from_secs(1)),
            CacheLookup::Fresh(new_ip)
        );

        // Dropping RefreshGuard without finishing releases the in-flight flag.
        let t_next = t_retry + CACHE_TTL;
        assert_eq!(
            cache.lookup_at("gameserver.example", t_next),
            CacheLookup::Stale {
                ip: new_ip,
                refresh: true,
            }
        );
        drop(RefreshGuard::new(&cache, "gameserver.example".into()));
        assert_eq!(
            cache.lookup_at("gameserver.example", t_next),
            CacheLookup::Stale {
                ip: new_ip,
                refresh: true,
            }
        );
    }
}
