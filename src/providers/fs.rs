/*
 * Copyright 2022 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use notify::Watcher;
use tracing::Instrument;

use crate::Config;

/// Applies the file to `config`, and again on each change.
///
/// If `resolve_pending`, a file without filters resolves a pending filter chain
/// as empty.
pub async fn watch(
    config: Arc<Config>,
    health_check: Arc<AtomicBool>,
    path: impl Into<std::path::PathBuf>,
    locality: Option<crate::net::endpoint::Locality>,
    resolve_pending: bool,
) -> crate::Result<()> {
    let path = path.into();
    let span = tracing::info_span!("config_provider", path = %path.display(), id = %config.id());
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

    async fn watch_inner(
        config: &Config,
        path: &std::path::Path,
        locality: Option<crate::net::endpoint::Locality>,
        tx: tokio::sync::mpsc::UnboundedSender<Result<notify::Event, notify::Error>>,
    ) -> crate::Result<notify::RecommendedWatcher> {
        tracing::info!("discovering configuration through filesystem");
        let mut watcher = notify::RecommendedWatcher::new(
            move |res| {
                tx.send(res).unwrap();
            },
            Default::default(),
        )
        .unwrap();

        tracing::trace!("reading file");
        let buf = tokio::fs::read(path).await?;
        tracing::info!("applying initial configuration");
        config.update_from_json(serde_yaml::from_slice(&buf)?, locality)?;
        watcher.watch(path, notify::RecursiveMode::Recursive)?;
        tracing::info!("watching file");
        Ok(watcher)
    }

    let _watcher = watch_inner(&config, &path, locality.clone(), tx)
        .instrument(span.clone())
        .await?;

    if resolve_pending && let Some(filters) = config.dyn_cfg.filters() {
        filters.resolve_pending();
    }

    health_check.store(true, Ordering::SeqCst);

    while let Some(event) = rx.recv().instrument(span.clone()).await.transpose()? {
        tracing::trace!(event = ?event.kind, "new file event");

        if !matches!(
            event.kind,
            notify::EventKind::Modify(notify::event::ModifyKind::Data(_))
        ) {
            continue;
        }

        for path in event.paths {
            // At least on macOS it's not always safe to
            // immediately read file after the change, a small
            // delay fixes that.
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            tracing::info!(path = %path.display(), "file changed, updating config");
            let buf = tokio::fs::read(path).await?;
            config.update_from_json(serde_yaml::from_slice(&buf)?, locality.clone())?;
        }
    }

    Err(eyre::eyre!("filesystem watch unexpectedly stopped"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn basic() {
        let providers = Default::default();
        let mut service = Default::default();
        let source = crate::Config::new_rc(
            Some("basic".into()),
            Default::default(),
            &providers,
            &mut service,
            tokio_util::sync::CancellationToken::new(),
        );
        let dest = crate::Config::new_rc(
            Some("basic".into()),
            Default::default(),
            &providers,
            &mut service,
            tokio_util::sync::CancellationToken::new(),
        );
        assert_eq!(source, dest);

        let tmp_dir = tempfile::tempdir().unwrap();
        let file_path = tmp_dir.keep().join("config.yaml");
        tokio::fs::write(&file_path, serde_yaml::to_string(&source).unwrap())
            .await
            .unwrap();
        let _handle = tokio::spawn(watch(
            dest.clone(),
            <_>::default(),
            file_path.clone(),
            None,
            true,
        ));
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        source.dyn_cfg.clusters().unwrap().modify(|clusters| {
            clusters.insert_default(
                [crate::net::endpoint::Endpoint::with_metadata(
                    (std::net::Ipv4Addr::LOCALHOST, 4321).into(),
                    crate::net::endpoint::Metadata {
                        token: b"1x7ijy6".into(),
                    },
                )]
                .into(),
            );
        });

        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        tokio::fs::write(&file_path, serde_yaml::to_string(&source).unwrap())
            .await
            .unwrap();

        let mut tx = dest.dyn_cfg.clusters().unwrap().watch();
        tokio::time::timeout(std::time::Duration::from_millis(1000), tx.changed())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(source, dest);
    }

    /// A file without filters resolves a pending chain, unless the chain comes
    /// from a management server.
    #[tokio::test]
    async fn file_without_filters_resolves_pending_chain() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let file_path = tmp_dir.path().join("config.yaml");
        tokio::fs::write(&file_path, "id: no-filters\n")
            .await
            .unwrap();

        for resolve_pending in [true, false] {
            let providers = crate::Providers::default().fs();
            let config = crate::Config::new_rc(
                None,
                Default::default(),
                &providers,
                &mut Default::default(),
                tokio_util::sync::CancellationToken::new(),
            );
            assert!(config.dyn_cfg.filters().unwrap().load().is_pending());

            let loaded = Arc::new(AtomicBool::new(false));
            let task = tokio::spawn(watch(
                config.clone(),
                loaded.clone(),
                file_path.clone(),
                None,
                resolve_pending,
            ));
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while !loaded.load(Ordering::SeqCst) {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("file was not loaded");
            task.abort();

            assert_eq!(
                config.dyn_cfg.filters().unwrap().load().is_pending(),
                !resolve_pending
            );
        }
    }
}
