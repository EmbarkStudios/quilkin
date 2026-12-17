//! Contains the [`BroadcastingTransactor`] used to process database mutations
//! and send events to subscribers whose queries match the applied mutations

use crate::{
    Clock, Peer,
    api::Statement,
    db::{self, SplitPoolReadExt, write::HeapStatement},
    persistent::proto::{ExecResponse, ExecResult, v1 as p},
};
use corro_types::{
    actor::ActorId,
    agent::{Booked, BookedVersions, Bookie, ChangeError, SplitPool},
    base::{CrsqlDbVersion, CrsqlSeq},
    broadcast, change,
    pubsub::SubsManager,
    updates::{UpdatesManager, match_changes},
};
use quilkin_types::IcaoCode;
use rusqlite::Transaction;
use sqlite_pool::InterruptibleTransaction;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

pub type BroadcastTx = tokio::sync::mpsc::Sender<broadcast::BroadcastInput>;

/// Default for [`BroadcastingTransactor::with_full_purge_count`].
pub const DEFAULT_FULL_PURGE_COUNT: usize = 100;

const MAX_WRITE_BATCH: usize = 64;

type RawStatements = (*mut Statement<'static>, usize, usize);

struct PendingWrite {
    /// The bump allocator from which all of the memory in this batch has been allocated
    alloc: bumpalo::Bump,
    statements: RawStatements,
    start: Instant,
    response_tx: oneshot::Sender<ExecResponse>,
}

// SAFETY: Only used internally, we use a pointer to cheat lifetimes, and the pointer points to memory kept alive in ourselves
unsafe impl Send for PendingWrite {}
// SAFETY: Only used internally, the bump allocator that all the statements are allocated from is not itself Sync
unsafe impl Sync for PendingWrite {}

impl PendingWrite {
    #[inline]
    fn statements(&self) -> Vec<Statement<'_>, &bumpalo::Bump> {
        // SAFETY: The pointer is allocated from the bump allocator we own
        unsafe {
            Vec::from_raw_parts_in(
                self.statements.0,
                self.statements.1,
                self.statements.2,
                &self.alloc,
            )
        }
    }
}

/// Defers to [`db::is_disk_full`], which knows the shapes a full database
/// arrives in; the raw error code is only one of them.
fn is_disk_full_change_error(err: &ChangeError) -> bool {
    matches!(err, ChangeError::Rusqlite { source, .. } if db::is_disk_full(source))
}

fn rusqlite_err(source: rusqlite::Error, actor_id: ActorId) -> ChangeError {
    ChangeError::Rusqlite {
        source,
        actor_id: Some(actor_id),
        version: None,
    }
}

/// Executes transactions against the DB, broadcasting committed changes to any
/// subscribers whose query matches the mutation
#[derive(Clone)]
pub struct Transactor {
    pool: SplitPool,
    bookie: Bookie,
    booked: Booked,
    subs: SubsManager,
    updates: Option<UpdatesManager>,
    tx: Option<BroadcastTx>,
    clock: Clock,
    id: ActorId,
    full_purge_count: usize,
}

/// A [`Transactor`] that coalesces concurrently queued writes into a single
/// transaction
#[derive(Clone)]
pub struct BroadcastingTransactor {
    inner: Transactor,
    write_tx: tokio::sync::mpsc::Sender<PendingWrite>,
}

impl BroadcastingTransactor {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: ActorId,
        clock: Clock,
        pool: SplitPool,
        subs: SubsManager,
        updates: Option<UpdatesManager>,
        bookie: Bookie,
        booked: Booked,
        tx: Option<BroadcastTx>,
    ) -> Self {
        let (write_tx, write_rx) = tokio::sync::mpsc::channel(256);

        let inner = Transactor {
            pool,
            bookie,
            booked,
            clock,
            subs,
            updates,
            id,
            tx,
            full_purge_count: DEFAULT_FULL_PURGE_COUNT,
        };

        // The write loop is given a `Transactor` rather than `Self` so that
        // `write_rx` closes, ending the loop, once every `Self` is dropped
        let txr = inner.clone();
        tokio::spawn(async move { write_loop(txr, write_rx).await });

        Self { inner, write_tx }
    }

    /// Sets the number of oldest `servers` rows purged on the second recovery attempt.
    pub fn with_full_purge_count(mut self, count: usize) -> Self {
        self.inner.full_purge_count = count;
        self
    }

    #[inline]
    pub fn actor_id(&self) -> ActorId {
        self.inner.actor_id()
    }

    /// See [`Transactor::with_full_recovery`]
    #[inline]
    pub async fn with_full_recovery<F, T>(
        &self,
        timeout: Option<Duration>,
        f: F,
    ) -> Result<(T, Option<CrsqlDbVersion>, Duration), ChangeError>
    where
        F: Fn(&InterruptibleTransaction<Transaction<'_>>) -> Result<T, ChangeError>,
    {
        self.inner.with_full_recovery(timeout, f).await
    }

    /// See [`Transactor::make_broadcastable_changes`]
    #[inline]
    pub async fn make_broadcastable_changes<F, T>(
        &self,
        timeout: Option<Duration>,
        f: F,
    ) -> Result<(T, Option<CrsqlDbVersion>, Duration), ChangeError>
    where
        F: FnOnce(&InterruptibleTransaction<Transaction<'_>>) -> Result<T, ChangeError>,
    {
        self.inner.make_broadcastable_changes(timeout, f).await
    }
}

impl Transactor {
    /// Executes `f` as a broadcastable write, retrying up to twice on `SQLITE_FULL`:
    ///
    /// 1. First failure: checkpoint WAL + incremental vacuum, then retry.
    /// 2. Second failure: purge the oldest `full_purge_count` server entries, then retry.
    /// 3. Third failure: return the error.
    ///
    /// `f` must be `Fn` — clone any per-attempt data inside the closure body.
    pub async fn with_full_recovery<F, T>(
        &self,
        timeout: Option<Duration>,
        f: F,
    ) -> Result<(T, Option<CrsqlDbVersion>, Duration), ChangeError>
    where
        F: Fn(&InterruptibleTransaction<Transaction<'_>>) -> Result<T, ChangeError>,
    {
        let strategies: [(Option<usize>, &str); 2] = [
            (None, "checkpointing WAL and running incremental vacuum"),
            (
                Some(self.full_purge_count),
                "purging oldest server entries then checkpointing",
            ),
        ];

        for (purge_count, description) in strategies {
            let result = self.make_broadcastable_changes(timeout, &f).await;
            let Err(ref e) = result else {
                return result;
            };
            if !is_disk_full_change_error(e) {
                return result;
            }
            tracing::warn!("SQLITE_FULL: {description}");
            if let Err(e) = db::recover_space(&self.pool, purge_count).await {
                // non-fatal: space may have been freed by concurrent ops
                tracing::error!(%e, "space recovery failed");
            }
        }

        self.make_broadcastable_changes(timeout, &f).await
    }

    #[inline]
    pub fn actor_id(&self) -> ActorId {
        self.id
    }

    pub async fn make_broadcastable_changes<F, T>(
        &self,
        timeout: Option<Duration>,
        f: F,
    ) -> Result<(T, Option<CrsqlDbVersion>, Duration), ChangeError>
    where
        F: FnOnce(&InterruptibleTransaction<Transaction<'_>>) -> Result<T, ChangeError>,
    {
        let mut conn = self.pool.write_priority().await?;

        let actor_id = self.id;
        let start = Instant::now();
        let clock = self.clock.clone();
        let ts = clock.new_timestamp();

        tokio::task::block_in_place(move || {
            let bookie_write = self.bookie.write_lock_blocking();
            let mut book_writer = bookie_write.write_tx(&self.booked);

            let tx = conn
                .immediate_transaction()
                .map_err(|e| rusqlite_err(e, actor_id))?;

            let tx = InterruptibleTransaction::new(tx, timeout);

            tx.prepare_cached("SELECT crsql_set_ts(?)")
                .and_then(|mut s| {
                    s.query_row([&ts], |row| {
                        row.get_ref(0)?;
                        Ok(())
                    })
                })
                .map_err(|e| rusqlite_err(e, actor_id))?;

            let ret = f(&tx)?;

            let insert_info = insert_local_changes(actor_id, &clock.0, &tx, &mut book_writer)?;
            tx.commit().map_err(|source| ChangeError::Rusqlite {
                source,
                actor_id: Some(actor_id),
                version: insert_info.as_ref().map(|i| i.db_version),
            })?;

            let elapsed = start.elapsed();

            match insert_info {
                None => Ok((ret, None, elapsed)),
                Some(change::InsertChangesInfo {
                    db_version,
                    last_seq,
                    ts,
                }) => {
                    tracing::debug!(%db_version, ?last_seq, "committed tx");

                    book_writer.commit();

                    let pool = self.pool.clone();
                    let subs = self.subs.clone();
                    let updates = self.updates.clone();
                    let tx = self.tx.clone();

                    spawn::spawn_counted(async move {
                        if let Err(error) = broadcast_changes(
                            &pool,
                            actor_id,
                            &subs,
                            updates.as_ref(),
                            tx,
                            db_version,
                            last_seq,
                            ts,
                        )
                        .await
                        {
                            tracing::error!(%error, "failed to broadcast changes");
                        }
                    });

                    Ok::<_, ChangeError>((ret, Some(db_version), elapsed))
                }
            }
        })
    }
}

impl BroadcastingTransactor {
    async fn commit_datacenter<const N: usize>(
        &self,
        peer: Peer,
        dc: [HeapStatement; N],
        ok_msg: &'static str,
        err_msg: &'static str,
    ) {
        let id = self.actor_id();
        let res = self
            .with_full_recovery(None, move |tx| {
                for statement in &dc {
                    let mut prepped = tx
                        .prepare_cached(statement)
                        .map_err(|e| rusqlite_err(e, id))?;
                    prepped.execute([]).map_err(|e| rusqlite_err(e, id))?;
                }

                Ok(())
            })
            .await;
        match res {
            Ok((_, _, elapsed)) => tracing::debug!(%peer, ?elapsed, "{ok_msg}"),
            Err(error) => tracing::error!(%peer, %error, "{err_msg}"),
        }
    }
}

#[async_trait::async_trait]
impl super::server::DbMutator for BroadcastingTransactor {
    async fn joined(
        &self,
        peer: Peer,
        icao: IcaoCode,
        qcmp_port: u16,
        capabilities: quilkin_types::Capabilities,
    ) {
        self.commit_datacenter(
            peer,
            [db::write::Node::upsert(peer, qcmp_port, icao, capabilities)],
            "node joined",
            "failed to insert node",
        )
        .await;
    }

    async fn connected(&self, peer: Peer, icao: IcaoCode, qcmp_port: u16) {
        self.commit_datacenter(
            peer,
            [db::write::Datacenter::insert(peer, qcmp_port, icao)],
            "peer added",
            "failed to insert dc",
        )
        .await;
    }

    async fn submit(
        &self,
        peer: Peer,
        statements: &[p::ServerChange],
    ) -> oneshot::Receiver<ExecResponse> {
        let start = Instant::now();
        let (response_tx, response_rx) = oneshot::channel();

        let Ok(permit) = self.write_tx.reserve().await else {
            tracing::error!(%peer, "write coalescer channel closed");
            drop(response_tx.send(ExecResponse {
                results: vec![ExecResult::Error {
                    error: "write coalescer unavailable".into(),
                }],
                time: start.elapsed().as_secs_f64(),
                version: None,
                actor_id: Some(self.actor_id().to_string()),
            }));

            return response_rx;
        };

        let alloc = bumpalo::Bump::new();
        let mut bm = db::write::BulkMutation::new(&alloc);

        for s in statements {
            match s {
                p::ServerChange::Upsert(i) => {
                    let mut srv = bm.server_for_peer(peer);
                    for i in i {
                        srv.upsert(&i.endpoint, i.icao, &i.token);
                    }
                }
                p::ServerChange::Remove(r) => {
                    let mut srv = bm.server_for_peer(peer);
                    for r in r {
                        srv.remove_immediate(r);
                    }
                }
                p::ServerChange::Update(u) => {
                    let mut srv = bm.server_for_peer(peer);
                    for u in u {
                        srv.update(&u.endpoint, u.icao, u.token.as_ref());
                    }
                }
                p::ServerChange::UpdateMutator(mu) => {
                    let mut dc = bm.datacenter();
                    dc.update(peer, mu.qcmp_port, mu.icao);
                }
            }
        }

        let decon = bm.take().into_raw_parts_with_allocator();
        let statements = (decon.0.cast(), decon.1, decon.2);

        permit.send(PendingWrite {
            alloc,
            statements,
            start,
            response_tx,
        });

        response_rx
    }

    async fn disconnected(&self, peer: Peer) {
        self.commit_datacenter(
            peer,
            db::write::Datacenter::remove(peer, None),
            "peer removed",
            "failed to remove dc",
        )
        .await;
    }

    async fn left(&self, peer: Peer) {
        self.commit_datacenter(
            peer,
            [db::write::Node::remove(peer)],
            "node left",
            "failed to remove node",
        )
        .await;
    }
}

pub fn insert_local_changes(
    actor_id: ActorId,
    clock: &uhlc::HLC,
    tx: &rusqlite::Connection,
    book_writer: &mut BookedVersions,
) -> Result<Option<change::InsertChangesInfo>, ChangeError> {
    let db_version: CrsqlDbVersion = tx
        .prepare_cached("SELECT crsql_peek_next_db_version()")
        .and_then(|mut s| s.query_row((), |row| row.get(0)))
        .map_err(|e| rusqlite_err(e, actor_id))?;

    let version_info: (Option<CrsqlSeq>, Option<broadcast::Timestamp>) = tx
        .prepare_cached(
            "SELECT MAX(seq), MAX(ts) FROM crsql_changes WHERE site_id = ? AND db_version = ?;",
        )
        .and_then(|mut s| s.query_row((actor_id, db_version), |row| Ok((row.get(0)?, row.get(1)?))))
        .map_err(|e| rusqlite_err(e, actor_id))?;

    match version_info {
        (None, None) => Ok(None),
        (None, Some(ts)) => {
            tracing::warn!(%db_version, ?ts, "found db_version without seq");
            Ok(None)
        }
        (Some(last_seq), ts) => {
            let ts = ts.unwrap_or_else(|| {
                tracing::warn!(%db_version, ?ts, "found db_version without seq");
                broadcast::Timestamp::from(clock.new_timestamp())
            });

            tracing::debug!(%db_version, %last_seq, ?ts, "found db_version");

            let db_versions = db_version..=db_version;

            book_writer
                .insert_db(tx, [db_versions].into())
                .map_err(|e| ChangeError::Rusqlite {
                    source: e,
                    actor_id: Some(actor_id),
                    version: Some(db_version),
                })?;

            Ok(Some(change::InsertChangesInfo {
                db_version,
                last_seq,
                ts,
            }))
        }
    }
}

/// Executes a request's statements inside a savepoint so that a failed request
/// rolls back atomically without aborting the rest of the batch
///
/// `SQLITE_FULL` aborts the whole batch so that [`Transactor::with_full_recovery`]
/// can free space and retry it
fn exec_request(
    tx: &InterruptibleTransaction<Transaction<'_>>,
    req: &PendingWrite,
    actor_id: ActorId,
) -> Result<Vec<ExecResult>, ChangeError> {
    let statements = req.statements();
    let mut results = Vec::with_capacity(statements.len());

    tx.execute_batch("SAVEPOINT request")
        .map_err(|e| rusqlite_err(e, actor_id))?;

    for stmt in &statements {
        match db::write::exec_single_interruptible(tx, stmt) {
            Ok(rows_affected) => {
                results.push(ExecResult::Execute {
                    rows_affected,
                    time: req.start.elapsed().as_secs_f64(),
                });
            }
            Err(e) if db::is_disk_full(&e) => return Err(rusqlite_err(e, actor_id)),
            Err(e) => {
                tx.execute_batch("ROLLBACK TO request; RELEASE request")
                    .map_err(|e| rusqlite_err(e, actor_id))?;
                results.clear();
                results.push(ExecResult::Error {
                    error: e.to_string(),
                });
                return Ok(results);
            }
        }
    }

    tx.execute_batch("RELEASE request")
        .map_err(|e| rusqlite_err(e, actor_id))?;

    Ok(results)
}

async fn write_loop(txr: Transactor, mut rx: tokio::sync::mpsc::Receiver<PendingWrite>) {
    let mut batch = Vec::with_capacity(MAX_WRITE_BATCH);

    while let Some(first) = rx.recv().await {
        // coalesce: drain any concurrently queued writes into the same transaction
        batch.push(first);

        while batch.len() < MAX_WRITE_BATCH
            && let Ok(pw) = rx.try_recv()
        {
            batch.push(pw);
        }

        let id = txr.actor_id();

        let result = txr
            .with_full_recovery(None, |tx| {
                batch
                    .iter()
                    .map(|req| exec_request(tx, req, id))
                    .collect::<Result<Vec<_>, _>>()
            })
            .await;

        match result {
            Ok((all_results, db_version, elapsed)) => {
                let version = db_version.map(u64::from);
                tracing::debug!(
                    batch_size = batch.len(),
                    ?elapsed,
                    "committed coalesced write batch"
                );
                for (req, req_results) in batch.drain(..).zip(all_results) {
                    drop(req.response_tx.send(ExecResponse {
                        results: req_results,
                        time: req.start.elapsed().as_secs_f64(),
                        version,
                        actor_id: Some(id.to_string()),
                    }));
                }
            }
            Err(e) => {
                tracing::error!(%e, batch_size = batch.len(), "write batch failed");
                for req in batch.drain(..) {
                    drop(req.response_tx.send(ExecResponse {
                        results: vec![ExecResult::Error {
                            error: e.to_string(),
                        }],
                        time: req.start.elapsed().as_secs_f64(),
                        version: None,
                        actor_id: Some(id.to_string()),
                    }));
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn broadcast_changes(
    pool: &SplitPool,
    actor_id: ActorId,
    subs: &SubsManager,
    updates: Option<&UpdatesManager>,
    tx: Option<BroadcastTx>,
    db_version: CrsqlDbVersion,
    last_seq: CrsqlSeq,
    ts: broadcast::Timestamp,
) -> Result<(), broadcast::BroadcastError> {
    let conn = pool.read_readonly().await?;

    tokio::task::block_in_place(|| {
        let mut prepped = conn.prepare_cached(
            r#"
                SELECT "table", pk, cid, val, col_version, db_version, seq, site_id, cl
                    FROM crsql_changes
                    WHERE db_version = ?
                    AND site_id = crsql_site_id()
                    ORDER BY seq ASC
            "#,
        )?;
        let rows = prepped.query_map([db_version], change::row_to_change)?;
        let chunked =
            change::ChunkedChanges::new(rows, CrsqlSeq(0), last_seq, change::MAX_CHANGES_BYTE_SIZE);

        for changes_seqs in chunked {
            match changes_seqs {
                Ok((changes, seqs)) => {
                    tracing::debug!(num_changes = changes.len(), ?seqs, "broadcasting changes");

                    let changeset = corro_types::broadcast::Changeset::FullV2 {
                        actor_id,
                        version: db_version,
                        changes,
                        seqs,
                        last_seq,
                        ts,
                    };
                    match_changes(subs, &changeset, db_version);
                    if let Some(updates) = updates {
                        match_changes(updates, &changeset, db_version);
                    }

                    if let Some(tx) = tx.clone() {
                        tokio::spawn(async move {
                            if tx
                                .send(broadcast::BroadcastInput::AddBroadcast(
                                    broadcast::BroadcastV1::Change(broadcast::ChangeV1 {
                                        actor_id,
                                        changeset,
                                    }),
                                ))
                                .await
                                .is_err()
                            {
                                tracing::error!("could not send change message for broadcast");
                            }
                        });
                    }
                }
                Err(error) => {
                    tracing::error!(
                        %db_version, %error, "could not process crsql change"
                    );
                    break;
                }
            }
        }
        Ok::<_, rusqlite::Error>(())
    })?;

    Ok(())
}
