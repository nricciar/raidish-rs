//! etcd's multi-version keyspace over a B+tree dataset (the layout is in
//! the module docs, `crate::etcd`): ranges at any revision since the last
//! compaction, puts, deletes, transactions, compaction, leases, and the
//! event log watchers read.

use super::pb::etcdserverpb as pb;
use super::pb::mvccpb;
use crate::btree::Txn;
use crate::dataset::{Dataset, DatasetFormat};
use crate::disk::PoolDevice;
use crate::fs::{FileSystem, FileSystemError};
use crate::service_tree::enc_bin as enc;
use crate::service_tree::spawn_while_alive;
use parking_lot::Mutex;
use pb::compare::{CompareResult, CompareTarget, TargetUnion};
use pb::range_request::{SortOrder, SortTarget};
use pb::request_op::Request;
use pb::response_op::Response;
use raidish_core::role::Mutable;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::ops::Bound;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

/// The revision of an empty keyspace (etcd's: the first change is 2).
const FIRST_REV: i64 = 1;
/// Most operations in one transaction (etcd's default `--max-txn-ops`).
pub const MAX_TXN_OPS: usize = 128;
/// The largest request (etcd's default `--max-request-bytes`).
pub const MAX_REQUEST_BYTES: usize = 3 * 512 * 1024;
/// The shortest lease (etcd's, with its default election timeout).
pub const MIN_LEASE_TTL: i64 = 2;
/// The longest lease.
pub const MAX_LEASE_TTL: i64 = 9_000_000_000;
/// Entries read from the tree at a time when scanning.
const SCAN_CHUNK: usize = 1024;
/// Deletes per transaction while compacting.
const COMPACT_BATCH: usize = 512;

/// What a request can fail with: etcd's errors (clients match on their
/// codes and messages), or the pool's.
#[derive(Debug)]
pub enum EtcdError {
    Compacted,
    FutureRev,
    LeaseNotFound,
    LeaseExists,
    TtlTooLarge,
    DuplicateKey,
    EmptyKey,
    KeyNotFound,
    ValueProvided,
    LeaseProvided,
    TooManyOps,
    /// A key longer than the tree takes.
    KeyTooLong(usize),
    /// This node doesn't serve the dataset (any more).
    NotServing,
    Fs(FileSystemError),
}

impl From<FileSystemError> for EtcdError {
    fn from(e: FileSystemError) -> Self {
        EtcdError::Fs(e)
    }
}

impl std::fmt::Display for EtcdError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let m = match self {
            EtcdError::Compacted => "etcdserver: mvcc: required revision has been compacted",
            EtcdError::FutureRev => "etcdserver: mvcc: required revision is a future revision",
            EtcdError::LeaseNotFound => "etcdserver: requested lease not found",
            EtcdError::LeaseExists => "etcdserver: lease already exists",
            EtcdError::TtlTooLarge => "etcdserver: too large lease TTL",
            EtcdError::DuplicateKey => "etcdserver: duplicate key given in txn request",
            EtcdError::EmptyKey => "etcdserver: key is not provided",
            EtcdError::KeyNotFound => "etcdserver: key not found",
            EtcdError::ValueProvided => "etcdserver: value is provided",
            EtcdError::LeaseProvided => "etcdserver: lease is provided",
            EtcdError::TooManyOps => "etcdserver: too many operations in txn request",
            EtcdError::KeyTooLong(n) => {
                return write!(f, "etcdserver: key is too long (at most {} bytes)", n);
            }
            EtcdError::NotServing => "etcdserver: no leader",
            EtcdError::Fs(e) => return write!(f, "etcdserver: {}", e),
        };
        f.write_str(m)
    }
}

impl std::error::Error for EtcdError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            EtcdError::Fs(e) => Some(e),
            _ => None,
        }
    }
}

impl EtcdError {
    /// As etcd answers it over gRPC.
    pub fn status(&self) -> tonic::Status {
        use tonic::Code;
        let code = match self {
            EtcdError::Compacted | EtcdError::FutureRev | EtcdError::TtlTooLarge => {
                Code::OutOfRange
            }
            EtcdError::LeaseNotFound => Code::NotFound,
            EtcdError::LeaseExists => Code::FailedPrecondition,
            EtcdError::DuplicateKey
            | EtcdError::EmptyKey
            | EtcdError::KeyNotFound
            | EtcdError::ValueProvided
            | EtcdError::LeaseProvided
            | EtcdError::TooManyOps
            | EtcdError::KeyTooLong(_) => Code::InvalidArgument,
            EtcdError::NotServing => Code::Unavailable,
            EtcdError::Fs(e) => {
                use crate::types::ErrorKind as K;
                match e.kind() {
                    K::Invalid | K::NotDir | K::NotFile => Code::InvalidArgument,
                    K::NotFound => Code::NotFound,
                    K::Exists => Code::AlreadyExists,
                    K::NotEmpty => Code::FailedPrecondition,
                    K::NoSpace => Code::ResourceExhausted,
                    K::Forbidden => Code::PermissionDenied,
                    K::Internal => Code::Internal,
                    // Its lease is someone else's, or no committer: retry.
                    K::Conflict | K::Unavailable => Code::Unavailable,
                }
            }
        };
        tonic::Status::new(code, self.to_string())
    }
}

pub type Result<T> = std::result::Result<T, EtcdError>;

mod layout;
mod read;
mod writer;

pub use layout::*;
pub(crate) use read::*;
use writer::*;

// ---- the store --------------------------------------------------------

/// One etcd keyspace, served from this node.
pub struct EtcdStore<D: PoolDevice, R: Mutable> {
    fs: Arc<FileSystem<D, R>>,
    pub name: crate::types::DatasetName,
    pub cluster_id: u64,
    pub member_id: u64,
    /// The `ds/<name>` lease's epoch: the "raft term" clients see.
    pub term: u64,
    applied: Mutex<Mark>,
    durable: watch::Sender<Mark>,
    /// Live leases: their TTL and deadline. Not stored: a new server
    /// starts every lease afresh (as etcd does on a leader change).
    leases: Mutex<HashMap<i64, (i64, Instant)>>,
    /// The revision compacted up to so far.
    compacted: watch::Sender<i64>,
    compactor: Arc<tokio::sync::Notify>,
    stopped: watch::Sender<bool>,
}

impl<D: PoolDevice + 'static, R: Mutable> crate::service_tree::Served for EtcdStore<D, R> {
    fn is_stopped(&self) -> bool {
        *self.stopped.borrow()
    }
}

/// A request's view of the header fields.
fn header_of<D: PoolDevice, R: Mutable>(
    s: &EtcdStore<D, R>,
    rev: i64,
) -> Option<pb::ResponseHeader> {
    Some(pb::ResponseHeader {
        cluster_id: s.cluster_id,
        member_id: s.member_id,
        revision: rev,
        raft_term: s.term,
    })
}

impl<D: PoolDevice + 'static, R: Mutable> EtcdStore<D, R> {
    /// Serve etcd dataset `name` of `fs` (opened as its writer, or as the
    /// committer in tests). Leases start afresh.
    pub async fn open(
        fs: Arc<FileSystem<D, R>>,
        name: &crate::types::DatasetName,
        member_id: u64,
        term: u64,
    ) -> Result<Arc<Self>> {
        let entry = fs.dataset_entry(name).await?;
        if entry.format != DatasetFormat::Etcd {
            return Err(FileSystemError::InvalidArgument(format!(
                "'{}' is a {} dataset, not etcd",
                name,
                entry.format.name()
            ))
            .into());
        }
        let ds = fs.open_btree(name, DatasetFormat::Etcd).await?;
        let (meta, leases) = {
            let _r = ds.ops.read().await;
            let t = Txn::begin(&fs, &ds.obj).await?;
            let meta = read_meta(&t).await?;
            let mut leases = HashMap::new();
            let now = Instant::now();
            for (k, v) in scan(&t, b"L".to_vec(), b"M".to_vec()).await? {
                let l: LeaseRec = dec(&v, "lease")?;
                leases.insert(rd_be(&k[1..]), (l.ttl, now + secs(l.ttl)));
            }
            (meta, leases)
        };
        let mark = Mark {
            writes: 0,
            rev: meta.rev,
        };
        let s = Arc::new(EtcdStore {
            fs,
            name: name.clone(),
            cluster_id: entry.guid,
            member_id,
            term,
            applied: Mutex::new(mark),
            durable: watch::Sender::new(mark),
            leases: Mutex::new(leases),
            compacted: watch::Sender::new(if meta.compacting.is_some() {
                0
            } else {
                meta.compact
            }),
            compactor: Arc::new(tokio::sync::Notify::new()),
            stopped: watch::Sender::new(false),
        });
        // Background work, for as long as the store is served.
        let wake = Some(s.compactor.clone());
        spawn_while_alive(&s, Duration::from_secs(5), wake, |s| async move {
            if let Err(e) = s.compact_some().await {
                tracing::warn!("etcd '{}': compacting: {}", s.name, e);
            }
        });
        spawn_while_alive(&s, Duration::from_millis(500), None, |s| async move {
            if let Err(e) = s.expire_leases().await {
                tracing::warn!("etcd '{}': expiring leases: {}", s.name, e);
            }
        });
        Ok(s)
    }

    /// Stop serving: requests fail from now on, watches end.
    pub fn stop(&self) {
        self.stopped.send_replace(true);
        self.durable.send_modify(|_| {});
        // A permit, not a wake-up: its loop may be mid-pass, not waiting.
        self.compactor.notify_one();
    }

    pub fn is_stopped(&self) -> bool {
        *self.stopped.borrow()
    }

    /// Set once the store stops.
    pub fn stopped(&self) -> watch::Receiver<bool> {
        self.stopped.subscribe()
    }

    /// The durable revision, as it moves.
    pub fn durable_rev(&self) -> watch::Receiver<i64> {
        // A receiver of revisions: map the mark's channel.
        let (tx, rx) = watch::channel(self.durable.borrow().rev);
        let mut marks = self.durable.subscribe();
        let mut stopped = self.stopped.subscribe();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    r = marks.changed() => if r.is_err() { return },
                    _ = tx.closed() => return,
                    _ = stopped.changed() => return,
                }
                let rev = marks.borrow_and_update().rev;
                if tx.send(rev).is_err() {
                    return;
                }
            }
        });
        rx
    }

    pub fn header(&self, rev: i64) -> Option<pb::ResponseHeader> {
        header_of(self, rev)
    }

    async fn ds(&self) -> Result<Arc<Dataset>> {
        if self.is_stopped() {
            return Err(EtcdError::NotServing);
        }
        Ok(self.fs.open_btree(&self.name, DatasetFormat::Etcd).await?)
    }

    /// Make every applied write durable (an intent log flush) and confirm
    /// this node's lease is still provably fresh (H-11).
    async fn settle(&self) -> Result<()> {
        let target = *self.applied.lock();
        if self.durable.borrow().writes >= target.writes {
            self.fs.check_lease_fresh(&self.name)?;
            return Ok(());
        }
        // In a task of its own: a client that gives up (its gRPC deadline
        // drops this request's future) doesn't cut the flush short; the
        // next request finds it done or waits on it.
        crate::service_tree::flush_spawned(&self.fs, &self.name).await?;
        self.durable.send_if_modified(|d| {
            if d.writes < target.writes {
                *d = target;
                true
            } else {
                false
            }
        });
        Ok(())
    }

    /// Wait for reads to see only durable writes, and confirm the lease is
    /// fresh. Called with the dataset's operations read-locked (no write is
    /// applied meanwhile).
    async fn read_barrier(&self) -> Result<()> {
        let applied = *self.applied.lock();
        if self.durable.borrow().writes < applied.writes {
            self.settle().await?;
        } else {
            self.fs.check_lease_fresh(&self.name)?;
        }
        Ok(())
    }

    /// Run a write: apply it (one tree transaction), make it durable.
    async fn write<T, F>(&self, f: F) -> Result<T>
    where
        F: for<'a, 'b> FnOnce(
            &'a mut Writer<'b, D, R>,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<T>> + Send + 'a>,
        >,
        T: Send,
    {
        let ds = self.ds().await?;
        let (out, changed) = {
            let _w = ds.ops.write().await;
            let t = Txn::begin(&self.fs, &ds.obj).await?;
            let meta = read_meta(&t).await?;
            let mut w = Writer {
                max_key: t.max_key(),
                t,
                meta: meta.clone(),
                sub: 0,
                start_meta: meta,
                leases_added: Vec::new(),
                leases_removed: Vec::new(),
            };
            let out = f(&mut w).await?;
            let (changed, rev, added, removed) = w.finish().await?;
            if changed {
                let mut a = self.applied.lock();
                a.writes += 1;
                a.rev = rev;
            }
            let mut l = self.leases.lock();
            let now = Instant::now();
            for (id, ttl) in added {
                l.insert(id, (ttl, now + secs(ttl)));
            }
            for id in removed {
                l.remove(&id);
            }
            (out, changed)
        };
        // Durable before it's answered (and so is anything it read). Applied
        // but not confirmed durable, its outcome is unknown, not failed
        // (`outcome_unknown`): it stays applied, as a replay would have it.
        match self.settle().await {
            Ok(()) => Ok(out),
            Err(EtcdError::Fs(e)) if changed => Err(crate::service_tree::outcome_unknown(e).into()),
            Err(e) => Err(e),
        }
    }

    /// Run a read at the durable state.
    async fn read<T, F>(&self, f: F) -> Result<T>
    where
        F: for<'a> FnOnce(
            &'a Txn<'a, D, R>,
            &'a Meta,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<T>> + Send + 'a>,
        >,
    {
        let ds = self.ds().await?;
        // Flushed before the operations lock too, so writers aren't held off
        // for a whole intent-log flush (H-11 / I-30); under the lock it's then
        // a no-op, unless a write was applied in between.
        self.read_barrier().await?;
        let _r = ds.ops.read().await;
        self.read_barrier().await?;
        let t = Txn::begin(&self.fs, &ds.obj).await?;
        let meta = read_meta(&t).await?;
        let out = f(&t, &meta).await?;
        self.fs.check_lease_fresh(&self.name)?;
        Ok(out)
    }

    // ---- KV -----------------------------------------------------------

    pub async fn range(&self, r: pb::RangeRequest) -> Result<pb::RangeResponse> {
        if r.key.is_empty() {
            return Err(EtcdError::EmptyKey);
        }
        let (mut resp, rev) = self
            .read(|t, meta| {
                Box::pin(async move { range(t, meta, meta.rev, &r).await.map(|x| (x, meta.rev)) })
            })
            .await?;
        resp.header = self.header(rev);
        Ok(resp)
    }

    pub async fn put(&self, r: pb::PutRequest) -> Result<pb::PutResponse> {
        check_put(&r)?;
        let (mut resp, rev) = self
            .write(|w| {
                Box::pin(async move {
                    let p = w.put(&r).await?;
                    Ok((p, w.cur_rev()))
                })
            })
            .await?;
        resp.header = self.header(rev);
        Ok(resp)
    }

    pub async fn delete_range(&self, r: pb::DeleteRangeRequest) -> Result<pb::DeleteRangeResponse> {
        if r.key.is_empty() {
            return Err(EtcdError::EmptyKey);
        }
        let (mut resp, rev) = self
            .write(|w| {
                Box::pin(async move {
                    let d = w.delete_range(&r).await?;
                    Ok((d, w.cur_rev()))
                })
            })
            .await?;
        resp.header = self.header(rev);
        Ok(resp)
    }

    pub async fn txn(&self, r: pb::TxnRequest) -> Result<pb::TxnResponse> {
        check_txn(&r)?;
        let header = self.header(0);
        let read_only = txn_is_read_only(&r);
        let (mut resp, rev) = if read_only {
            // No writes either way: a read (no flush needed).
            self.read(|t, meta| {
                Box::pin(async move {
                    let ok = compares_hold(t, &r.compare).await?;
                    let ops = if ok { &r.success } else { &r.failure };
                    let mut responses = Vec::new();
                    for op in ops {
                        if let Some(Request::RequestRange(q)) = &op.request {
                            let mut x = range(t, meta, meta.rev, q).await?;
                            x.header = header.map(|h| pb::ResponseHeader {
                                revision: meta.rev,
                                ..h
                            });
                            responses.push(pb::ResponseOp {
                                response: Some(Response::ResponseRange(x)),
                            });
                        }
                    }
                    Ok((
                        pb::TxnResponse {
                            header: None,
                            succeeded: ok,
                            responses,
                        },
                        meta.rev,
                    ))
                })
            })
            .await?
        } else {
            self.write(|w| {
                Box::pin(async move {
                    let x = w.txn(&r, &header).await?;
                    Ok((x, w.cur_rev()))
                })
            })
            .await?
        };
        resp.header = self.header(rev);
        fix_headers(&mut resp.responses, rev);
        Ok(resp)
    }

    /// Compact history below `rev`. With `physical`, return once it's done.
    pub async fn compact(&self, rev: i64, physical: bool) -> Result<pb::CompactionResponse> {
        let cur = self
            .write(|w| {
                Box::pin(async move {
                    if rev > w.meta.rev {
                        return Err(EtcdError::FutureRev);
                    }
                    if rev <= w.meta.compact {
                        return Err(EtcdError::Compacted);
                    }
                    w.meta.compact = rev;
                    w.meta.compacting = Some((rev, b"H".to_vec()));
                    Ok(w.meta.rev)
                })
            })
            .await?;
        self.compactor.notify_one();
        if physical {
            let mut done = self.compacted.subscribe();
            let mut stopped = self.stopped.subscribe();
            loop {
                if *done.borrow_and_update() >= rev {
                    break;
                }
                if *stopped.borrow_and_update() {
                    return Err(EtcdError::NotServing);
                }
                tokio::select! {
                    _ = done.changed() => {}
                    _ = stopped.changed() => {}
                }
            }
        }
        Ok(pb::CompactionResponse {
            header: self.header(cur),
        })
    }

    /// One step of the compaction in progress, if any; repeats until done.
    async fn compact_some(&self) -> Result<()> {
        loop {
            let done = self
                .write(|w| Box::pin(async move { w.compact_batch().await }))
                .await?;
            match done {
                None => return Ok(()),
                Some(Some(rev)) => {
                    self.compacted.send_replace(rev);
                    return Ok(());
                }
                Some(None) => {}
            }
            if self.is_stopped() {
                return Ok(());
            }
        }
    }

    // ---- leases -------------------------------------------------------

    pub async fn lease_grant(&self, r: pb::LeaseGrantRequest) -> Result<pb::LeaseGrantResponse> {
        if r.ttl > MAX_LEASE_TTL {
            return Err(EtcdError::TtlTooLarge);
        }
        let ttl = r.ttl.max(MIN_LEASE_TTL);
        let (id, rev) = self
            .write(|w| {
                Box::pin(async move {
                    let id = w.lease_grant(r.id, ttl).await?;
                    Ok((id, w.cur_rev()))
                })
            })
            .await?;
        Ok(pb::LeaseGrantResponse {
            header: self.header(rev),
            id,
            ttl,
            error: String::new(),
        })
    }

    pub async fn lease_revoke(&self, id: i64) -> Result<pb::LeaseRevokeResponse> {
        let rev = self
            .write(|w| {
                Box::pin(async move {
                    w.lease_revoke(id).await?;
                    Ok(w.cur_rev())
                })
            })
            .await?;
        Ok(pb::LeaseRevokeResponse {
            header: self.header(rev),
        })
    }

    /// Renew lease `id`: its TTL, 0 if there's no such lease.
    pub async fn lease_keep_alive(&self, id: i64) -> Result<pb::LeaseKeepAliveResponse> {
        if self.is_stopped() {
            return Err(EtcdError::NotServing);
        }
        // Renewing one that's just been granted must see it: wait for the
        // grant (any applied write) to be durable, as reads do.
        let ds = self.ds().await?;
        self.read_barrier().await?;
        let _r = ds.ops.read().await;
        self.read_barrier().await?;
        self.fs.check_lease_fresh(&self.name)?;
        let rev = self.durable.borrow().rev;
        let ttl = {
            let mut l = self.leases.lock();
            match l.get_mut(&id) {
                Some((ttl, deadline)) => {
                    *deadline = Instant::now() + secs(*ttl);
                    *ttl
                }
                None => 0,
            }
        };
        Ok(pb::LeaseKeepAliveResponse {
            header: self.header(rev),
            id,
            ttl,
        })
    }

    pub async fn lease_time_to_live(
        &self,
        r: pb::LeaseTimeToLiveRequest,
    ) -> Result<pb::LeaseTimeToLiveResponse> {
        let (keys, exists, rev) = self
            .read(|t, meta| {
                Box::pin(async move {
                    let exists = t.get(&l_key(r.id)).await?.is_some();
                    let mut keys = Vec::new();
                    if exists && r.keys {
                        let p = a_prefix(r.id);
                        let end = crate::kv::prefix_end(&p).unwrap();
                        for (k, _) in scan(t, p.clone(), end).await? {
                            keys.push(k[p.len()..].to_vec());
                        }
                    }
                    Ok((keys, exists, meta.rev))
                })
            })
            .await?;
        let entry = self.leases.lock().get(&r.id).copied();
        let (ttl, granted) = match (exists, entry) {
            (true, Some((granted, deadline))) => {
                let left = deadline.saturating_duration_since(Instant::now());
                (left.as_secs() as i64, granted)
            }
            _ => (-1, 0),
        };
        Ok(pb::LeaseTimeToLiveResponse {
            header: self.header(rev),
            id: r.id,
            ttl,
            granted_ttl: granted,
            keys,
        })
    }

    pub async fn lease_leases(&self) -> Result<pb::LeaseLeasesResponse> {
        let (ids, rev) = self
            .read(|t, meta| {
                Box::pin(async move {
                    let mut ids = Vec::new();
                    for (k, _) in scan(t, b"L".to_vec(), b"M".to_vec()).await? {
                        ids.push(rd_be(&k[1..]));
                    }
                    Ok((ids, meta.rev))
                })
            })
            .await?;
        Ok(pb::LeaseLeasesResponse {
            header: self.header(rev),
            leases: ids.into_iter().map(|id| pb::LeaseStatus { id }).collect(),
        })
    }

    /// Revoke every lease past its deadline.
    async fn expire_leases(&self) -> Result<()> {
        let now = Instant::now();
        let expired: Vec<i64> = self
            .leases
            .lock()
            .iter()
            .filter(|(_, (_, d))| *d <= now)
            .map(|(id, _)| *id)
            .collect();
        for id in expired {
            match self.expire_lease(id).await {
                Ok(_) | Err(EtcdError::LeaseNotFound) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// Revoke lease `id` if it is still past its deadline, judged under
    /// the write lock: a keep-alive (which renews under the read lock)
    /// between the scan and now has saved it. Whether it was revoked.
    async fn expire_lease(&self, id: i64) -> Result<bool> {
        let leases = &self.leases;
        self.write(move |w| {
            let due = leases
                .lock()
                .get(&id)
                .is_none_or(|(_, d)| *d <= Instant::now());
            Box::pin(async move {
                if !due {
                    return Ok(false);
                }
                match w.lease_revoke(id).await {
                    Ok(()) => Ok(true),
                    // Gone from the store already: forget it here too.
                    Err(EtcdError::LeaseNotFound) => {
                        w.leases_removed.push(id);
                        Ok(true)
                    }
                    Err(e) => Err(e),
                }
            })
        })
        .await
    }

    // ---- watch --------------------------------------------------------

    /// The events of revisions `from..=to` (at most about `max`; whole
    /// revisions only) on keys in `range`, and the revision read up to.
    /// Errors with `Compacted` if `from` was compacted.
    pub async fn events(
        &self,
        range: &KeyRange,
        from: i64,
        to: i64,
        prev_kv: bool,
        max: usize,
    ) -> Result<(Vec<mvccpb::Event>, i64)> {
        let range = range.clone();
        self.read(|t, meta| {
            Box::pin(async move {
                if from < meta.compact {
                    return Err(EtcdError::Compacted);
                }
                let mut out: Vec<(i64, mvccpb::Event)> = Vec::new();
                let mut lo = r_key(from, 0);
                let hi = r_key(to + 1, 0);
                let mut upto = to;
                let mut first = true;
                'scan: loop {
                    let lo_b = if first {
                        Bound::Included(lo.as_slice())
                    } else {
                        Bound::Excluded(lo.as_slice())
                    };
                    first = false;
                    let page = t
                        .range(lo_b, Bound::Excluded(hi.as_slice()), SCAN_CHUNK)
                        .await?;
                    let n = page.len();
                    let Some((last, _)) = page.last() else { break };
                    let next = last.clone();
                    for (k, v) in page {
                        let (main, sub) = (rd_be(&k[1..9]), rd_be(&k[9..17]));
                        // Enough: stop at a revision boundary.
                        if out.len() >= max && out.last().is_some_and(|(m, _)| *m < main) {
                            upto = main - 1;
                            break 'scan;
                        }
                        let c: Change = dec(&v, "event")?;
                        if !range.contains(&c.key) {
                            continue;
                        }
                        let ev = event_at(t, &c, main, sub, prev_kv).await?;
                        out.push((main, ev));
                    }
                    if n < SCAN_CHUNK {
                        break;
                    }
                    lo = next;
                }
                Ok((out.into_iter().map(|(_, e)| e).collect(), upto))
            })
        })
        .await
    }

    /// The current and compacted revisions.
    pub async fn revisions(&self) -> Result<(i64, i64)> {
        self.read(|_, meta| Box::pin(async move { Ok((meta.rev, meta.compact)) }))
            .await
    }

    /// For Maintenance.Status: (bytes allocated, bytes in use) of the tree.
    pub async fn db_size(&self) -> Result<(i64, i64)> {
        let ds = self.ds().await?;
        let _r = ds.ops.read().await;
        let t = Txn::begin(&self.fs, &ds.obj).await?;
        let b = ds.blksz as i64;
        let all = t.header.next_id as i64 * b;
        Ok((all, all - t.header.free_total as i64 * b))
    }
}
