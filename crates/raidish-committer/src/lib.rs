//! The committer: the `pool` lease holder in a multi-writer pool (see
//! `crate::writer`). It lends metaslabs to writers, applies their commits,
//! and does the pool's metadata operations (create and delete datasets,
//! change their settings, snapshots). `listen` runs one on whichever node wins the `pool`
//! lease; the others keep trying, so it fails over.
//!
//! The crate also holds the activity log (`events`) and single-object
//! leases (`object_lease`).

pub(crate) use raidish_auth::{auth, tls};
pub(crate) use raidish_cluster as cluster;
#[cfg(test)]
pub(crate) use raidish_core::test_util;
pub(crate) use raidish_core::{
    btree, dataset, disk, fs, inode, send, service_tree, snapshot, tx, vdev, volume, writer,
};
pub(crate) use raidish_types::{api_types, types};
pub(crate) use raidish_vm::vm_store;

pub mod events;
pub mod object_lease;

pub use crate::api_types::{CreateVolume, NewName, PropsSwap};
use crate::cluster::lease::{HeldLease, LeaseClient};
use crate::cluster::state::MetaslabGrant;
use crate::cluster::state::{ClusterStateView, POOL, Response};
use crate::cluster::{Cluster, LeaseOp, now_ms};
use crate::dataset::{DatasetFormat, DatasetInfo};
use crate::disk::PoolDevice;
use crate::events::{EventKind, EventLog, Held, Level, NewEvent, Observed, Subject};
use crate::fs::{FileSystem, FileSystemError};
use crate::inode::DatasetProps;
use crate::send::StreamReport;
use crate::snapshot::SnapshotInfo;
use crate::types::DatasetName;
use crate::types::ErrorKind;
use crate::types::{Epoch, Holder, HolderRole, Holding, LeaseRef, LeaseResource, Txg};
use crate::types::{MetaslabIdx, NodeId};
use crate::volume::VolumeInfo;
use crate::writer::{
    CommitError, CommitSink, Committed, DatasetCommit, FsCommit, FsCommitted, LentMetaslab,
};
use async_trait::async_trait;
pub use raidish_cluster::ClusterError;
use raidish_core::role::CommitterFs;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// Where the committer gets leases and the cluster's view from.
#[async_trait]
pub trait Authority: Send + Sync {
    async fn propose(&self, op: LeaseOp) -> Result<Response, ClusterError>;
    /// This node's applied cluster state (without its secrets).
    fn state(&self) -> ClusterStateView;
    /// The Raft leader's id.
    fn leader(&self) -> Option<crate::types::NodeId> {
        None
    }
    /// Which node serves each pool disk (by name).
    fn disk_nodes(&self) -> std::collections::BTreeMap<usize, String> {
        Default::default()
    }
}

#[async_trait]
impl Authority for Cluster {
    async fn propose(&self, op: LeaseOp) -> Result<Response, ClusterError> {
        self.lease(&op, false).await
    }
    fn state(&self) -> ClusterStateView {
        self.status().state
    }
    fn leader(&self) -> Option<crate::types::NodeId> {
        self.status().leader
    }
    fn disk_nodes(&self) -> std::collections::BTreeMap<usize, String> {
        self.members
            .disks
            .iter()
            .flat_map(|(id, disks)| disks.iter().map(move |d| (*d, id.name())))
            .collect()
    }
}

/// A cluster state machine in memory (tests).
#[cfg(any(test, feature = "testutil"))]
#[derive(Default)]
pub struct LocalAuthority(pub parking_lot::Mutex<crate::cluster::state::ClusterState>);

#[cfg(any(test, feature = "testutil"))]
#[async_trait]
impl Authority for LocalAuthority {
    async fn propose(&self, op: LeaseOp) -> Result<Response, ClusterError> {
        Ok(self.0.lock().apply(&op.stamp(now_ms())))
    }
    fn state(&self) -> ClusterStateView {
        self.0.lock().view.clone()
    }
}

/// Is `resource` held by `holder`? See `check_lease`.
fn check_held(
    state: &ClusterStateView,
    resource: &LeaseResource,
    holder: &Holding,
) -> Result<(), CommitError> {
    if state.holds(resource, holder, now_ms()) {
        return Ok(());
    }
    check_lease(state, resource, Some(&holder.owner), holder.epoch)
}

/// Is `lease` live (whoever holds it)? See `check_lease`.
fn check_live(state: &ClusterStateView, lease: &LeaseRef) -> Result<(), CommitError> {
    if state.is_live(lease, now_ms()) {
        return Ok(());
    }
    check_lease(state, &lease.resource, None, lease.epoch)
}

/// Why `resource` isn't held (by `owner`, if given) at `epoch`:
/// `Err(Refused)` if it never will be again (taken over, released),
/// `Err(Retry)` if it's not visible or has lapsed but may still be renewed.
pub fn check_lease(
    state: &ClusterStateView,
    resource: &LeaseResource,
    owner: Option<&str>,
    epoch: Epoch,
) -> Result<(), CommitError> {
    match state.leases.get(resource) {
        // Taken over since, or this very grant released / someone else's.
        Some(l)
            if l.epoch > epoch
                || (l.epoch == epoch && (l.released || owner.is_some_and(|o| o != l.owner))) =>
        {
            Err(CommitError::refused(
                ErrorKind::Conflict,
                format!("{} lease lost (epoch {})", resource, epoch),
            ))
        }
        // An older grant (whoever's, released or not): this view hasn't
        // caught up with this one yet. Or it lapsed but may be renewed.
        _ => Err(CommitError::Retry(format!("{} lease not live", resource))),
    }
}

fn reserved(name: &str) -> FileSystemError {
    FileSystemError::InvalidArgument(format!("'{}' is the pool's own", name))
}

/// A name a user may give a new dataset (`.` names are the pool's: see
/// `crate::types::DatasetName`).
fn check_not_reserved(name: &str) -> Result<(), FileSystemError> {
    crate::types::DatasetName::user(name)?;
    Ok(())
}

/// A settings change, described ("disabled, moving to node-2"); empty if
/// nothing an admin would care about changed (a node clearing a move it
/// made).
pub fn describe_props(old: &DatasetProps, new: &DatasetProps) -> String {
    let mut out = Vec::new();
    if old.enabled != new.enabled {
        out.push(if new.enabled { "enabled" } else { "disabled" }.to_string());
    }
    if new.move_to.is_some() && new.move_to != old.move_to {
        out.push(format!(
            "moving to {}",
            new.move_to.map(|n| n.to_string()).unwrap_or_default()
        ));
    }
    if old.nodes != new.nodes {
        out.push(if new.nodes.is_empty() {
            "may run on any node".to_string()
        } else {
            format!(
                "nodes {}",
                new.nodes
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        });
    }
    if old.automount != new.automount {
        out.push(match new.automount {
            Some(t) => format!("automount {}", t),
            None => "automount off".to_string(),
        });
    }
    if old.port != new.port {
        out.push(match new.port {
            Some(p) => format!("port {}", p),
            None => "no port".to_string(),
        });
    }
    out.join(", ")
}

/// `Disk 2 (node1)`, from a pool disk's path (`https://node1:7000/...`);
/// the committer reaches its own node's disks over loopback (`me`).
fn disk_label(d: usize, path: &str, me: &str) -> String {
    match path.split_once("://") {
        Some((_, rest)) => {
            let host = match rest.split([':', '/']).next().unwrap_or(rest) {
                "127.0.0.1" | "localhost" | "[" => me,
                h => h,
            };
            format!("Disk {} ({})", d, host)
        }
        None => format!("Disk {} ({})", d, me),
    }
}

pub fn dataset_resource(name: &DatasetName) -> LeaseResource {
    LeaseResource::dataset(name)
}

/// The lease held on a file while it is open for writing.
pub fn object_resource(id: crate::disk::FileId) -> LeaseResource {
    LeaseResource::Object(id)
}

/// May `c` change object `id`? With an `obj/<id>` lease: only if it's
/// held. Without one: only if no one else holds it.
fn object_lease_ok(
    state: &ClusterStateView,
    c: &FsCommit,
    id: crate::disk::FileId,
) -> Result<(), CommitError> {
    let resource = object_resource(id);
    if let Some(l) = &c.lease {
        return check_held(state, &resource, l);
    }
    match state.leases.get(&resource) {
        Some(l) if l.is_live(now_ms()) => Err(CommitError::refused(
            ErrorKind::Conflict,
            format!("object {} is open for writing ({})", id, l.holder),
        )),
        _ => Ok(()),
    }
}

/// Where an intent log's `ds/<name>` lease stands, for replaying it.
#[derive(Debug, PartialEq, Eq)]
pub enum Orphan {
    /// Held (or this view hasn't caught up with its grant yet): keep it.
    Live,
    /// Taken over or released: nothing more can be acknowledged; replay.
    Gone,
    /// Expired, but its holder could still renew it: fence it, then replay.
    Lapsed,
}

/// Whether the writer a metaslab is lent to is gone for good, so the
/// metaslab may be taken back: its lease taken over (a newer epoch),
/// released, or lapsed past the grace. As in `check_lease`, an older epoch
/// in this view (or none at all) means the view lags, not that it's gone.
pub fn writer_gone(state: &ClusterStateView, writer: &LeaseRef, now: u64) -> bool {
    match state.leases.get(&writer.resource) {
        Some(l) if l.epoch < writer.epoch => false,
        Some(l) if l.epoch > writer.epoch => true,
        Some(l) => l.released || l.expires_ms.saturating_add(RECLAIM_GRACE_MS) < now,
        // Not visible here yet: a lend this node's view hasn't caught up with.
        None => false,
    }
}

/// Volume `name` is running (its `ds/` lease held by `by`).
fn running(name: &str, by: &str) -> FileSystemError {
    FileSystemError::InvalidArgument(format!(
        "volume '{}' is running ({}); disable or stop it first",
        name, by
    ))
}

/// Like `check_lease`: an older epoch in this view means the view lags (a
/// committer on a Raft follower, or just after a failover), not that the
/// log's holder is gone.
pub fn orphan_state(
    lease: Option<&crate::cluster::state::Lease>,
    l: &crate::inode::DatasetLog,
    now: u64,
) -> Orphan {
    match lease {
        None => Orphan::Live,
        Some(lease) if lease.epoch < l.ds.epoch => Orphan::Live,
        Some(lease) if lease.epoch > l.ds.epoch => Orphan::Gone,
        Some(lease) if lease.owner != l.ds.owner || lease.released => Orphan::Gone,
        Some(lease) if lease.expires_ms.saturating_add(RECLAIM_GRACE_MS) < now => Orphan::Lapsed,
        Some(_) => Orphan::Live,
    }
}

pub struct Committer<D: PoolDevice> {
    pub fs: Arc<CommitterFs<D>>,
    auth: Arc<dyn Authority>,
    /// Its `pool` lease.
    pool: Holding,
    /// The node it runs on (for status).
    node: NodeId,
    /// Metaslab → its lend. The committer's own record is authoritative:
    /// this node's view of the cluster may not show a lend it just made yet.
    lends: parking_lot::Mutex<std::collections::HashMap<MetaslabIdx, Lend>>,
    /// Per metaslab, the epoch of the newest grant (lend or return) the
    /// cluster answered this committer with: what its next `Lend` or
    /// `Return` of it names (see `LeaseOp::Lend`). This node's applied
    /// state may lag its own ops; epochs only grow, so the newer one wins.
    grants: parking_lot::Mutex<std::collections::HashMap<MetaslabIdx, Epoch>>,
    /// Per metaslab (by index), held across each of its transitions (lend,
    /// settle, give back, reclaim): each reads `lends`, asks the cluster,
    /// then writes `grants`, `lends` and the pool's `lent`, and two at once
    /// on one metaslab interleave those steps. Two returns both answered
    /// with the same epoch (a repeat is answered as the first: R4d), the
    /// late one undid a lend made in between (structural triage I-12).
    slots: Vec<tokio::sync::Mutex<()>>,
    /// Numbers its admin holds of `ds/` leases apart (see `AdminHold`).
    admin_holds: std::sync::atomic::AtomicU64,
    /// The activity log (opened, or made, on first use).
    events: tokio::sync::OnceCell<Arc<EventLog<D>>>,
    /// The VM definitions (opened, or made, on first use).
    vms: tokio::sync::OnceCell<Arc<crate::vm_store::VmStore<D>>>,
    /// What `observe` last saw (outer None: not read from the log yet).
    seen: tokio::sync::Mutex<Option<Option<Observed>>>,
    /// Which pool disks were online at the last `observe` (in memory: a
    /// new committer reports the ones offline once).
    disks_online: parking_lot::Mutex<Option<Vec<bool>>>,
}

/// A dataset's `ds/<name>` lease, taken by the committer for an admin
/// operation that must not race its writer (delete, rollback, receive:
/// structural triage I-14b). Taken through the cluster, so it's refused
/// while any holder has it live, and no agent can take it while it's held.
/// Renewed while held; released by `release`, or (dropped: an op given up
/// on) by a task.
struct AdminHold {
    auth: Arc<dyn Authority>,
    resource: LeaseResource,
    holding: Holding,
    renew: tokio::task::JoinHandle<()>,
    released: bool,
}

impl AdminHold {
    fn release_op(&self) -> LeaseOp {
        LeaseOp::Release {
            resource: self.resource.clone(),
            holder: self.holding.clone(),
        }
    }

    async fn release(mut self) {
        self.renew.abort();
        if let Err(e) = self.auth.propose(self.release_op()).await {
            tracing::warn!("committer: releasing {}: {} (it lapses)", self.resource, e);
        }
        // Only now: dropped mid-release, `Drop` sends it (again: a
        // release of a released grant is harmless).
        self.released = true;
    }
}

impl Drop for AdminHold {
    fn drop(&mut self) {
        self.renew.abort();
        if self.released {
            return;
        }
        let (auth, op) = (self.auth.clone(), self.release_op());
        if let Ok(h) = tokio::runtime::Handle::try_current() {
            h.spawn(async move {
                let _ = auth.propose(op).await;
            });
        }
    }
}

/// A metaslab's transitions lock, held (see `Committer::slots`).
type Slot<'a> = tokio::sync::MutexGuard<'a, ()>;

/// A metaslab lent (or maybe lent) to a writer. A `Return` always names
/// the lend's own epoch, however often it's sent: a resend after a lost
/// answer is answered as the first time (audit R4d). Only `Active` and
/// `Returning` have one, so nothing else can be named.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Lend {
    /// The `Lend` (naming `after`) got no answer, so it may have gone
    /// through. The writer was never told: `reclaim` sends it again to
    /// find out (`settle_lend`), then takes it back.
    InDoubt { writer: LeaseRef, after: Epoch },
    /// Lent at `epoch`, and the writer knows.
    Active { writer: LeaseRef, epoch: Epoch },
    /// Its `Return` (or, `reclaim`: its `Reclaim`) was sent, maybe
    /// without an answer: `reclaim` sends it again. A `Reclaim` stays one,
    /// so the cluster still checks the writer is gone (I-13).
    Returning {
        writer: LeaseRef,
        epoch: Epoch,
        reclaim: bool,
    },
}

impl Lend {
    fn writer(&self) -> &LeaseRef {
        match self {
            Lend::InDoubt { writer, .. }
            | Lend::Active { writer, .. }
            | Lend::Returning { writer, .. } => writer,
        }
    }
}

/// A writer's lease must have lapsed this long before its metaslabs are
/// taken back (this node's view of renewals may lag a little).
const RECLAIM_GRACE_MS: u64 = 3000;

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct CommitterInfo {
    #[serde(with = "crate::types::node_name")]
    pub node: NodeId,
    pub epoch: Epoch,
}

impl<D: PoolDevice> Committer<D> {
    /// Become the committer of `fs`, which was opened writable under the
    /// `pool` lease (`owner`, `epoch`).
    pub async fn new(
        fs: Arc<CommitterFs<D>>,
        auth: Arc<dyn Authority>,
        owner: String,
        epoch: Epoch,
        node: NodeId,
    ) -> Self {
        fs.dev.pool().disks().fence().set_pool_epoch(epoch);
        let state = auth.state();
        let lends: std::collections::HashMap<MetaslabIdx, Lend> = state
            .metaslabs
            .iter()
            .filter_map(|(&i, g)| match g {
                MetaslabGrant::Lent { writer, epoch, .. } => Some((
                    i,
                    Lend::Active {
                        writer: writer.clone(),
                        epoch: *epoch,
                    },
                )),
                MetaslabGrant::Returned { .. } => None,
            })
            .collect();
        let grants = state
            .metaslabs
            .iter()
            .map(|(&i, g)| (i, g.epoch()))
            .collect();
        fs.mark_lent(lends.keys().copied()).await;
        let slots = (0..fs.metaslabs.len())
            .map(|_| Default::default())
            .collect();
        // Writers' views of the TXG may lag a previous committer's: from
        // here on, blocks are born after any snapshot it took.
        fs.raise_birth_floor(fs.open_txg().await);
        Committer {
            fs,
            auth,
            pool: Holding::new(owner, epoch),
            node,
            lends: parking_lot::Mutex::new(lends),
            grants: parking_lot::Mutex::new(grants),
            slots,
            admin_holds: Default::default(),
            events: Default::default(),
            vms: Default::default(),
            seen: Default::default(),
            disks_online: Default::default(),
        }
    }

    // ---- the activity log (see `crate::events`) ----

    /// The pool it commits.
    #[cfg(any(test, feature = "testutil"))]
    pub fn fs(&self) -> &Arc<CommitterFs<D>> {
        &self.fs
    }

    /// The pool's activity log.
    pub async fn events(&self) -> Result<Arc<EventLog<D>>, FileSystemError> {
        self.events
            .get_or_try_init(|| EventLog::open(self.fs.clone()))
            .await
            .cloned()
    }

    /// The pool's VM definitions (see `crate::vm_store`).
    pub async fn vm_store(&self) -> Result<Arc<crate::vm_store::VmStore<D>>, FileSystemError> {
        self.vms
            .get_or_try_init(|| crate::vm_store::VmStore::open(self.fs.clone()))
            .await
            .cloned()
    }

    /// Add events reported by nodes.
    pub async fn record(&self, events: Vec<NewEvent>) -> Result<Vec<u64>, FileSystemError> {
        self.events().await?.append(events, None).await
    }

    /// Record something that happened here (a change asked of the
    /// committer, by `by`). A log that can't be written isn't the
    /// change's failure: it's only reported.
    pub async fn note(
        &self,
        level: Level,
        kind: EventKind,
        subject: Subject,
        message: String,
        by: Option<String>,
    ) {
        let e = NewEvent {
            ts_ms: now_ms(),
            node: self.node,
            level,
            kind,
            subject,
            message,
            by,
        };
        if let Err(err) = self.record(vec![e]).await {
            tracing::warn!("committer: recording an event: {}", err);
        }
    }

    /// Look at the cluster and the pool's disks, and record what changed
    /// since the last look (see `crate::events::diff`).
    pub async fn observe(&self) -> Result<(), FileSystemError> {
        let log = self.events().await?;
        let mut seen = self.seen.lock().await;
        if seen.is_none() {
            *seen = Some(log.seen().await?);
        }
        let state = self.auth.state();
        let now = now_ms();
        let me = Held {
            node: self.node,
            epoch: self.pool.epoch,
        };
        let new = crate::events::observe(&state, now, me, self.auth.leader());
        let old = seen.as_ref().and_then(|s| s.as_ref());
        let mut noticed = Vec::new();
        if old != Some(&new) {
            let formats: std::collections::HashMap<String, crate::dataset::DatasetFormat> = self
                .fs
                .datasets()
                .await?
                .datasets
                .into_iter()
                .map(|(n, e)| (n, e.format))
                .collect();
            noticed = crate::events::diff(old, &new, &state, &|d| formats.get(d).copied());
        }
        noticed.extend(self.disk_changes());
        let changed = old != Some(&new);
        if noticed.is_empty() && !changed {
            return Ok(());
        }
        let events = noticed
            .into_iter()
            .map(|(level, kind, subject, message)| NewEvent {
                ts_ms: now,
                node: self.node,
                level,
                kind,
                subject,
                message,
                by: None,
            })
            .collect();
        log.append(events, changed.then_some(&new)).await?;
        *seen = Some(Some(new));
        Ok(())
    }

    /// Pool disks that went offline or came back since the last look.
    fn disk_changes(&self) -> Vec<crate::events::Noticed> {
        let pool = self.fs.dev.pool();
        let now: Vec<bool> = pool
            .disks()
            .indexes()
            .map(|d| pool.disks().is_online(d))
            .collect();
        let nodes = self.auth.disk_nodes();
        let mut last = self.disks_online.lock();
        let mut out = Vec::new();
        for (idx, &online) in pool.disks().indexes().zip(&now) {
            let d = idx.as_usize();
            let before = last.as_ref().and_then(|l| l.get(d).copied());
            let name = match nodes.get(&d) {
                Some(n) => format!("Disk {} ({})", d, n),
                None => disk_label(d, pool.disks().disk(idx).path(), &self.node.name()),
            };
            match (before, online) {
                (Some(true), false) | (None, false) => out.push((
                    Level::Error,
                    EventKind::DiskOffline,
                    Subject::Disk(d),
                    format!("{} is offline", name),
                )),
                (Some(false), true) => out.push((
                    Level::Info,
                    EventKind::DiskOnline,
                    Subject::Disk(d),
                    format!("{} is back online", name),
                )),
                _ => {}
            }
        }
        *last = Some(now);
        out
    }

    pub fn info(&self) -> CommitterInfo {
        CommitterInfo {
            node: self.node,
            epoch: self.pool.epoch,
        }
    }

    /// Lend `writer` a metaslab, preferably with `want_blocks` free.
    pub async fn lend(
        &self,
        writer: &LeaseRef,
        want_blocks: u64,
    ) -> Result<LentMetaslab, CommitError> {
        check_live(&self.auth.state(), writer)?;
        let useful = 4 * self.fs.max_record_blocks();
        let size = self.fs.layout.metaslab_size_blocks;
        let min_free = want_blocks.min(size / 2).max(useful);
        let picked = match self.fs.lend_pick(min_free).await {
            Some(p) => Some(p),
            None => self.fs.lend_pick(useful).await,
        };
        let Some((idx, free)) = picked else {
            return Err(CommitError::refused(
                ErrorKind::NoSpace,
                "no metaslab with free space to lend",
            ));
        };
        // Picked, so not lent: whatever held it last (a return) is done
        // with it but may not have let go yet (I-12).
        let Some(_slot) = self.slot(idx).await else {
            self.fs.lend_abort(idx).await;
            return Err(CommitError::Retry(format!("metaslab {} out of range", idx)));
        };
        let after = self.grant_epoch(idx);
        let op = LeaseOp::Lend {
            idx,
            writer: writer.clone(),
            pool: self.pool.clone(),
            after,
        };
        match self.auth.propose(op).await {
            Ok(Response::Fenced { epoch }) => {
                self.grants.lock().insert(idx, epoch);
                self.lends.lock().insert(
                    idx,
                    Lend::Active {
                        writer: writer.clone(),
                        epoch,
                    },
                );
                Ok(LentMetaslab {
                    idx,
                    epoch,
                    free,
                    open_txg: self.fs.open_txg().await,
                })
            }
            Ok(Response::Refused(m)) => {
                self.fs.lend_abort(idx).await;
                Err(CommitError::refused(ErrorKind::Conflict, m))
            }
            other => {
                // It may have gone through: the metaslab stays out of use
                // here (it may be the writer's on the disk servers), and
                // `reclaim` finds out and takes it back (audit R4d).
                self.lends.lock().insert(
                    idx,
                    Lend::InDoubt {
                        writer: writer.clone(),
                        after,
                    },
                );
                Err(CommitError::Retry(format!("lend: {:?}", other)))
            }
        }
    }

    /// Settle a lend in doubt: the same `Lend` again is answered as the
    /// first time if it went through. It's then `Active` (recorded here:
    /// settled once is settled, or a later lost answer, say to the return,
    /// would send it again, now refused, and abort a lend that happened);
    /// otherwise it's dropped and the metaslab is back in use here. The
    /// lend's epoch, or None.
    async fn settle_lend(
        &self,
        slot: &Slot<'_>,
        idx: MetaslabIdx,
        writer: &LeaseRef,
        after: Epoch,
    ) -> Result<Option<Epoch>, CommitError> {
        let settled = self.settle_lend_once(slot, idx, writer, after).await?;
        {
            let mut lends = self.lends.lock();
            let ours = |l: &Lend| matches!(l, Lend::InDoubt { writer: w, after: a } if w == writer && *a == after);
            if lends.get(&idx).is_some_and(ours) {
                match settled {
                    Some(epoch) => {
                        lends.insert(
                            idx,
                            Lend::Active {
                                writer: writer.clone(),
                                epoch,
                            },
                        );
                    }
                    None => {
                        lends.remove(&idx);
                    }
                }
            }
        }
        // Not lent after all: back in use here, once the books say so (as
        // `take_back` does: the books, then the pool).
        if settled.is_none() {
            self.fs.lend_abort(idx).await;
        }
        Ok(settled)
    }

    async fn settle_lend_once(
        &self,
        _slot: &Slot<'_>,
        idx: MetaslabIdx,
        writer: &LeaseRef,
        after: Epoch,
    ) -> Result<Option<Epoch>, CommitError> {
        let op = LeaseOp::Lend {
            idx,
            writer: writer.clone(),
            pool: self.pool.clone(),
            after,
        };
        match self.auth.propose(op).await {
            Ok(Response::Fenced { epoch }) => {
                self.grants.lock().insert(idx, epoch);
                Ok(Some(epoch))
            }
            Ok(Response::Refused(m)) => {
                // A resend of a lend that went through is answered as the
                // first time, so this one didn't, unless the state says
                // otherwise (this node's view may be all there is to ask).
                let applied = self.auth.state().metaslabs.get(&idx).and_then(|g| match g {
                    MetaslabGrant::Lent {
                        writer: w,
                        epoch,
                        from,
                    } if w == writer && *from == after => Some(*epoch),
                    _ => None,
                });
                if let Some(epoch) = applied {
                    return Ok(Some(epoch));
                }
                tracing::info!("committer: metaslab {} wasn't lent after all: {}", idx, m);
                Ok(None)
            }
            other => Err(CommitError::Retry(format!("lend in doubt: {:?}", other))),
        }
    }

    /// Metaslab `idx`'s transitions lock (None: there's no such metaslab).
    async fn slot(&self, idx: MetaslabIdx) -> Option<Slot<'_>> {
        Some(self.slots.get(idx.index())?.lock().await)
    }

    /// Take metaslab `idx` back, under its `slot` (I-12): given back by its
    /// writer (`reclaim: false`, a `Return`), or reclaimed because it looked
    /// gone (a `Reclaim`, which the cluster admits only if its writer isn't
    /// live: I-13). A lend in doubt was never told to its writer, so it
    /// goes back with a plain `Return` either way.
    async fn take_back(
        &self,
        slot: &Slot<'_>,
        idx: MetaslabIdx,
        reclaim: bool,
    ) -> Result<(), CommitError> {
        let Some(l) = self.lends.lock().get(&idx).cloned() else {
            return Ok(());
        };
        let (writer, lend, reclaim) = match l {
            Lend::Active { writer, epoch } => (writer, epoch, reclaim),
            // A reclaim resent stays a reclaim; the writer giving it back
            // itself makes it a return.
            Lend::Returning {
                writer,
                epoch,
                reclaim: was,
            } => (writer, epoch, was && reclaim),
            Lend::InDoubt { writer, after } => {
                match self.settle_lend(slot, idx, &writer, after).await? {
                    Some(epoch) => (writer, epoch, false),
                    None => return Ok(()),
                }
            }
        };
        self.lends.lock().insert(
            idx,
            Lend::Returning {
                writer: writer.clone(),
                epoch: lend,
                reclaim,
            },
        );
        let pool = self.pool.clone();
        let op = if reclaim {
            LeaseOp::Reclaim { idx, pool, lend }
        } else {
            LeaseOp::Return { idx, pool, lend }
        };
        match self.auth.propose(op).await {
            Ok(Response::Fenced { epoch }) => {
                self.grants.lock().insert(idx, epoch);
                self.lends.lock().remove(&idx);
                self.fs.unlend(idx, epoch).await;
                Ok(())
            }
            Ok(Response::Refused(m)) => {
                // The cluster says its writer is live (this view lagged, or
                // this clock runs ahead): still lent, and the writer's.
                if reclaim {
                    self.lends.lock().insert(
                        idx,
                        Lend::Active {
                            writer,
                            epoch: lend,
                        },
                    );
                }
                Err(CommitError::refused(ErrorKind::Conflict, m))
            }
            other => Err(CommitError::Retry(format!("return: {:?}", other))),
        }
    }

    /// The epoch of metaslab `idx`'s current grant, as far as this
    /// committer knows: the newer of its own last answer and the applied
    /// state.
    fn grant_epoch(&self, idx: MetaslabIdx) -> Epoch {
        let seen = self
            .auth
            .state()
            .metaslabs
            .get(&idx)
            .map_or(Epoch::NONE, |g| g.epoch());
        let ours = self.grants.lock().get(&idx).copied().unwrap_or(Epoch::NONE);
        seen.max(ours)
    }

    /// Whether metaslab `idx` is lent to `writer` right now.
    fn lent_to(&self, idx: MetaslabIdx, writer: &LeaseRef) -> bool {
        // A lend in doubt was never told to the writer, and one being
        // returned is going: neither is its.
        matches!(
            self.lends.lock().get(&idx),
            Some(Lend::Active { writer: w, .. }) if w == writer
        )
    }

    /// A writer gives metaslab `idx` back.
    pub async fn give_back(&self, writer: &LeaseRef, idx: MetaslabIdx) -> Result<(), CommitError> {
        // Decided and done under the slot: a reclaim or another give back
        // of it may be halfway through (I-12).
        let Some(slot) = self.slot(idx).await else {
            return Ok(());
        };
        let lent = self.lends.lock().get(&idx).cloned();
        match lent.as_ref().map(Lend::writer) {
            Some(w) if w == writer => self.take_back(&slot, idx, false).await,
            // Already back (a resend): fine.
            None => Ok(()),
            Some(_) => Err(CommitError::refused(
                ErrorKind::Conflict,
                format!("metaslab {} isn't lent to {}", idx, writer),
            )),
        }
    }

    pub async fn commit(&self, c: &DatasetCommit) -> Result<Committed, CommitError> {
        let leases_ok = || {
            let state = self.auth.state();
            check_live(&state, &c.writer)?;
            check_held(&state, &dataset_resource(&c.dataset), &c.ds)
        };
        // Early, to refuse before waiting; again under the tx, which is
        // the check that counts (it takes the tx: audit S6a).
        leases_ok()?;
        let leases_ok = |_: &crate::tx::Tx| leases_ok();
        // Asked live, while the allocations are claimed (under the metaslab
        // locks): a snapshot taken here could still say a metaslab is this
        // writer's after it was taken back and lent to another (audit S6a).
        let txg = self
            .fs
            .apply_dataset_commit(c, leases_ok, |idx| self.lent_to(idx, &c.writer))
            .await?;
        Ok(Committed { txg })
    }

    /// Apply a writer's file or directory change.
    pub async fn commit_fs(&self, c: &FsCommit) -> Result<FsCommitted, CommitError> {
        let leases_ok = || check_live(&self.auth.state(), &c.writer);
        leases_ok()?;
        // The `obj/<id>` leases, as of under the tx (a state taken then).
        let state = parking_lot::Mutex::new(None::<ClusterStateView>);
        self.fs
            .apply_fs_commit(
                c,
                |_: &crate::tx::Tx| {
                    let s = self.auth.state();
                    check_live(&s, &c.writer)?;
                    *state.lock() = Some(s);
                    Ok(())
                },
                |idx| self.lent_to(idx, &c.writer),
                |id| match state.lock().as_ref() {
                    Some(s) => object_lease_ok(s, c, id),
                    None => object_lease_ok(&self.auth.state(), c, id),
                },
            )
            .await
    }

    pub async fn claim_dataset(
        &self,
        volume: &DatasetName,
        ds: &Holding,
    ) -> Result<(), CommitError> {
        check_held(&self.auth.state(), &dataset_resource(volume), ds)?;
        let vol = self
            .fs
            .open_dataset(volume)
            .await
            .map_err(|e| CommitError::failed(format!("volume '{}'", volume), &e))?;
        let log = vol.log.lock().clone();
        match log {
            // A log of an older grant of the lease: its holder is gone, so
            // replay it. Only that log (`replay_dataset_log` replays only
            // if it's still the one in place, under the tx).
            Some(l) if l.ds.epoch < ds.epoch => {
                self.fs
                    .replay_dataset_log(volume, &l)
                    .await
                    .map_err(|e| CommitError::Retry(format!("replaying '{}': {}", volume, e)))?;
            }
            // A newer grant's log: this claim is a late one, from a holder
            // since superseded (its check above ran on a view, or before a
            // wait). Never replay a newer holder's live log (I-14a).
            Some(l) if l.ds.epoch > ds.epoch => {
                return Err(CommitError::refused(
                    ErrorKind::Conflict,
                    format!(
                        "'{}' has a log of a newer {} lease (epoch {}, not {})",
                        volume,
                        dataset_resource(volume),
                        l.ds.epoch,
                        ds.epoch
                    ),
                ));
            }
            // Its own (or none).
            _ => {}
        }
        Ok(())
    }

    /// Replay the intent logs of volumes whose writer's lease is gone.
    async fn replay_orphaned_logs(&self) {
        let Ok(logs) = self.fs.dataset_logs().await else {
            return;
        };
        let state = self.auth.state();
        let now = now_ms();
        for (name, l) in logs {
            let resource = dataset_resource(&name);
            let fence = match orphan_state(state.leases.get(&resource), &l, now) {
                Orphan::Live => continue,
                Orphan::Gone => None,
                Orphan::Lapsed => match self.fence_lapsed(&resource, &l).await {
                    Some(f) => Some(f),
                    None => continue,
                },
            };
            if let Err(e) = self.fs.replay_dataset_log(&name, &l).await {
                tracing::warn!("committer: replaying the log of '{}': {}", name, e);
            }
            // The log's holder is superseded either way (a failed replay is
            // retried next time as `Gone`); let the next node have it.
            if let Some(epoch) = fence {
                let op = LeaseOp::Release {
                    resource: resource.clone(),
                    holder: Holding::new(self.replay_owner(), epoch),
                };
                if let Err(e) = self.auth.propose(op).await {
                    tracing::warn!("committer: releasing {}: {}", resource, e);
                }
            }
        }
    }

    /// Who holds a `ds/<name>` lease while the committer replays its log.
    fn replay_owner(&self) -> String {
        format!("{} (log replay)", self.pool.owner)
    }

    /// Take over a lapsed `ds/<name>` lease, so its holder can't renew it
    /// (a lapsed lease can be renewed until someone else is granted it) and
    /// go on acknowledging flushes into a log that's been replayed. Returns
    /// the epoch granted, or None if the lease is live again.
    async fn fence_lapsed(
        &self,
        resource: &LeaseResource,
        l: &crate::inode::DatasetLog,
    ) -> Option<Epoch> {
        let op = LeaseOp::Acquire {
            resource: resource.clone(),
            owner: self.replay_owner(),
            holder: Holder::new(HolderRole::Replay, Some(self.node))
                .with_detail(format!("{}'s intent log", l.writer.resource)),
            ttl_ms: crate::cluster::lease::LEASE_TTL.as_millis() as u64,
        };
        match self.auth.propose(op).await {
            // A newer epoch than the log's: its holder's renewals fail from
            // now on, and its last one was sent over a TTL ago (the lease
            // had expired when this was granted), so it can't be
            // acknowledging anything any more.
            Ok(Response::Granted { epoch, .. }) if epoch > l.ds.epoch => Some(epoch),
            Ok(_) => None,
            Err(e) => {
                tracing::warn!("committer: fencing {}: {}", resource, e);
                None
            }
        }
    }

    /// Whether no intent log written into `writer`'s lent space stands (its
    /// replay failed, or couldn't be fenced yet, or its dataset's holder is
    /// still live): such a log's records are in that space, so it stays
    /// the writer's until the log is replayed (I-13). Not known: one may.
    async fn no_log_of(&self, writer: &LeaseRef) -> bool {
        match self.fs.dataset_logs().await {
            Ok(logs) => !logs.iter().any(|(_, l)| l.writer == *writer),
            Err(e) => {
                tracing::warn!("committer: reading the intent logs: {}; not reclaiming", e);
                false
            }
        }
    }

    /// Take back metaslabs whose writer is gone (its lease taken over,
    /// released, or expired), after replaying any intent log it left.
    pub async fn reclaim(&self) {
        self.replay_orphaned_logs().await;
        // In order: the same each time (and for tests to interleave with).
        let mut lent: Vec<MetaslabIdx> = self.lends.lock().keys().copied().collect();
        lent.sort();
        for idx in lent {
            // Looked at again under the slot: it may have been given back
            // (or lent again) since (I-12).
            let Some(slot) = self.slot(idx).await else {
                continue;
            };
            let Some(l) = self.lends.lock().get(&idx).cloned() else {
                continue;
            };
            // A lend in doubt goes back at once (its writer wasn't told), and
            // a return that got no answer is sent again. A reclaim (sent, or
            // to send) only if no intent log of its writer stands: asked
            // now, under the slot, like the writer's lease (I-13 review).
            let gone = match &l {
                Lend::InDoubt { .. } | Lend::Returning { reclaim: false, .. } => true,
                Lend::Returning {
                    writer,
                    reclaim: true,
                    ..
                } => self.no_log_of(writer).await,
                // Asked now, under the slot: a state from before the wait
                // may predate this very lend's writer (I-12 review).
                Lend::Active { writer, .. } => {
                    writer_gone(&self.auth.state(), writer, now_ms())
                        && self.no_log_of(writer).await
                }
            };
            if gone && let Err(e) = self.take_back(&slot, idx, true).await {
                tracing::warn!("committer: taking back metaslab {}: {}", idx, e);
            }
        }
    }

    pub async fn volumes(&self) -> Result<Vec<VolumeInfo>, FileSystemError> {
        self.fs.list_volumes().await
    }

    /// Every volume with its snapshots, in one go (H-32: the dashboard
    /// asked for each volume's apart). One gone meanwhile has none.
    pub async fn volumes_with_snapshots(
        &self,
    ) -> Result<Vec<(VolumeInfo, Vec<SnapshotInfo>)>, FileSystemError> {
        let mut out = Vec::new();
        for v in self.fs.list_volumes().await? {
            let snaps = self.fs.list_snapshots(&v.name).await.unwrap_or_default();
            out.push((v, snaps));
        }
        Ok(out)
    }

    pub async fn create_volume(
        &self,
        name: &DatasetName,
        size_bytes: u64,
    ) -> Result<(), FileSystemError> {
        check_not_reserved(name)?;
        let vbs = self.fs.default_volblocksize();
        self.fs
            .create_block(name, size_bytes, vbs)
            .await
            .map(|_| ())
    }

    /// Who holds `name`'s `ds/` lease, as this node's view has it: only a
    /// hint (it may lag); `hold_dataset` is the check that counts.
    fn in_use(&self, name: &DatasetName) -> Option<String> {
        let state = self.auth.state();
        state
            .live_lease(&dataset_resource(name), now_ms())
            .map(|l| l.holder.to_string())
    }

    /// Take dataset `name`'s `ds/` lease for an admin op (`doing`, for who
    /// asks who has it). Held live by anyone (an agent running it): `busy`
    /// with its holder (I-14b).
    async fn hold_dataset(
        &self,
        name: &DatasetName,
        doing: &str,
        busy: impl FnOnce(String) -> FileSystemError,
    ) -> Result<AdminHold, FileSystemError> {
        let resource = dataset_resource(name);
        let n = self
            .admin_holds
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        // Its own owner each time: two holds can't share one grant.
        let owner = format!("{} (admin {})", self.pool.owner, n);
        let ttl = crate::cluster::lease::LEASE_TTL;
        let op = LeaseOp::Acquire {
            resource: resource.clone(),
            owner: owner.clone(),
            holder: Holder::new(HolderRole::Committer, Some(self.node)).with_detail(doing),
            ttl_ms: ttl.as_millis() as u64,
        };
        let epoch = match self.auth.propose(op).await {
            Ok(Response::Granted { epoch, .. }) => epoch,
            Ok(Response::Held { holder, .. }) => return Err(busy(holder.to_string())),
            other => {
                return Err(FileSystemError::Unavailable(format!(
                    "taking {}: {:?}",
                    resource, other
                )));
            }
        };
        let holding = Holding::new(owner, epoch);
        let renew = tokio::spawn({
            let (auth, resource, holder) = (self.auth.clone(), resource.clone(), holding.clone());
            async move {
                loop {
                    tokio::time::sleep(ttl / 3).await;
                    let op = LeaseOp::Renew {
                        resource: resource.clone(),
                        holder: holder.clone(),
                        ttl_ms: ttl.as_millis() as u64,
                    };
                    if let Ok(Response::Lost) = auth.propose(op).await {
                        tracing::warn!("committer: lost {} during an admin op", resource);
                        return;
                    }
                }
            }
        });
        Ok(AdminHold {
            auth: self.auth.clone(),
            resource,
            holding,
            renew,
            released: false,
        })
    }

    pub async fn delete_volume(&self, name: &DatasetName) -> Result<(), FileSystemError> {
        let hold = self
            .hold_dataset(name, "deleting it", |by| running(name, &by))
            .await?;
        let r = async {
            if let Some(vm) = self.vm_store().await?.user_of(name).await? {
                return Err(FileSystemError::InvalidArgument(format!(
                    "volume '{}' is VM '{}''s disk; delete the VM (or take the disk out of it) first",
                    name, vm
                )));
            }
            self.fs.delete_volume(name).await?;
            self.fs.sync().await
        }
        .await;
        hold.release().await;
        r
    }

    pub async fn set_props(
        &self,
        name: &DatasetName,
        props: DatasetProps,
    ) -> Result<(), FileSystemError> {
        self.set_props_if(name, None, props).await
    }

    /// `set_props`, only if the settings are still `expect` (Conflict
    /// otherwise; see `FileSystem::set_dataset_props_if`).
    pub async fn set_props_if(
        &self,
        name: &DatasetName,
        expect: Option<&DatasetProps>,
        props: DatasetProps,
    ) -> Result<(), FileSystemError> {
        if let Ok(e) = self.fs.dataset_entry(name).await {
            if e.format.is_system() {
                return Err(reserved(name));
            }
            if e.format == crate::dataset::DatasetFormat::Etcd {
                self.check_etcd_port(name, &props).await?;
            }
        }
        self.fs.set_dataset_props_if(name, expect, props).await
    }

    /// Dataset `name`'s kind ("Volume"...) and settings, for describing a
    /// change to them.
    /// Dataset `name`'s format and props.
    pub async fn props_of(&self, name: &DatasetName) -> Option<(DatasetFormat, DatasetProps)> {
        let e = self.fs.dataset_entry(name).await.ok()?;
        let d = self.fs.read_dnode(e.root).await.ok()?;
        Some((e.format, d.props().cloned().unwrap_or_default()))
    }

    // ---- other datasets: kv, and the services (etcd, s3, queue) ----

    pub async fn datasets(&self) -> Result<Vec<DatasetInfo>, FileSystemError> {
        self.fs.list_btree_datasets().await
    }

    /// An etcd dataset needs a port of its own.
    async fn check_etcd_port(
        &self,
        name: &DatasetName,
        props: &DatasetProps,
    ) -> Result<(), FileSystemError> {
        let Some(port) = props.port else {
            return Err(FileSystemError::InvalidArgument(
                "an etcd dataset needs a port (its clients' port on every node)".into(),
            ));
        };
        for d in self.fs.list_btree_datasets().await? {
            if d.name != name.as_str()
                && d.format == crate::dataset::DatasetFormat::Etcd
                && d.props.port == Some(port)
            {
                return Err(FileSystemError::InvalidArgument(format!(
                    "port {} is etcd dataset '{}'s",
                    port, d.name
                )));
            }
        }
        Ok(())
    }

    pub async fn create_dataset(&self, req: &CreateDataset) -> Result<(), FileSystemError> {
        use crate::dataset::DatasetFormat;
        check_not_reserved(&req.name)?;
        match req.format {
            DatasetFormat::Kv => {
                self.fs.create_kv(&req.name).await?;
                return self
                    .fs
                    .set_dataset_props(&req.name, req.props.clone())
                    .await;
            }
            DatasetFormat::Etcd => self.check_etcd_port(&req.name, &req.props).await?,
            DatasetFormat::S3 => drop(crate::types::BucketName::try_from(req.name.as_str())?),
            DatasetFormat::Queue => drop(crate::types::QueueName::try_from(req.name.as_str())?),
            f => {
                return Err(FileSystemError::InvalidArgument(format!(
                    "{} datasets are made otherwise",
                    f.name()
                )));
            }
        }
        self.fs
            .create_service(&req.name, req.format, req.props.clone())
            .await
            .map(|_| ())
    }

    /// Delete dataset `name` (not a volume: see `delete_volume`).
    pub async fn delete_dataset(&self, name: &DatasetName) -> Result<(), FileSystemError> {
        let e = self.fs.dataset_entry(name).await?;
        if e.format.is_system() {
            return Err(reserved(name));
        }
        if !e.format.is_btree() {
            return Err(FileSystemError::InvalidArgument(format!(
                "'{}' is a {} dataset",
                name,
                e.format.name()
            )));
        }
        let hold = self
            .hold_dataset(name, "deleting it", |by| {
                FileSystemError::InvalidArgument(format!(
                    "dataset '{}' is running ({}); disable it first",
                    name, by
                ))
            })
            .await?;
        let r = async {
            self.fs.delete_dataset(name).await?;
            self.fs.sync().await
        }
        .await;
        hold.release().await;
        r
    }

    // ---- snapshots (see `crate::snapshot`) ----

    pub async fn snapshots(
        &self,
        name: &DatasetName,
    ) -> Result<Vec<SnapshotInfo>, FileSystemError> {
        self.fs.list_snapshots(name).await
    }

    /// Snapshot `name` as last committed (a running volume's writes since
    /// its writer's last commit aren't in it). Returns its TXG.
    pub async fn create_snapshot(
        &self,
        name: &DatasetName,
        snap: &str,
    ) -> Result<Txg, FileSystemError> {
        self.fs.create_snapshot(name, snap).await
    }

    pub async fn destroy_snapshot(
        &self,
        name: &DatasetName,
        snap: &str,
    ) -> Result<(), FileSystemError> {
        self.fs.destroy_snapshot(name, snap).await
    }

    pub async fn clone_snapshot(
        &self,
        name: &DatasetName,
        snap: &str,
        new: &DatasetName,
    ) -> Result<(), FileSystemError> {
        self.fs.clone_snapshot(name, snap, new).await.map(|_| ())
    }

    /// Receive a send stream into volume `name` (see `crate::send`); it
    /// must not be running.
    pub async fn recv<R: tokio::io::AsyncRead + Unpin + Send>(
        &self,
        name: &DatasetName,
        r: &mut R,
        force: bool,
    ) -> Result<StreamReport, FileSystemError> {
        let hold = self
            .hold_dataset(name, "receiving a stream into it", |by| running(name, &by))
            .await?;
        let report = self.fs.recv_snapshot(name, r, force).await;
        hold.release().await;
        report
    }

    /// Whether a stream with `header` would be received into `name`.
    pub async fn recv_check(
        &self,
        name: &DatasetName,
        header: &crate::send::SendHeader,
        force: bool,
    ) -> Result<(), FileSystemError> {
        // Only a check (nothing changes): the view will do; `recv` takes
        // the lease.
        if let Some(by) = self.in_use(name) {
            return Err(running(name, &by));
        }
        self.fs.recv_check(name, header, force).await
    }

    /// Roll `name` back to its newest snapshot (it must not be running).
    pub async fn rollback(&self, name: &DatasetName) -> Result<(), FileSystemError> {
        let hold = self
            .hold_dataset(name, "rolling it back", |by| running(name, &by))
            .await?;
        let r = self.fs.rollback_volume(name).await;
        hold.release().await;
        r
    }
}

// ---- writers talking to a committer ----

/// A writer's sink for a committer in the same process (tests).
#[cfg(any(test, feature = "testutil"))]
pub struct DirectSink<D: PoolDevice> {
    pub committer: Arc<Committer<D>>,
    pub writer: LeaseRef,
}

#[cfg(any(test, feature = "testutil"))]
#[async_trait]
impl<D: PoolDevice + 'static> CommitSink for DirectSink<D> {
    fn writer(&self) -> LeaseRef {
        self.writer.clone()
    }
    async fn lease_metaslab(&self, want_blocks: u64) -> Result<LentMetaslab, CommitError> {
        self.committer.lend(&self.writer, want_blocks).await
    }
    async fn return_metaslab(&self, idx: MetaslabIdx) -> Result<(), CommitError> {
        self.committer.give_back(&self.writer, idx).await
    }
    async fn commit(&self, c: DatasetCommit) -> Result<Committed, CommitError> {
        self.committer.commit(&c).await
    }
    async fn commit_fs(&self, c: FsCommit) -> Result<FsCommitted, CommitError> {
        self.committer.commit_fs(&c).await
    }
    async fn claim_dataset(&self, volume: &DatasetName, ds: &Holding) -> Result<(), CommitError> {
        self.committer.claim_dataset(volume, ds).await
    }
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct LendRequest {
    pub writer: LeaseRef,
    pub want_blocks: u64,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct ReturnRequest {
    pub writer: LeaseRef,
    pub idx: MetaslabIdx,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct ClaimRequest {
    pub dataset: DatasetName,
    pub ds: Holding,
}

/// A dataset to make (see `Committer::create_dataset`).
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct CreateDataset {
    pub name: crate::types::DatasetName,

    pub format: crate::dataset::DatasetFormat,
    #[serde(default)]
    pub props: DatasetProps,
}

/// A VM definition to store (`PUT /api/v1/pool/vms`).
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct PutVm {
    pub name: crate::types::VmName,
    pub xml: String,
    /// Refuse if there is one.
    #[serde(default)]
    pub create: bool,
    /// Refuse unless the one there is this change.
    #[serde(default)]
    pub change: Option<u64>,
}

pub mod admin;
mod client;
pub mod health;
pub use admin::{Admin, LocalAdmin, PoolAdmin};
pub use client::CommitClient;

// ---- HTTP routes, served by every `listen` node ----

/// This node's committer, while it is one.
pub type CommitterSlot = Arc<tokio::sync::RwLock<Option<Arc<Committer<crate::vdev::Pool>>>>>;

pub mod routes;

// ---- the committer service in `listen` ----

/// How `listen` opens the pool as committer (or writer): the pool spec
/// with this node's own disks reached through its own disk server, so
/// every write is fenced the same way.
#[derive(Clone)]
pub struct PoolAccess {
    pub spec: crate::vdev::PoolSpec,
    pub opts: crate::disk::DiskOptions,
}

impl PoolAccess {
    pub async fn open(&self) -> crate::vdev::Pool {
        self.spec.open(self.opts).await
    }
}

/// Contend for the `pool` lease forever; while holding it, be the committer.
pub async fn run(
    slot: CommitterSlot,
    cluster: Arc<Cluster>,
    access: PoolAccess,
    leases: LeaseClient,
    node: NodeId,
    events: crate::events::EventSink,
    mut stop: tokio::sync::watch::Receiver<bool>,
) {
    // Asked to stop (MAINT-1): once the agent here has let go of what it
    // ran, the pool lease is given back rather than left to expire, so the
    // next committer starts at once.
    let stopped = |stop: &tokio::sync::watch::Receiver<bool>| *stop.borrow();
    loop {
        if stopped(&stop) {
            return;
        }
        let held = match HeldLease::acquire(
            leases.clone(),
            POOL,
            Holder::new(HolderRole::Committer, Some(node)),
        )
        .await
        {
            Ok(h) => Arc::new(h),
            Err(_) => {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                    _ = stop.changed() => {}
                }
                continue;
            }
        };
        // Renewing from the start: loading can take longer than a TTL, and
        // a lease that lapsed meanwhile could be granted to another
        // committer while this one goes on to commit (audit R3b).
        let lost = Arc::new(AtomicBool::new(false));
        let flag = lost.clone();
        held.hold(move |msg| {
            tracing::info!("committer: {}; stepping down", msg);
            flag.store(true, Ordering::SeqCst);
        });
        let pool = access.open().await;
        pool.disks().fence().set_pool_epoch(held.epoch);
        let fs = match FileSystem::load(pool).await {
            Ok(fs) => Arc::new(fs),
            Err(e) => {
                // Not formatted yet (or unreadable): let `format` have the lease.
                tracing::warn!("committer: pool not available ({}); retrying", e);
                held.release().await;
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                    _ = stop.changed() => {}
                }
                continue;
            }
        };
        if lost.load(Ordering::SeqCst) {
            continue;
        }
        // The lends and grants it starts from, as of now: the lease may
        // have been granted through the leader, ahead of what this node
        // has applied (audit R2b).
        if let Err(e) = cluster.linearizable_state(Duration::from_secs(10)).await {
            tracing::warn!(
                "committer: no linearizable read of the cluster ({}); retrying",
                e
            );
            held.release().await;
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                _ = stop.changed() => {}
            }
            continue;
        }
        // The read can take its whole timeout: the lease may have lapsed,
        // or a stop come meanwhile (then it's not taken up at all).
        if lost.load(Ordering::SeqCst) {
            continue;
        }
        if stopped(&stop) {
            held.release().await;
            return;
        }
        let committer = Arc::new(
            Committer::new(
                fs.clone(),
                cluster.clone(),
                held.owner.clone(),
                held.epoch,
                node,
            )
            .await,
        );
        if lost.load(Ordering::SeqCst) {
            continue;
        }
        tracing::info!(
            "committer: this node commits the pool (epoch {})",
            held.epoch
        );
        let monitor =
            health::spawn_health_monitor(fs.clone(), Duration::from_secs(30), Some(events.clone()));
        *slot.write().await = Some(committer.clone());
        let mut observe_failing = false;
        let fenced_out = || fs.dev.pool().disks().fence().is_stale();
        let mut ticked = false;
        while !lost.load(Ordering::SeqCst) {
            if fenced_out() {
                // A disk server refused our pool epoch: a newer committer
                // has the pool, whatever our lease renewals say (audit R2a).
                tracing::warn!("committer: a disk refused our pool epoch; stepping down");
                held.release().await;
                break;
            }
            if fs.uberblock_in_doubt() {
                // An uberblock write failed partway: this pool can't commit
                // until it's reopened. The next term opens it afresh
                // (structural triage I-2).
                tracing::warn!("committer: an uberblock write failed partway; stepping down");
                held.release().await;
                break;
            }
            // Each tick after the first, once the checks above passed: a
            // committer stepping down doesn't reclaim on its way out.
            if ticked {
                committer.reclaim().await;
            }
            ticked = true;
            match committer.observe().await {
                Ok(()) => observe_failing = false,
                Err(e) if !observe_failing => {
                    tracing::warn!("committer: activity log: {}", e);
                    observe_failing = true;
                }
                Err(_) => {}
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                _ = stop.changed() => {}
            }
            if stopped(&stop) {
                break;
            }
        }
        *slot.write().await = None;
        if stopped(&stop) && !lost.load(Ordering::SeqCst) {
            // What's under way finishes first (each request holds the
            // committer), for a little while.
            let until = tokio::time::Instant::now() + Duration::from_secs(5);
            while Arc::strong_count(&committer) > 1 && tokio::time::Instant::now() < until {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            monitor.abort();
            held.release().await;
            tracing::info!("committer: stopped; the pool lease is given back");
            return;
        }
        // It holds the pool (and its disk connections) for as long as it
        // runs, and this one may no longer write: the next term opens the
        // pool afresh with its own.
        monitor.abort();
    }
}
