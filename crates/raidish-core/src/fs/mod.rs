use crate::coords::{PoolDiskIdx, PoolLba};
use crate::dataset::Dataset;
use crate::dataset::{DEFAULT_FS, DatasetEntry, DatasetFormat, DatasetIndex};
use crate::disk::{BLOCK_SIZE, DiskError, FileId, PoolDevice};
use crate::inode::{Dnode, FileIndex};
use crate::metaslab::{MetaslabLayout, MetaslabState};
use crate::object::{ObjTree, Sizing, TreeRoot};
use crate::raidz::RaidZError;
use crate::role::{Committer, MutView, Mutable, ReadOnly, Role, View};
use crate::types::DatasetName;
use crate::types::ErrorKind;
use crate::types::Txg;
use crate::vdev::Topology;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use tokio::sync::{Mutex, RwLock};

mod committer;
mod error;
mod format;
mod mutable;

pub use error::*;
pub use format::*;

/// Holds back the release of deferred frees (see `scan_hold`) while it
/// lives. Frees deferred meanwhile go at the first commit after it drops.
pub struct FreeHold(Arc<AtomicUsize>);

impl FreeHold {
    pub(crate) fn new(hold: &Arc<AtomicUsize>) -> Self {
        hold.fetch_add(1, Ordering::SeqCst);
        FreeHold(hold.clone())
    }
}

impl Drop for FreeHold {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Keeps the space under a repair from being freed and reused while the
/// repair is in flight (audit D5a): on a committer, its deferred frees
/// (`FreeHold`); on a writer, a pin on the lent metaslabs, so they aren't
/// given back meanwhile (only the committer frees and reuses space, and it
/// can't touch lent space; if it reclaims it anyway, the writer lost its
/// lease, and the disk servers fence its writes out).
pub enum RepairHold {
    /// Held for its drop.
    Frees(#[allow(dead_code)] FreeHold),
    Pinned(
        Arc<crate::writer::WriterState>,
        Vec<crate::types::MetaslabIdx>,
    ),
}

impl Drop for RepairHold {
    fn drop(&mut self) {
        if let RepairHold::Pinned(w, pins) = self {
            for &idx in pins.iter() {
                w.unpin(idx);
            }
        }
    }
}

impl RepairHold {
    /// The metaslabs pinned (none for a committer's hold).
    pub fn pinned(&self) -> &[crate::types::MetaslabIdx] {
        match self {
            RepairHold::Frees(_) => &[],
            RepairHold::Pinned(_, pins) => pins,
        }
    }

    /// Pin those of `want` still lent to writer `w`; with `all`, None
    /// unless every one of them is.
    pub(crate) fn pin_lent(
        w: &Arc<crate::writer::WriterState>,
        want: impl IntoIterator<Item = crate::types::MetaslabIdx>,
        all: bool,
    ) -> Option<RepairHold> {
        // Under the lent list's lock: giving a metaslab back checks the
        // pins and takes it off the list under that lock too.
        let lent = w.lent.lock();
        let want: Vec<_> = want.into_iter().collect();
        let pins: Vec<_> = want.iter().copied().filter(|i| lent.contains(i)).collect();
        if all && pins.len() != want.len() {
            return None;
        }
        for &idx in &pins {
            w.pin(idx);
        }
        Some(RepairHold::Pinned(w.clone(), pins))
    }
}

impl<D: PoolDevice, R: Role> FileSystem<D, R> {
    /// A hold for repairing pool blocks `lba..lba + n`, or None if this
    /// process mustn't repair them: a writer repairs only in space lent to
    /// it. The committer can't see a writer's hold, and the writer's writes
    /// anywhere else are fenced out.
    pub fn repair_hold(&self, lba: PoolLba, n: u64) -> Option<RepairHold> {
        let lba = lba.get();
        let Some(w) = self.role.writer() else {
            return Some(RepairHold::Frees(FreeHold::new(&self.scan_hold)));
        };
        let first = self.layout.metaslab_for_block(lba)?;
        let last = self
            .layout
            .metaslab_for_block(lba.checked_add(n.max(1) - 1)?)?;
        let span =
            (first.index()..=last.index()).map(|i| crate::types::MetaslabIdx::from_raw(i as u32));
        RepairHold::pin_lent(w, span, true)
    }
}

/// An early-fold request: raised by a flush, taken by the sync loop.
#[derive(Default)]
pub struct FoldWanted {
    raised: std::sync::atomic::AtomicBool,
    notify: tokio::sync::Notify,
}

impl FoldWanted {
    /// Ask for a fold, unless one is already asked for (and not yet taken).
    pub(crate) fn raise(&self) {
        if !self.raised.swap(true, Ordering::SeqCst) {
            self.notify.notify_one();
        }
    }

    /// Wait for a request.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn wait(&self) {
        self.notify.notified().await
    }

    /// Clear the request once a fold has run; later flushes may raise a
    /// new one.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn take(&self) -> bool {
        self.raised.swap(false, Ordering::SeqCst)
    }
}

/// The commits a pool that commits has made, in this process: its own (a
/// committer) or through the committer (a writer). Lets concurrent `sync`
/// calls share one commit (group commit), and `sync_for` skip a commit
/// that left its dataset clean. An inspection open has none.
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct Commits {
    /// Commits that have begun (taken their snapshot) / finished
    /// successfully, by number.
    started: AtomicU64,
    done: AtomicU64,
    /// Per open dataset, the newest commit (by number) that left it with
    /// nothing dirty from before that commit began: its writes up to then
    /// are durable, whatever happened to other datasets in that commit.
    clean_at: parking_lot::Mutex<HashMap<DatasetName, u64>>,
}

impl Commits {
    /// Number the commit beginning now.
    pub(crate) fn begin(&self) -> u64 {
        self.started.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Commit `id` succeeded.
    pub(crate) fn finished(&self, id: u64) {
        self.done.fetch_max(id, Ordering::SeqCst);
    }

    /// The number the next commit to begin will have.
    pub(crate) fn next(&self) -> u64 {
        self.started.load(Ordering::SeqCst) + 1
    }

    /// Whether a commit numbered `need` or later succeeded.
    pub(crate) fn done_since(&self, need: u64) -> bool {
        self.done.load(Ordering::SeqCst) >= need
    }

    /// Whether a commit numbered `need` or later left `name` clean.
    pub(crate) fn clean_since(&self, name: &str, need: u64) -> bool {
        self.clean_at.lock().get(name).is_some_and(|&id| id >= need)
    }

    /// Note that commit `id` left each of `names` clean (durably).
    pub(crate) fn note_clean(&self, id: u64, names: &[DatasetName]) {
        let mut c = self.clean_at.lock();
        for n in names {
            let e = c.entry(n.clone()).or_insert(0);
            *e = (*e).max(id);
        }
    }
}

pub struct FileSystem<D: PoolDevice, R: Role> {
    pub dev: D,
    /// What this process may do with the pool (see `crate::role`), and the
    /// state only that role has.
    pub(crate) role: R,
    /// Read (or written, by `format`) before the value is built, and fixed
    /// from then on.
    superblock: Superblock,
    /// Last committed uberblock. The open TXG is always `uberblock.txg + 1`.
    pub(crate) uberblock: Arc<Mutex<Uberblock>>,
    pub layout: MetaslabLayout,
    pub metaslabs: Arc<Vec<Arc<RwLock<MetaslabState>>>>,
    /// The object table, with the open TXG's changes (see `crate::inode`).
    pub(crate) objects: Arc<ObjTree>,
    /// The dataset directory's object number (from the uberblock; fixed
    /// once formatted).
    pub(crate) datasets_obj: Arc<AtomicU64>,
    /// The default posix dataset's root directory (from the dataset
    /// directory; fixed once formatted).
    pub(crate) root_dir: Arc<AtomicU64>,
    /// Open copy-on-write volumes and their dirty records.
    pub open_datasets: Arc<parking_lot::Mutex<HashMap<DatasetName, Arc<Dataset>>>>,
    /// Files open for writing at any offset (see `crate::open_file`).
    pub(crate) files: Arc<parking_lot::Mutex<HashMap<FileId, Arc<crate::open_file::OpenFile>>>>,
    commit_lock: Arc<Mutex<()>>,
    /// See `Uberblock::degraded`; persisted with every commit. The pool's
    /// `DiskSet::degraded`, shared.
    pub degraded: Arc<parking_lot::Mutex<Vec<Option<Txg>>>>,
    /// Per-disk missed-write counts already folded into `degraded`.
    pub(crate) miss_seen: Arc<parking_lot::Mutex<Vec<u64>>>,
    /// Record alignment in blocks (the pool's, or 1 for a plain device).
    pub(crate) align: u64,
    pub header: HeaderLayout,
    /// While non-zero, expired deferred frees are not made allocatable, so
    /// nothing a running scan may still rewrite can be reallocated.
    pub scan_hold: Arc<AtomicUsize>,
    /// One scrub/resilver at a time.
    pub(crate) scan_lock: Arc<Mutex<()>>,
    /// Serializes a writer's intent log appends (see `crate::zil`).
    /// Taken through `lock_log_io`, whose guard proves it held.
    pub(crate) log_io: Arc<Mutex<()>>,
    /// A volume's intent log is filling up: the background sync loop (see
    /// `crate::nbd::ensure_sync_loop`) folds early, so the next region is
    /// registered before flushes would have to fall back to a commit.
    pub fold_wanted: Arc<FoldWanted>,
    /// Snapshots read so far, by object number (see `crate::snapshot`).
    pub(crate) snap_trees: Arc<parking_lot::Mutex<HashMap<FileId, Arc<ObjTree>>>>,
}

impl<D: PoolDevice, R: Role> FileSystem<D, R> {
    /// A pool whose superblock and uberblock are already in hand (read by
    /// `load_with`, or about to be written by `format`): no value of this
    /// type exists without them (structural triage I-8). The metaslabs and
    /// the object table are filled in by the caller.
    fn new(dev: D, superblock: Superblock, uberblock: Uberblock, role: R) -> Self {
        let align = dev.pool().align();
        let disks = dev.pool().disks().len();
        let degraded = dev.pool().disks().degraded.clone();
        let layout = MetaslabLayout::from_superblock(&superblock);
        let datasets_obj = uberblock.datasets.get();
        FileSystem {
            dev,
            role,
            superblock,
            uberblock: Arc::new(Mutex::new(uberblock)),
            layout,
            metaslabs: Arc::new(Vec::new()),
            objects: Arc::new(ObjTree::new(
                BLOCK_SIZE,
                Sizing::Growable,
                0,
                TreeRoot {
                    ptr: None,
                    levels: 0,
                },
            )),
            datasets_obj: Arc::new(AtomicU64::new(datasets_obj)),
            root_dir: Arc::new(AtomicU64::new(0)),
            open_datasets: Arc::new(parking_lot::Mutex::new(HashMap::new())),
            files: Arc::new(parking_lot::Mutex::new(HashMap::new())),
            commit_lock: Arc::new(Mutex::new(())),
            degraded,
            miss_seen: Arc::new(parking_lot::Mutex::new(vec![0; disks])),
            align,
            header: HeaderLayout::new(align),
            scan_hold: Arc::new(AtomicUsize::new(0)),
            scan_lock: Arc::new(Mutex::new(())),
            log_io: Arc::new(Mutex::new(())),
            fold_wanted: Arc::new(FoldWanted::default()),
            snap_trees: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        }
    }

    /// Tell this process's remote disk clients how the pool is laid out, so
    /// each request carries its fencing domain's epoch.
    fn publish_fence_map(&self) {
        let pool = self.dev.pool();
        pool.disks().fence().set_map(crate::fence::FenceMap::new(
            pool.topology().clone(),
            self.layout,
        ));
    }

    /// Leaf disks of the pool underneath.
    pub fn disk_count(&self) -> usize {
        self.dev.pool().disks().len()
    }

    /// Every leaf disk of the pool, in order.
    pub fn disk_indexes(&self) -> impl Iterator<Item = PoolDiskIdx> + Clone + use<D, R> {
        self.dev.pool().disks().indexes()
    }

    /// Every disk's missed-write count right now.
    pub(crate) fn miss_counts(&self) -> Vec<u64> {
        let disks = self.dev.pool().disks();
        disks.indexes().map(|d| disks.miss_count(d)).collect()
    }

    /// Largest record, in blocks.
    pub fn max_record_blocks(&self) -> u64 {
        crate::vdev::max_record_blocks(self.align)
    }

    /// Round `blocks` up to whole aligned units.
    pub fn align_blocks(&self, blocks: u64) -> u64 {
        blocks.div_ceil(self.align) * self.align
    }

    pub fn superblock(&self) -> &Superblock {
        &self.superblock
    }

    /// The last committed uberblock (for a writer or a read-only open: the
    /// newest it has followed).
    pub async fn uberblock(&self) -> Uberblock {
        self.uberblock.lock().await.clone()
    }

    /// TXG that blocks written right now belong to.
    pub async fn open_txg(&self) -> Txg {
        self.uberblock.lock().await.txg.next()
    }

    /// The object table at `root`.
    pub(crate) fn table_tree(&self, root: TreeRoot) -> ObjTree {
        ObjTree::new(self.table_blksz(), Sizing::Growable, 0, root)
    }

    /// Object `id`'s dnode in the object table at `root` (None: missing or
    /// unreadable).
    async fn dnode_in(&self, table: &ObjTree, id: FileId) -> Option<Dnode> {
        let buf = self
            .object_record(table, id.get() / crate::inode::DNODES_PER_LEAF)
            .await
            .ok()??;
        let slots = crate::inode::decode_leaf(&buf).ok()?;
        slots
            .get((id.get() % crate::inode::DNODES_PER_LEAF) as usize)
            .cloned()
            .flatten()
    }

    /// Whether `uber`'s dataset directory and root directory read.
    async fn root_readable(&self, uber: &Uberblock) -> bool {
        let table = self.table_tree(uber.objects.clone());
        let Some(ds) = self.dnode_in(&table, uber.datasets).await else {
            return false;
        };
        let Ok(index) = self.read_datasets(&ds).await else {
            return false;
        };
        let Ok(root) = Self::default_root(&index) else {
            return false;
        };
        let Some(dir) = self.dnode_in(&table, root).await else {
            return false;
        };
        self.read_dir(&dir).await.is_ok()
    }

    /// Open the pool as role `R`, possibly at an older committed state.
    /// Nothing is written: a rewind (an uberblock older than the newest)
    /// comes back as a [`Rewound`], which only a committer acts on
    /// (`settle_rewind`); any other role just reads the older state.
    pub(crate) async fn open(
        dev: D,
        rewind: Rewind,
        role: R,
    ) -> Result<(Self, Option<Rewound>), FileSystemError> {
        // The superblock and the uberblock ring are read, and checked,
        // before there is a pool value: one that exists is loaded.
        // Written to several mirror blocks, each with its copies or parity:
        // the first good one anywhere (see `probe_superblock_of`).
        let superblock = match probe_superblock_of(&dev).await {
            Ok(Some(sb)) => sb,
            Ok(None) => {
                tracing::warn!("superblock: no copy is a raidish superblock");
                return Err(FileSystemError::NotFormatted);
            }
            Err(Unreadable) => {
                tracing::warn!("superblock: no copy could be read");
                return Err(FileSystemError::NotFormatted);
            }
        };
        let pool = dev.pool();
        if superblock.align != pool.align() {
            return Err(FileSystemError::TopologyMismatch(format!(
                "pool is aligned to {} blocks, configured layout to {}",
                superblock.align,
                pool.align()
            )));
        }
        if superblock.topology != *pool.topology() {
            return Err(FileSystemError::TopologyMismatch(format!(
                "pool was formatted as {}, configured as {}",
                superblock.topology.summary(),
                pool.topology().summary()
            )));
        }
        let ring = uberblock_ring_of(&dev).await;
        // A superblock with no uberblock: a format that didn't finish.
        let Some(newest) = ring.first().cloned() else {
            tracing::warn!("uberblock ring: no valid uberblock");
            return Err(FileSystemError::NotFormatted);
        };
        // The newest until a rewind target is chosen (which reads trees
        // from the pool, so needs it). The dataset directory is fixed once
        // formatted, so every TXG in the ring has the same one.
        let mut fs = Self::new(dev, superblock, newest.clone(), role);
        fs.publish_fence_map();

        let uber = match rewind {
            Rewind::None => newest.clone(),
            Rewind::Txg(t) => ring.iter().find(|u| u.txg == t).cloned().ok_or_else(|| {
                FileSystemError::InvalidArgument(format!(
                    "no valid uberblock for TXG {} (have: {:?})",
                    t,
                    ring.iter().map(|u| u.txg).collect::<Vec<_>>()
                ))
            })?,
            Rewind::Auto => fs.first_intact(&ring).await?,
            Rewind::Readable => {
                let mut pick = None;
                for u in &ring {
                    if fs.root_readable(u).await {
                        pick = Some(u.clone());
                        break;
                    }
                    tracing::warn!("rewind: TXG {}: root directory unreadable", u.txg);
                }
                pick.ok_or_else(|| {
                    FileSystemError::InvalidArgument("no uberblock with a readable root".into())
                })?
            }
        };
        let rewound = uber.txg < newest.txg;
        if rewound {
            tracing::info!(
                "rewind: opening TXG {} (newest is TXG {}; {} newer TXG(s) discarded)",
                uber.txg,
                newest.txg,
                ring.iter().filter(|u| u.txg > uber.txg).count()
            );
        }
        // A rewound pool's next TXG must be newer than everything in the
        // ring; it keeps the chosen tree.
        *fs.uberblock.lock().await = Uberblock {
            txg: newest.txg,
            ..uber.clone()
        };
        // Never hand out a number any TXG in the ring may have used, even
        // one a rewind discards.
        if let View::Committer(c) = fs.by_role() {
            c.role.next_object.store(
                ring.iter().map(|u| u.next_object).max().unwrap_or(1).max(1),
                Ordering::SeqCst,
            );
            // New blocks are born after everything in the ring, so after any
            // snapshot a previous committer took, whoever opens the pool
            // (H-3; see `raise_birth_floor`).
            c.role
                .birth_floor
                .fetch_max(newest.txg.next().get(), Ordering::SeqCst);
        }

        // Conservative: a disk degraded in any newer TXG stays degraded.
        let mut degraded = uber.degraded.clone();
        for u in ring.iter().filter(|u| u.txg > uber.txg) {
            for (d, since) in u.degraded.iter().enumerate() {
                if d < degraded.len()
                    && let Some(s) = since
                {
                    degraded[d] = Some(degraded[d].map_or(*s, |t| t.min(*s)));
                }
            }
        }
        degraded.resize(fs.disk_count(), None);
        *fs.degraded.lock() = degraded;
        *fs.miss_seen.lock() = fs.miss_counts();
        fs.adopt_disks().await;
        let (metaslabs, missing) = match fs.by_role() {
            View::Writer(_) => (fs.unloaded_metaslabs(), Vec::new()),
            _ => fs.load_metaslabs(uber.txg, !rewound).await?,
        };
        // A committer's rewind rebuilds them (`settle_rewind`).
        if !missing.is_empty() && !(rewound && matches!(fs.by_role(), View::Committer(_))) {
            tracing::warn!(
                "WARNING: {} metaslab(s) without a valid space map are treated as full; \
                 run `fsck --rebuild-spacemaps` to recover the space",
                missing.len()
            );
        }
        fs.metaslabs = Arc::new(
            metaslabs
                .into_iter()
                .map(|ms| Arc::new(RwLock::new(ms)))
                .collect(),
        );

        if let Some(p) = uber.objects.ptr.as_ref().filter(|p| p.birth_txg > uber.txg) {
            tracing::warn!(
                "WARNING: object table root born in TXG {} > uberblock TXG {}",
                p.birth_txg,
                uber.txg
            );
            return Err(FileSystemError::ChecksumMismatch);
        }
        fs.objects = Arc::new(fs.table_tree(uber.objects.clone()));
        // The dataset directory and the root directory must read.
        if uber.datasets != newest.datasets {
            return Err(FileSystemError::InvalidArgument(format!(
                "TXG {} names dataset directory {}, the newest TXG {}",
                uber.txg, uber.datasets, newest.datasets
            )));
        }
        let index = fs.datasets().await?;
        let root_id = Self::default_root(&index)?;
        let root = fs.read_dnode(root_id).await?;
        fs.read_dir(&root).await?;
        fs.root_dir.store(root_id.get(), Ordering::SeqCst);

        let rewound = rewound.then_some(Rewound {
            ring,
            txg: uber.txg,
        });
        Ok((fs, rewound))
    }

    /// The newest uberblock of `ring` whose whole tree verifies.
    async fn first_intact(&self, ring: &[Uberblock]) -> Result<Uberblock, FileSystemError> {
        for u in ring {
            if u.objects.ptr.as_ref().is_some_and(|p| p.birth_txg > u.txg) {
                tracing::warn!("rewind: TXG {}: root newer than its uberblock", u.txg);
                continue;
            }
            let walk = self.verify_tree(&u.objects).await;
            if walk.errors.is_empty() {
                return Ok(u.clone());
            }
            tracing::warn!(
                "rewind: TXG {} has {} damaged record(s), e.g. {}",
                u.txg,
                walk.errors.len(),
                walk.errors[0]
            );
        }
        Err(FileSystemError::InvalidArgument(
            "rewind: no uberblock in the ring has an intact tree".into(),
        ))
    }

    /// Every valid uberblock in the ring, newest first (one per TXG).
    pub async fn uberblock_ring(&self) -> Vec<Uberblock> {
        self.read_uberblock_ring().await
    }

    /// Read a file's contents.
    pub async fn read_file(&self, path: &Path) -> Result<Vec<u8>, FileSystemError> {
        let (_, dnode) = self.stat_file(path).await?;
        self.read_tree(&dnode.tree, dnode.blksz as usize, dnode.size)
            .await
    }

    /// List directory contents
    pub async fn ls(&self, path: &Path) -> Result<FileIndex, FileSystemError> {
        let (_, _, index) = self
            .resolve_dir(&crate::inode::path_components(path))
            .await?;
        Ok(index)
    }

    // ---- by object number (what NFS speaks) ----

    /// Entry `name` of directory `dir`: its number and dnode (None: no such
    /// entry).
    pub async fn lookup_in(
        &self,
        dir: FileId,
        name: &str,
    ) -> Result<Option<(FileId, Dnode)>, FileSystemError> {
        match self.lookup_at(dir, name).await?.entry {
            Some(e) => Ok(Some((e.id, self.read_dnode(e.id).await?))),
            None => Ok(None),
        }
    }

    /// Start a metadata transaction (see `crate::tx`): excludes commits
    /// (and other metadata operations) until dropped, so no commit can
    /// capture a half-done operation, and undoes one that fails. Finish
    /// with `commit_locked`.
    pub async fn begin_tx(&self) -> crate::tx::Tx {
        crate::tx::Tx::begin(
            &self.commit_lock,
            self.objects.clone(),
            self.metaslabs.clone(),
            self.layout,
            self.scan_hold.clone(),
            self.uberblock.clone(),
        )
        .await
    }

    /// Mark the disks a writer reports `missed` (by pool index) as
    /// degraded since `since`. Indexes come off the wire: one that names no
    /// disk of this pool is ignored, not trusted.
    pub(crate) fn mark_missed(&self, missed: &[usize], since: Txg) {
        for &d in missed {
            match PoolDiskIdx::new(d).filter(|d| d.as_usize() < self.disk_count()) {
                Some(d) => self.mark_degraded(d, since),
                None => tracing::warn!(
                    "a writer reported missed writes on disk {}: no such disk",
                    d
                ),
            }
        }
    }

    /// Mark `disk` as needing everything from TXG `since` (persisted at the
    /// next commit).
    pub fn mark_degraded(&self, disk: PoolDiskIdx, since: Txg) {
        let mut degraded = self.degraded.lock();
        let d = disk.as_usize();
        degraded[d] = Some(degraded[d].map_or(since, |t| t.min(since)));
        if let View::Committer(fs) = self.by_role() {
            fs.role.degraded_marks.lock()[d] += 1;
        }
    }

    /// Per disk: have writes failed since the last commit folded them into
    /// `degraded`?
    pub fn unaccounted_misses(&self) -> Vec<bool> {
        let seen = self.miss_seen.lock();
        self.miss_counts()
            .iter()
            .zip(seen.iter())
            .map(|(now, seen)| now != seen)
            .collect()
    }

    pub fn degraded_disks(&self) -> Vec<Option<Txg>> {
        self.degraded.lock().clone()
    }

    /// The label this pool expects on member `disk`.
    fn expected_label(&self, disk: PoolDiskIdx) -> DiskLabel {
        DiskLabel {
            pool_guid: self.superblock.pool_guid,
            disk_index: disk.as_usize() as u8,
            disk_guid: 0,
        }
    }

    /// Compare member `disk`'s label with the pool.
    pub async fn check_disk_label(&self, disk: PoolDiskIdx) -> LabelState {
        let pool = self.dev.pool();
        let want = self.expected_label(disk);
        let mut readable = false;
        for copy in 0..crate::disks::DISK_LABEL_BLOCKS {
            let mut buf = [0u8; BLOCK_SIZE];
            if pool.disks().read_label(disk, copy, &mut buf).await.is_err() {
                continue;
            }
            readable = true;
            if let Ok((_, len)) = parse_label(&buf)
                && let Ok(label) = bincode::deserialize::<DiskLabel>(
                    &buf[BLOCK_HEADER_SIZE..BLOCK_HEADER_SIZE + len],
                )
                && label.pool_guid == want.pool_guid
                && label.disk_index == want.disk_index
            {
                return LabelState::Ok;
            }
        }
        if readable {
            LabelState::Foreign
        } else {
            LabelState::Offline
        }
    }

    /// Write member `disk`'s label (both copies).
    pub(crate) async fn write_disk_label(&self, disk: PoolDiskIdx) -> Result<(), FileSystemError> {
        let pool = self.dev.pool();
        let mut label = self.expected_label(disk);
        label.disk_guid = new_guid(disk.as_usize() as u64);
        let payload = bincode::serialize(&label)?;
        let txg = self.uberblock().await.txg;
        let mut buf = [0u8; BLOCK_SIZE];
        self.prepare_block_buffer(txg, &payload, &mut buf)?;
        for copy in 0..crate::disks::DISK_LABEL_BLOCKS {
            pool.disks().write_label(disk, copy, &buf).await?;
        }
        pool.disks().flush_disk(disk).await?;
        Ok(())
    }

    /// Check every member's label (at load, or when a disk reconnects): a
    /// foreign disk is fenced (no reads) and needs a full resilver.
    pub(crate) async fn adopt_disks(&self) {
        for d in self.disk_indexes() {
            self.adopt_disk(d).await;
        }
    }

    pub async fn adopt_disk(&self, d: PoolDiskIdx) -> LabelState {
        let state = self.check_disk_label(d).await;
        let pool = self.dev.pool();
        match state {
            LabelState::Ok => {}
            // Whatever it misses from now on is counted as failed writes.
            LabelState::Offline => tracing::warn!("disk {} is offline", d),
            LabelState::Foreign => {
                tracing::warn!(
                    "disk {} has no label for this pool (new or replaced?); fencing it until resilvered",
                    d
                );
                pool.disks().set_fenced(d, true);
                self.mark_degraded(d, Txg::ZERO);
            }
        }
        state
    }

    /// Overwrite the ring slot holding TXG `txg` with an invalid (zero-magic)
    /// uberblock, so it can't be imported any more. The tombstone is a
    /// label of TXG `at` (the rewind's commit, above everything discarded):
    /// a stale copy of the discarded uberblock on a disk that missed this
    /// is older, so label repair rewrites it with the tombstone, never the
    /// other way round (audit D3).
    async fn invalidate_uberblock_slot(&self, txg: Txg, at: Txg) -> Result<(), FileSystemError> {
        let slot_blocks = self.header.uberblock_slot_blocks;
        let base_lba = self.header.uberblock_start + txg.slot(UBERBLOCK_SLOTS) * slot_blocks;
        let blank = Uberblock::blank();
        let mut buf = [0u8; BLOCK_SIZE];
        self.prepare_block_buffer(at, &bincode::serialize(&blank)?, &mut buf)?;
        for copy in 0..slot_blocks {
            self.dev.write_block(base_lba + copy, &buf).await?;
        }
        Ok(())
    }

    /// Write a raw payload tagged with the open TXG.
    pub(crate) async fn write_raw_block_checked_txg(
        &self,
        lba: PoolLba,
        data: &[u8],
    ) -> Result<(), FileSystemError> {
        let txg = self.open_txg().await;
        self.write_raw_block_txg(lba, txg, data).await
    }

    /// Write a raw payload tagged with an explicit TXG.
    pub(crate) async fn write_raw_block_txg(
        &self,
        lba: PoolLba,
        txg: Txg,
        data: &[u8],
    ) -> Result<(), FileSystemError> {
        let mut block_buf = [0u8; BLOCK_SIZE];
        self.prepare_block_buffer(txg, data, &mut block_buf)?;
        self.dev.write_block(lba, &block_buf).await?;
        Ok(())
    }

    pub(crate) async fn write_block_checked_txg<T: Serialize>(
        &self,
        lba: PoolLba,
        value: &T,
    ) -> Result<(), FileSystemError> {
        let payload = bincode::serialize(value)?;
        assert!(payload.len() <= BLOCK_PAYLOAD_SIZE);
        self.write_raw_block_checked_txg(lba, &payload).await
    }

    fn prepare_block_buffer(
        &self,
        txg: Txg,
        data: &[u8],
        buf: &mut [u8; BLOCK_SIZE],
    ) -> Result<(), FileSystemError> {
        let checksum = label_checksum(txg, data);
        let header = BlockHeader {
            magic: LABEL_MAGIC,
            txg,
            checksum,
            payload_len: data.len() as u32,
        };
        buf.fill(0);
        let header_bytes = bincode::serialize(&header)?;
        buf[..header_bytes.len()].copy_from_slice(&header_bytes);
        buf[BLOCK_HEADER_SIZE..BLOCK_HEADER_SIZE + data.len()].copy_from_slice(data);
        Ok(())
    }

    /// Every valid uberblock version found in the ring, newest first.
    pub(crate) async fn read_uberblock_ring(&self) -> Vec<Uberblock> {
        uberblock_ring_of(&self.dev).await
    }
}

impl<D: PoolDevice> FileSystem<D, ReadOnly> {
    /// Open without ever writing to the device (inspection tools, or reading
    /// a pool another process is serving). Damaged blocks are still healed in
    /// memory for the caller, just not repaired on disk.
    pub async fn load_readonly(dev: D) -> Result<Self, FileSystemError> {
        Self::load_readonly_with(dev, Rewind::None).await
    }

    /// `load_readonly`, at an older committed state (nothing is written:
    /// a rewound read-only open only reads that state).
    pub async fn load_readonly_with(dev: D, rewind: Rewind) -> Result<Self, FileSystemError> {
        Ok(Self::open(dev, rewind, ReadOnly).await?.0)
    }
}

#[cfg(test)]
#[path = "../tests/fs_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "../tests/crash_tests.rs"]
mod crash_tests;
