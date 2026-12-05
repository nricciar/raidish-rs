//! What only the committer does: snapshots' TXG floor, commits, repair.

use super::*;

impl<D: PoolDevice> FileSystem<D, Committer> {
    /// From now on, commits must stamp every new block with TXG `txg` or
    /// later. A snapshot taken at TXG `t` raises it to `t + 1`, so every
    /// block a later commit adds is born after the snapshot (and a block's
    /// birth says whether a snapshot has it). Writers whose blocks are
    /// stamped lower (their view of the TXG lags) are told to restamp.
    pub fn raise_birth_floor(&self, txg: Txg) {
        self.role.birth_floor.fetch_max(txg.get(), Ordering::SeqCst);
    }

    pub fn birth_floor(&self) -> Txg {
        Txg::from_raw(self.role.birth_floor.load(Ordering::SeqCst))
    }

    /// Whether an uberblock write failed after its first copy was started
    /// (see `uberblock_in_doubt`): this pool commits nothing more.
    pub fn uberblock_in_doubt(&self) -> bool {
        self.role.uberblock_in_doubt.load(Ordering::SeqCst)
    }

    /// Fold missed writes since the last commit into `degraded`. A miss seen
    /// now happened during TXG `txg` or late in `txg - 1` (the previous
    /// commit's uberblock write), so the disk needs everything from `txg - 1`.
    pub(super) fn account_misses(&self, txg: Txg) -> Vec<Option<Txg>> {
        let mut degraded = self.degraded.lock();
        let disks = self.dev.pool().disks();
        let mut seen = self.miss_seen.lock();
        for disk in disks.indexes() {
            let (count, d) = (disks.miss_count(disk), disk.as_usize());
            if count != seen[d] {
                seen[d] = count;
                let since = txg.prev();
                if degraded[d].is_none() {
                    tracing::warn!("disk {} missed writes; degraded since TXG {}", d, since);
                }
                degraded[d] = Some(degraded[d].map_or(since, |t| t.min(since)));
                self.role.degraded_marks.lock()[d] += 1;
            }
        }
        degraded.clone()
    }

    /// `disk` has everything (a resilver found it so): persisted at the
    /// next commit. Only under the tx, so no commit or label write can come
    /// between the check that allowed it and the clear, and only if `disk`
    /// hasn't been marked since `mark` (`degraded_mark`, taken when the scan
    /// began): a mark since is a miss the scan didn't see, such as a
    /// writer's (audit D4). `misses`: its miss count then (see
    /// `DiskSet::caught_up`). Whether it was cleared.
    pub(crate) fn clear_degraded(
        &self,
        _tx: &crate::tx::Tx,
        disk: PoolDiskIdx,
        mark: u64,
        misses: u64,
    ) -> bool {
        let mut degraded = self.degraded.lock();
        if self.role.degraded_marks.lock()[disk.as_usize()] != mark {
            return false;
        }
        degraded[disk.as_usize()] = None;
        self.dev.pool().disks().caught_up(disk, misses);
        true
    }

    /// How many times `disk` has been marked (see `clear_degraded`).
    pub(crate) fn degraded_mark(&self, disk: PoolDiskIdx) -> u64 {
        let _degraded = self.degraded.lock();
        self.role.degraded_marks.lock()[disk.as_usize()]
    }

    /// The committer's commit (see `commit_locked`): sync what's dirty,
    /// write the space maps and the uberblock.
    pub(super) async fn commit_local(
        &self,
        tx: &mut crate::tx::Tx,
    ) -> Result<Txg, FileSystemError> {
        if self.uberblock_in_doubt() {
            return Err(FileSystemError::Unavailable(
                "an uberblock write failed partway: reopen the pool to commit again".into(),
            ));
        }
        let id = self.role.commits.begin();

        let mut span = crate::trace::Span::new("commit");
        let txg = self.open_txg().await;
        // Volumes sync all-or-nothing each, so whatever did sync is safe to
        // commit; a failure is reported after the TXG is durable.
        let (clean, volumes) = self.sync_datasets_noting(tx).await;
        let files = self.sync_files(tx).await;
        let volumes = volumes.and(files);
        span.mark("objects");
        // Then the object table, which now points at every new tree.
        self.sync_table(tx).await?;
        span.mark("table");
        let root = self.objects.root();

        // From here what the commit takes is carried in `tx` (I-1): given
        // up on, the tx settles it before the commit lock goes.
        self.sync_metaslabs(tx, txg).await?;
        span.mark("metaslabs");

        // Everything the uberblock points at must be durable before recording
        // degraded disks and writing the uberblock (H-1): a disk that took
        // writes into volatile cache and fails this flush is marked degraded
        // in this same TXG's uberblock.
        self.dev.flush().await?;
        span.mark("flush");

        // The uberblock-carrying flush below is the last write of this TXG;
        // misses from it are caught by the next commit (as `txg`).
        let degraded = self.account_misses(txg);
        let written = self.write_uberblock(txg, root, degraded).await;
        span.mark("uberblock");
        match written {
            Ok(uberblock) => {
                tx.landed(uberblock);
                tx.settle_commit().await;
                self.role.commits.note_clean(id, &clean);
                span.mark("finish");
                if volumes.is_ok() {
                    self.role.commits.finished(id);
                }
                volumes.map(|_| txg)
            }
            Err(e) => {
                tx.settle_commit().await;
                Err(e)
            }
        }
    }

    /// Format file system
    pub async fn format(dev: D, total_blocks: u64) -> Result<Self, FileSystemError> {
        // Both are values before the pool is: written below, before
        // anything else can use the pool.
        let align = dev.pool().align();
        let header = HeaderLayout::new(align);
        let layout = MetaslabLayout::compute(total_blocks, header.spacemap_start.get(), align);
        let superblock = Superblock {
            magic: FS_ID,
            block_size: BLOCK_SIZE as u32,
            total_blocks,
            metaslab_count: layout.metaslab_count,
            metaslab_size_blocks: layout.metaslab_size_blocks,
            spacemap_start: layout.spacemap_start,
            spacemap_slot_blocks: layout.spacemap_slot_blocks,
            data_start: layout.data_start,
            pool_guid: new_guid(total_blocks),
            align,
            topology: dev.pool().topology().clone(),
        };
        // In-memory TXG 0; everything written by format belongs to TXG 1.
        let zero_uber = Uberblock {
            degraded: vec![None; dev.pool().disks().len()],
            next_object: 1,
            ..Uberblock::blank()
        };
        let role = Committer::new(dev.pool().disks().len());
        let mut fs = Self::new(dev, superblock.clone(), zero_uber.clone(), role);
        // Disks that failed during format must not count as missed writes
        // from before the pool existed; they are marked degraded below.
        *fs.miss_seen.lock() = fs.miss_counts();
        for slot in 0..header.uberblock_blocks() {
            fs.write_block_checked_txg(header.uberblock_start + slot, &zero_uber)
                .await?;
        }
        for mirror_idx in 0..header.superblock_blocks {
            fs.write_block_checked_txg(SUPERBLOCK_LBA + mirror_idx, &superblock)
                .await?;
        }
        fs.publish_fence_map();
        for d in fs.disk_indexes() {
            if fs.write_disk_label(d).await.is_err() {
                tracing::warn!("format: disk {} label write failed; marking it degraded", d);
                fs.degraded.lock()[d.as_usize()] = Some(Txg::ZERO);
            }
        }

        // Metaslabs start dirty, so the first commit writes slot A for each.
        let metaslabs = (0..layout.metaslab_count as usize)
            .map(|i| {
                Arc::new(RwLock::new(MetaslabState::new_empty(
                    layout.metaslab_start(i),
                    layout.metaslab_size_blocks,
                    layout.align,
                )))
            })
            .collect();
        fs.metaslabs = Arc::new(metaslabs);

        fs.objects = Arc::new(fs.table_tree(TreeRoot {
            ptr: None,
            levels: 0,
        }));
        // (After the table and metaslabs are in place: a tx journals into
        // the ones it began with.)
        let mut tx = fs.begin_tx().await;
        let tx = &mut tx;
        // The dataset directory, and the default posix dataset's root.
        let datasets = fs.alloc_object();
        fs.datasets_obj.store(datasets.get(), Ordering::SeqCst);
        fs.write_dnode(tx, datasets, Some(Dnode::datasets(fs.file_blksz())))
            .await?;
        let root = fs.alloc_object();
        let mut dir = Dnode::directory(fs.file_blksz());
        dir.parent = Some(root);
        fs.write_dnode(tx, root, Some(dir)).await?;
        let mut index = DatasetIndex::default();
        index.datasets.insert(
            DEFAULT_FS.to_string(),
            DatasetEntry {
                root,
                format: DatasetFormat::Posix,
                guid: new_guid(root.get()),
                created_txg: Txg::from_raw(1),
                created_ms: now_ms(),
            },
        );
        fs.write_datasets(tx, &index).await?;
        fs.root_dir.store(root.get(), Ordering::SeqCst);
        fs.commit_locked(tx).await?;
        tx.applied();

        Ok(fs)
    }

    /// Read file system headers and load root file index
    pub async fn load(dev: D) -> Result<Self, FileSystemError> {
        Self::load_with(dev, LoadOptions::default()).await
    }

    /// Open the pool, possibly at an older committed state (`opts.rewind`):
    /// see `open`.
    pub async fn load_with(dev: D, opts: LoadOptions) -> Result<Self, FileSystemError> {
        let role = Committer::new(dev.pool().disks().len());
        let (fs, rewound) = Self::open(dev, opts.rewind, role).await?;
        if let Some(r) = rewound {
            fs.settle_rewind(r).await?;
        }
        Ok(fs)
    }

    /// Make a rewound open permanent: rebuild the space maps from the
    /// chosen tree (which frees whatever the abandoned TXGs wrote) and
    /// commit right away with a TXG newer than any in the ring, so the
    /// abandoned uberblocks can never win a later import.
    pub(super) async fn settle_rewind(&self, r: Rewound) -> Result<(), FileSystemError> {
        let older: Vec<TreeRoot> = r
            .ring
            .iter()
            .filter(|u| u.txg < r.txg)
            .map(|u| u.objects.clone())
            .collect();
        let mut tx = self.begin_tx().await;
        let tx = &mut tx;
        // Never forced: freeing what an unreadable part of the chosen
        // tree references would destroy data salvage could still get.
        let report = self
            .rebuild_spacemaps_locked(&older, false)
            .await
            .map_err(|e| {
                FileSystemError::InvalidArgument(format!(
                    "rewind to TXG {} refused: {} (open it read-only to salvage)",
                    r.txg, e
                ))
            })?;
        tracing::info!("rewind: {}", report);
        // Committed above every discarded TXG (audit D3): a disk that
        // missed the rewind (degraded, offline) still has their
        // uberblocks, and newest-wins must never pick one again; nor
        // may a copy of one outrank the tombstones below in a repair.
        if let Some(newest) = r.ring.iter().map(|u| u.txg).max() {
            {
                let mut u = self.uberblock.lock().await;
                u.txg = u.txg.max(newest);
            }
            // Nor may this commit's space maps overwrite the slots `newest`
            // relies on, until its uberblock has replaced it (D6).
            self.guard_newest_slots(newest).await;
        }
        let txg = self.commit_locked(tx).await?;
        tracing::info!("rewind: committed as TXG {}", txg);
        // The discarded TXGs must never be imported again: their space
        // is free now and about to be reused.
        for u in r
            .ring
            .iter()
            .filter(|u| u.txg > r.txg && u.txg.slot(UBERBLOCK_SLOTS) != txg.slot(UBERBLOCK_SLOTS))
        {
            if let Err(e) = self.invalidate_uberblock_slot(u.txg, txg).await {
                tracing::warn!(
                    "WARNING: rewind: could not erase discarded TXG {}: {}",
                    u.txg,
                    e
                );
            }
        }
        self.dev.flush().await?;
        Ok(())
    }

    pub(super) async fn write_uberblock(
        &self,
        txg: Txg,
        objects: TreeRoot,
        degraded: Vec<Option<Txg>>,
    ) -> Result<Uberblock, FileSystemError> {
        // Caller (`commit_local`) already flushed data and space maps before
        // snapshotting `degraded` (H-1).
        let uberblock = Uberblock {
            magic: UBERBLOCK_MAGIC,
            version: UBERBLOCK_VERSION,
            txg,
            timestamp: chrono::Utc::now().timestamp_millis() as u64,
            objects,
            degraded,
            next_object: self.role.next_object.load(Ordering::SeqCst),
            datasets: self.datasets_object(),
        };

        // Rotate through the ring; one copy per block of the slot.
        let slot_blocks = self.header.uberblock_slot_blocks;
        let base_lba = self.header.uberblock_start + txg.slot(UBERBLOCK_SLOTS) * slot_blocks;

        let payload = bincode::serialize(&uberblock)?;
        assert!(payload.len() <= BLOCK_PAYLOAD_SIZE);

        let mut block_buf = [0u8; BLOCK_SIZE];
        self.prepare_block_buffer(txg, &payload, &mut block_buf)?;

        // Up to here a failure leaves no trace of `txg` anywhere an import
        // looks: the space-map slots it wrote aren't named by any
        // uberblock, so a retry may rewrite them. From the first copy on,
        // `txg` may be on disk (see `uberblock_in_doubt`). Cleared only on
        // success, so a cancelled write leaves it set too.
        self.role.uberblock_in_doubt.store(true, Ordering::SeqCst);
        for copy in 0..slot_blocks {
            self.dev.write_block(base_lba + copy, &block_buf).await?;
        }

        self.dev.flush().await?;
        self.role.uberblock_in_doubt.store(false, Ordering::SeqCst);

        Ok(uberblock)
    }

    /// A new pool-wide object number. Only the process that commits the
    /// pool (the committer, or a standalone pool holder) hands them out.
    pub(crate) fn alloc_object(&self) -> FileId {
        FileId::from_raw(self.role.next_object.fetch_add(1, Ordering::SeqCst))
    }

    /// `mkdir` under `begin_tx`, without committing (the committer applies
    /// writers' mkdirs this way). An existing directory is fine.
    pub(crate) async fn mkdir_locked(
        &self,
        tx: &mut crate::tx::Tx,
        path: &Path,
    ) -> Result<FileId, FileSystemError> {
        let l = self.lookup(path).await?;
        if let Some(e) = l.entry {
            if e.kind != crate::inode::ObjType::Directory {
                return Err(FileSystemError::NotADirectory);
            }
            return Ok(e.id);
        }
        self.link_new(tx, l, Dnode::directory(self.file_blksz()))
            .await
    }

    /// `remove_at` under `begin_tx`, without committing.
    pub(crate) async fn remove_at_locked(
        &self,
        tx: &mut crate::tx::Tx,
        dir: FileId,
        name: &str,
    ) -> Result<FileId, FileSystemError> {
        let l = self.lookup_at(dir, name).await?;
        let entry = l.entry.ok_or(FileSystemError::FileNotFound)?;
        let id = self.unlink(tx, l).await?;
        // Only once it's gone (this can't be undone); no sync can run
        // before this, under the tx.
        self.discard_file(entry.id);
        Ok(id)
    }

    /// `delete` under `begin_tx`, without committing.
    pub async fn delete_locked(
        &self,
        tx: &mut crate::tx::Tx,
        path: &Path,
    ) -> Result<FileId, FileSystemError> {
        let l = self.lookup(path).await?;
        let entry = l.entry.ok_or(FileSystemError::FileNotFound)?;
        let id = self.unlink(tx, l).await?;
        // Only once it's gone (this can't be undone); no sync can run
        // before this, under the tx.
        self.discard_file(entry.id);
        Ok(id)
    }

    /// Write the object table's changed records into the open TXG. On
    /// failure they stay dirty and nothing visible changes.
    pub(super) async fn sync_table(&self, tx: &mut crate::tx::Tx) -> Result<(), FileSystemError> {
        let Some(taken) = self.objects.begin_sync() else {
            return Ok(());
        };
        // Given up on before the new root is in, the records go back to
        // dirty, not lost with the sync (I-1).
        let mut unfinished = crate::dataset::EndSyncOnDrop {
            obj: &self.objects,
            taken: Some(taken.clone()),
        };
        let (mut allocated, mut replaced) = (Vec::new(), Vec::new());
        match self
            .build_tree(&self.objects, &taken, &mut allocated, &mut replaced)
            .await
        {
            Ok(root) => {
                unfinished.taken = None;
                self.objects.set_root(root);
                self.objects.end_sync(&taken, Some(&taken));
                // What the new table no longer references is freed, the
                // rest of it as unsettled if this is given up on partway:
                // on a pool that commits, the same thing (I-1).
                let mut left = crate::object::Unsettled::all(self, &mut replaced);
                while let Some(p) = left.ptrs.last().cloned() {
                    self.free_record(tx, &p).await?;
                    left.ptrs.pop();
                }
                left.disarm();
                Ok(())
            }
            Err(e) => {
                self.release_ptrs(&allocated).await;
                drop(unfinished);
                Err(e)
            }
        }
    }
}
