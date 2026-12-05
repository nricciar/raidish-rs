//! Namespace changes, on a pool this process may change (committer or writer).

use super::*;

impl<D: PoolDevice, R: Mutable> FileSystem<D, R> {
    pub async fn mkdir(&self, path: &Path) -> Result<FileId, FileSystemError> {
        let fs = match self.mutable() {
            MutView::Writer(fs) => {
                return fs.writer_mkdir(path).await;
            }
            MutView::Committer(fs) => fs,
        };
        let mut tx = fs.begin_tx().await;
        let tx = &mut tx;
        let r = fs.mkdir_locked(tx, path).await;
        let id = tx.check(r).await?;
        fs.commit_locked(tx).await?;
        Ok(id)
    }

    /// Create or replace a file with `data`. On a pool this process
    /// commits, it is one transaction: no commit sees it half done.
    pub async fn write_file(&self, path: &Path, data: &[u8]) -> Result<FileId, FileSystemError> {
        let fs = match self.mutable() {
            MutView::Writer(fs) => {
                let mut f = fs.file_writer(path, None).await?;
                f.write(data).await?;
                return f.finish().await;
            }
            MutView::Committer(fs) => fs,
        };
        let mut tx = fs.begin_tx().await;
        let tx = &mut tx;
        let l = fs.lookup(path).await?;
        let current = fs.current_file(&l).await?;
        let blksz = fs.file_blksz();
        // The tx gives them back if the op fails or is dropped.
        let tree = {
            let mut allocs = tx.allocs();
            fs.write_tree(blksz as usize, data, &mut allocs.ptrs).await
        };
        let r = match tree {
            Ok(tree) => {
                fs.set_file_contents(tx, l, current, blksz, data.len() as u64, tree)
                    .await
            }
            Err(e) => Err(e),
        };
        let id = tx.check(r).await?;
        fs.commit_locked(tx).await?;
        Ok(id)
    }

    /// Delete a file or an empty directory.
    pub async fn delete(&self, path: &Path) -> Result<FileId, FileSystemError> {
        let fs = match self.mutable() {
            MutView::Writer(fs) => {
                return fs.writer_delete(path, None).await;
            }
            MutView::Committer(fs) => fs,
        };
        let mut tx = fs.begin_tx().await;
        let tx = &mut tx;
        let r = fs.delete_locked(tx, path).await;
        let id = tx.check(r).await?;
        fs.commit_locked(tx).await?;
        Ok(id)
    }

    /// Move `from` to `to` (see `rename_locked`). Returns the object's number.
    pub async fn rename(&self, from: &Path, to: &Path) -> Result<FileId, FileSystemError> {
        let fs = match self.mutable() {
            MutView::Writer(fs) => {
                return fs.writer_rename(from, to).await;
            }
            MutView::Committer(fs) => fs,
        };
        let mut tx = fs.begin_tx().await;
        let tx = &mut tx;
        let r = fs.rename_locked(tx, from, to).await;
        let (id, _) = tx.check(r).await?;
        fs.commit_locked(tx).await?;
        Ok(id)
    }

    /// Change `path`'s mode, owner or modification time.
    pub async fn set_attrs(
        &self,
        path: &Path,
        set: &crate::inode::SetAttrs,
    ) -> Result<FileId, FileSystemError> {
        let fs = match self.mutable() {
            MutView::Writer(fs) => {
                return fs.writer_set_attrs(path, set).await;
            }
            MutView::Committer(fs) => fs,
        };
        let mut tx = fs.begin_tx().await;
        let tx = &mut tx;
        let r = fs.set_attrs_locked(tx, path, set).await;
        let id = tx.check(r).await?;
        fs.commit_locked(tx).await?;
        Ok(id)
    }

    /// `remove_at`, on a writer under the file's `obj/<id>` lease if the
    /// caller holds it: without it, the committer refuses to remove a file
    /// someone holds that lease on, the caller included.
    pub async fn remove_at_leased(
        &self,
        dir: FileId,
        name: &str,
        lease: Option<crate::writer::ObjLease>,
    ) -> Result<FileId, FileSystemError> {
        let fs = match self.mutable() {
            MutView::Writer(fs) => {
                let _tx = fs.begin_tx().await;
                fs.reload_root_index().await?;
                let id = fs
                    .lookup_at(dir, name)
                    .await?
                    .entry
                    .ok_or(FileSystemError::FileNotFound)?
                    .id;
                let op = crate::writer::FsOp::RemoveAt {
                    dir,
                    name: name.to_string(),
                    id,
                };
                fs.writer_commit_fs(op, lease).await?;
                return Ok(id);
            }
            MutView::Committer(fs) => fs,
        };
        let mut tx = fs.begin_tx().await;
        let tx = &mut tx;
        let r = fs.remove_at_locked(tx, dir, name).await;
        let id = tx.check(r).await?;
        fs.commit_locked(tx).await?;
        Ok(id)
    }

    /// `rename_at`, on a writer under the `obj/<id>` lease of the file it
    /// replaces, if the caller holds it (see `remove_at_leased`).
    pub async fn rename_at_leased(
        &self,
        from_dir: FileId,
        from_name: &str,
        to_dir: FileId,
        to_name: &str,
        lease: Option<crate::writer::ObjLease>,
    ) -> Result<FileId, FileSystemError> {
        let fs = match self.mutable() {
            MutView::Writer(fs) => {
                let _tx = fs.begin_tx().await;
                fs.reload_root_index().await?;
                let id = fs
                    .lookup_at(from_dir, from_name)
                    .await?
                    .entry
                    .ok_or(FileSystemError::FileNotFound)?
                    .id;
                let op = crate::writer::FsOp::RenameAt {
                    from_dir,
                    from_name: from_name.to_string(),
                    to_dir,
                    to_name: to_name.to_string(),
                    id,
                };
                fs.writer_commit_fs(op, lease).await?;
                return Ok(id);
            }
            MutView::Committer(fs) => fs,
        };
        let mut tx = fs.begin_tx().await;
        let tx = &mut tx;
        let src = fs.lookup_at(from_dir, from_name).await?;
        let dst = fs.lookup_at(to_dir, to_name).await?;
        let r = fs.rename_at_locked(tx, src, dst).await;
        let (id, _) = tx.check(r).await?;
        fs.commit_locked(tx).await?;
        Ok(id)
    }

    /// Change object `id`'s mode, owner or modification time.
    pub async fn set_attrs_id(
        &self,
        id: FileId,
        set: &crate::inode::SetAttrs,
    ) -> Result<(), FileSystemError> {
        let fs = match self.mutable() {
            MutView::Writer(fs) => {
                let op = crate::writer::FsOp::SetAttrId {
                    id,
                    attrs: set.clone(),
                };
                fs.writer_commit_fs(op, None).await?;
                return Ok(());
            }
            MutView::Committer(fs) => fs,
        };
        let mut tx = fs.begin_tx().await;
        let tx = &mut tx;
        let r = fs.set_attrs_id_locked(tx, id, set).await;
        tx.check(r).await?;
        fs.commit_locked(tx).await?;
        Ok(())
    }

    pub(super) async fn commit_in(&self, tx: &mut crate::tx::Tx) -> Result<Txg, FileSystemError> {
        // A disk server refused our pool epoch: someone else commits the
        // pool now, and the vdev already failed whatever it refused. Write
        // nothing more (audit R2a).
        if self.dev.pool().disks().fence().is_stale() {
            return Err(FileSystemError::DiskError(
                crate::disk::DiskError::StaleEpoch,
            ));
        }
        match self.mutable() {
            MutView::Writer(fs) => {
                // A volume writer commits through the committer.
                let id = fs.role.commits.begin();
                let (r, clean) = fs.writer_commit(tx).await;
                // Each dataset's commit is durable once the committer took it.
                fs.role.commits.note_clean(id, &clean);
                if r.is_ok() {
                    fs.role.commits.finished(id);
                }
                r
            }
            MutView::Committer(fs) => fs.commit_local(tx).await,
        }
    }

    /// Remove entry `name` of `dir` (a directory must be empty).
    pub async fn remove_at(&self, dir: FileId, name: &str) -> Result<FileId, FileSystemError> {
        self.remove_at_leased(dir, name, None).await
    }

    /// Move entry `from_name` of `from_dir` to `to_name` in `to_dir` (see
    /// `rename_at_locked`). Returns the moved object's number.
    pub async fn rename_at(
        &self,
        from_dir: FileId,
        from_name: &str,
        to_dir: FileId,
        to_name: &str,
    ) -> Result<FileId, FileSystemError> {
        self.rename_at_leased(from_dir, from_name, to_dir, to_name, None)
            .await
    }

    /// Commit the open TXG under `tx`. What it takes stands, whether it
    /// succeeds or not (see `crate::tx`).
    pub async fn commit_locked(&self, tx: &mut crate::tx::Tx) -> Result<Txg, FileSystemError> {
        debug_assert!(tx.is_of(&self.commit_lock), "another pool's tx");
        tx.begin_commit();
        let r = self.commit_in(tx).await;
        // Normally settled already; a defensive no-op otherwise.
        tx.settle_commit().await;
        tx.end_commit();
        r
    }

    /// `sync` (None) or `sync_for` (Some).
    pub(crate) async fn sync_scoped(
        &self,
        only: Option<&DatasetName>,
    ) -> Result<(), FileSystemError> {
        let commits = self.role.commits();
        let need = commits.next();
        let covered =
            || commits.done_since(need) || only.is_some_and(|n| commits.clean_since(n, need));
        let mut tx = self.begin_tx().await;
        if covered() {
            return Ok(());
        }
        match self.commit_locked(&mut tx).await {
            Ok(_) => Ok(()),
            Err(_) if covered() => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Commit the open TXG:
    ///   1. write dirty metaslabs to their inactive space map slots
    ///   2. flush
    ///   3. write the uberblock for the TXG
    ///   4. flush
    ///
    /// Only after step 4 does in-memory state advance (active slots, deferred
    /// frees). On failure, the TXG stays open and can be retried.
    pub async fn commit_txg(&self) -> Result<Txg, FileSystemError> {
        let mut tx = self.begin_tx().await;
        self.commit_locked(&mut tx).await
    }

    /// Commit only if `still_needed()` holds once the commit lock is ours:
    /// callers that queued behind a commit which already did the work
    /// return without running another one.
    pub(crate) async fn commit_if(
        &self,
        still_needed: impl Fn() -> bool,
    ) -> Result<(), FileSystemError> {
        let mut tx = self.begin_tx().await;
        if still_needed() {
            self.commit_locked(&mut tx).await?;
        }
        Ok(())
    }

    /// Make every write completed before this call durable.
    ///
    /// Any commit that *starts* after this call covers those writes, so if
    /// one finished while we waited for the commit lock there's nothing left
    /// to do. Concurrent flushes (fsync storms, multi-queue NVMe) therefore
    /// share commits instead of each running one.
    pub async fn sync(&self) -> Result<(), FileSystemError> {
        self.sync_scoped(None).await
    }

    /// `sync` for dataset `name` alone: every write to it completed before
    /// this call is durable. Other datasets' failures in the same commit
    /// (one refused, out of space, its disk writes failing) don't fail it.
    pub async fn sync_for(&self, name: &DatasetName) -> Result<(), FileSystemError> {
        self.sync_scoped(Some(name)).await
    }

    /// Confirm that this process's `ds/<name>` lease is still provably fresh
    /// (on a writer; standalone/committer pools have no per-dataset writer
    /// lease). Used by btree services (`ServiceTree`, `EtcdStore`) so reads,
    /// no-op writes, and lease keep-alives refuse once the lease is no longer
    /// provably held (H-11).
    pub fn check_lease_fresh(&self, name: &DatasetName) -> Result<(), FileSystemError> {
        match self.mutable() {
            MutView::Committer(_) => Ok(()),
            MutView::Writer(w) => {
                if w.role.state.lease_fresh(name) {
                    Ok(())
                } else {
                    Err(FileSystemError::Unavailable(format!(
                        "can't confirm the lease on dataset '{}'",
                        name
                    )))
                }
            }
        }
    }

    /// Create file or directory `name` in `dir` (see `create_at_locked`).
    pub async fn create_at(
        &self,
        dir: FileId,
        name: &str,
        kind: crate::inode::ObjType,
        attrs: &crate::inode::SetAttrs,
        exclusive: Option<u64>,
    ) -> Result<FileId, FileSystemError> {
        let fs = match self.mutable() {
            MutView::Writer(fs) => {
                let op = crate::writer::FsOp::CreateAt {
                    dir,
                    name: name.to_string(),
                    kind,
                    attrs: attrs.clone(),
                    exclusive,
                };
                return Ok(fs.writer_commit_fs(op, None).await?.file_id);
            }
            MutView::Committer(fs) => fs,
        };
        let mut tx = fs.begin_tx().await;
        let tx = &mut tx;
        let r = fs
            .create_at_locked(tx, dir, name, kind, attrs, exclusive)
            .await;
        let (id, created) = tx.check(r).await?;
        if created {
            fs.commit_locked(tx).await?;
        }
        Ok(id)
    }
}
