use super::*;
use crate::role::CommitterFs;
use crate::test_util::{TOTAL_BLOCKS, TestPool};
use crate::types::Txg;
use crate::vdev::Pool;
use std::sync::Arc;

/// Alignment of the default test pool (raidz2: 3 data shards).
const ALIGN: u64 = crate::test_util::DATA_SHARDS as u64;
use std::path::{Path, PathBuf};

async fn free_map(fs: &CommitterFs<Pool>) -> Vec<BTreeMap<u64, u64>> {
    let mut out = Vec::new();
    for ms in fs.metaslabs.iter() {
        out.push(ms.read().await.free_extents.clone());
    }
    out
}

async fn total_free(fs: &CommitterFs<Pool>) -> (u64, u64) {
    let mut free = 0;
    let mut pending = 0;
    for ms in fs.metaslabs.iter() {
        let ms = ms.read().await;
        free += ms.free_blocks();
        pending += ms.pending_free_blocks();
    }
    (free, pending)
}

#[test]
fn layout_is_stripe_aligned_and_fits() {
    for total in [25_600u64, 500_000, 10_000_000, 100_000_000] {
        let l = MetaslabLayout::compute(total, crate::test_util::SPACEMAP_START, ALIGN);
        assert_eq!(l.metaslab_size_blocks % ALIGN, 0);
        assert_eq!(l.spacemap_slot_blocks % ALIGN, 0);
        assert_eq!(l.data_start % ALIGN, 0);
        assert!(l.metaslab_count > 0);
        assert!(l.data_start + l.metaslab_count * l.metaslab_size_blocks <= total);
        assert!(l.metaslab_size_blocks <= METASLAB_MAX_BLOCKS);
        // A slot must hold both bitmaps.
        let bitmap_bytes = l.metaslab_size_blocks.div_ceil(8);
        assert!(l.spacemap_slot_blocks * BLOCK_PAYLOAD_SIZE as u64 >= 2 * bitmap_bytes);
        // Slots of the last metaslab end where data begins.
        let last = l.slot_lba(l.metaslab_count as usize - 1, SPACEMAP_SLOTS - 1);
        assert_eq!(last.get() + l.spacemap_slot_blocks, l.data_start);
    }
}

#[test]
fn encode_decode_round_trip() {
    let start = 3000;
    let mut ms = MetaslabState::new_empty(start, 1026, ALIGN);
    let a = ms.take_aligned(30).unwrap();
    let b = ms.take_aligned(60).unwrap();
    let c = ms.take_aligned(9).unwrap();
    ms.freeing.push(b);
    ms.deferred.push_back((Txg::from_raw(7), vec![c]));

    let bytes = ms.encode();
    let decoded = MetaslabState::decode(start, 1026, ALIGN, &bytes, Txg::from_raw(42));

    assert_eq!(decoded.free_extents, ms.free_extents);
    // freeing + deferred both come back as deferred, released at the given TXG.
    assert_eq!(decoded.deferred.len(), 1);
    let (release, extents) = &decoded.deferred[0];
    assert_eq!(*release, 42);
    let blocks: u64 = extents.iter().map(|e| e.len).sum();
    assert_eq!(blocks, b.len + c.len);
    // Allocated range is neither free nor deferred.
    assert!(!decoded.overlaps_released(a.start, a.len));
}

#[test]
fn insert_free_merges_neighbours() {
    let mut m = BTreeMap::new();
    MetaslabState::insert_free(&mut m, 10, 5);
    MetaslabState::insert_free(&mut m, 20, 5);
    MetaslabState::insert_free(&mut m, 15, 5);
    assert_eq!(m.into_iter().collect::<Vec<_>>(), vec![(10, 15)]);
}

#[tokio::test]
async fn txg_advances_and_survives_reload() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    let t0 = fs.uberblock().await.txg;
    assert_eq!(t0, 1, "format commits TXG 1");

    fs.write_file(Path::new("/a"), b"hello").await.unwrap();
    fs.write_file(Path::new("/b"), b"world").await.unwrap();
    let t1 = fs.uberblock().await.txg;
    assert_eq!(t1, t0.after(2));
    drop(fs);

    let fs = pool.load().await;
    assert_eq!(fs.uberblock().await.txg, t1);
    assert_eq!(fs.read_file(Path::new("/a")).await.unwrap(), b"hello");
    assert_eq!(fs.read_file(Path::new("/b")).await.unwrap(), b"world");
}

#[tokio::test]
async fn allocation_does_no_io_until_commit() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    let before = free_map(&fs).await;

    // Allocate without committing, then reload: the allocation must vanish.
    let got = fs.allocate_blocks_stripe_aligned(30).await.unwrap();
    assert_eq!(got.iter().map(|e| e.len).sum::<u64>(), 30);
    drop(fs);

    let fs = pool.load().await;
    assert_eq!(free_map(&fs).await, before);
}

#[tokio::test]
async fn free_space_round_trips_through_reload() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;

    fs.mkdir(Path::new("/d")).await.unwrap();
    for i in 0..10 {
        let data = vec![i as u8; 10_000 + i * 997];
        fs.write_file(&PathBuf::from(format!("/d/f{}", i)), &data)
            .await
            .unwrap();
    }
    fs.write_file(Path::new("/d/f3"), b"overwritten")
        .await
        .unwrap();
    fs.delete(Path::new("/d/f5")).await.unwrap();

    let before = total_free(&fs).await;
    drop(fs);

    let fs = pool.load().await;
    // Space released in memory after the last commit is still recorded as
    // deferred on disk (it is persisted as free one TXG later), so a reload
    // may defer slightly more. Allocated space must match exactly.
    let after = total_free(&fs).await;
    assert_eq!(after.0 + after.1, before.0 + before.1);
    assert!(after.0 <= before.0);
    assert!(fs.find_orphaned_blocks().await.unwrap().is_empty());
    assert_eq!(
        fs.read_file(Path::new("/d/f3")).await.unwrap(),
        b"overwritten"
    );
    assert_eq!(
        fs.read_file(Path::new("/d/f9")).await.unwrap(),
        vec![9u8; 10_000 + 9 * 997]
    );
}

#[tokio::test]
async fn frees_are_deferred_for_txg_defer_size() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;

    let (free0, pending0) = total_free(&fs).await;
    fs.write_file(Path::new("/x"), &vec![1u8; 50_000])
        .await
        .unwrap();
    let (free1, _) = total_free(&fs).await;
    assert!(free1 < free0);

    // Overwrite: old data is freed in this TXG but must not be reusable yet.
    fs.write_file(Path::new("/x"), &vec![2u8; 50_000])
        .await
        .unwrap();
    let (_, pending) = total_free(&fs).await;
    assert!(pending > pending0, "old blocks should be deferred");

    // After TXG_DEFER_SIZE more commits, deferred space is released.
    for _ in 0..TXG_DEFER_SIZE {
        fs.sync().await.unwrap();
    }
    let (_, pending_after) = total_free(&fs).await;
    assert_eq!(pending_after, 0);
}

#[tokio::test]
async fn deferred_blocks_are_never_reallocated_early() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    fs.write_file(Path::new("/x"), &vec![1u8; 20_000])
        .await
        .unwrap();

    let (_, old) = fs.stat_file(Path::new("/x")).await.unwrap();
    let old_data = fs.dnode_extents(&old).await.unwrap();

    fs.delete(Path::new("/x")).await.unwrap();
    // Allocate nearly everything that's free; none may overlap the deferred blocks.
    let (free, _) = total_free(&fs).await;
    let got = fs
        .allocate_blocks_stripe_aligned(free / ALIGN * ALIGN)
        .await
        .unwrap();
    for g in &got {
        for o in &old_data {
            assert!(
                g.start + g.len <= o.start || o.start + o.len <= g.start,
                "reallocated deferred extent {:?} as {:?}",
                o,
                g
            );
        }
    }
}

#[tokio::test]
async fn uncommitted_slot_write_is_ignored() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    fs.write_file(Path::new("/a"), b"data").await.unwrap();
    let committed = free_map(&fs).await;
    let txg = fs.uberblock().await.txg;

    // Simulate a crash after writing the inactive slot for TXG+1 but before
    // the uberblock: claim metaslab 0 is completely free.
    let inactive = {
        let ms = fs.metaslabs[0].read().await;
        (ms.active_slot.unwrap() + 1) % SPACEMAP_SLOTS
    };
    let bogus = MetaslabState::new_empty(
        fs.layout.metaslab_start(0),
        fs.layout.metaslab_size_blocks,
        ALIGN,
    );
    fs.write_slot(fs.layout.slot_lba(0, inactive), txg.next(), &bogus.encode())
        .await
        .unwrap();
    fs.dev.flush().await.unwrap();
    drop(fs);

    let fs = pool.load().await;
    assert_eq!(free_map(&fs).await, committed);
    assert_eq!(fs.read_file(Path::new("/a")).await.unwrap(), b"data");
}

#[tokio::test]
async fn multi_block_root_index_loads() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    // Enough root entries that the serialized index spans several blocks.
    for i in 0..120 {
        let name = format!("/a-fairly-long-file-name-to-grow-the-index-{:04}", i);
        fs.write_file(Path::new(&name), b"x").await.unwrap();
    }
    let root = fs.read_dnode(fs.root_dir()).await.unwrap();
    assert!(root.size > BLOCK_SIZE as u64);
    drop(fs);

    let fs = pool.load().await;
    assert_eq!(fs.ls(Path::new("")).await.unwrap().files.len(), 120);
    assert!(fs.find_orphaned_blocks().await.unwrap().is_empty());
}

#[tokio::test]
async fn unable_to_allocate_rolls_back() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    let before = free_map(&fs).await;
    let err = fs.allocate_blocks_stripe_aligned(TOTAL_BLOCKS * 2).await;
    assert!(matches!(err, Err(FileSystemError::NoSpace(_))));
    assert_eq!(free_map(&fs).await, before);
}

/// H-28: a free whose length runs past the end of the address space (a
/// corrupt region from disk, say) is refused like one crossing its
/// metaslab, not computed with a wrapping or panicking `start + len`.
#[tokio::test]
async fn h28_a_free_that_overflows_is_refused() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    let start = fs.layout.metaslab_start(0);
    let before = total_free(&fs).await;
    let mut tx = fs.begin_tx().await;
    fs.free(&mut tx, start, u64::MAX - start + 1).await.unwrap();
    fs.free(&mut tx, start, u64::MAX).await.unwrap();
    drop(tx);
    assert_eq!(total_free(&fs).await, before);
}

/// Counts the reads that land in a range of pool blocks.
struct RangeReads<D> {
    inner: D,
    range: std::ops::Range<u64>,
    hits: Arc<std::sync::atomic::AtomicU64>,
}

impl<D> RangeReads<D> {
    fn note(&self, b: crate::coords::PoolLba, n: usize) {
        let (s, e) = (b.get(), b.get() + n as u64);
        if s < self.range.end && self.range.start < e {
            self.hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

#[async_trait::async_trait]
impl<D: crate::disk::PoolDevice> crate::disk::PoolDevice for RangeReads<D> {
    async fn flush(&self) -> Result<(), crate::disk::DiskError> {
        self.inner.flush().await
    }
    async fn capacity_blocks(&self) -> Result<u64, crate::disk::DiskError> {
        self.inner.capacity_blocks().await
    }
    async fn read_block(
        &self,
        b: crate::coords::PoolLba,
        buf: &mut crate::disk::Block,
    ) -> Result<(), crate::disk::DiskError> {
        self.note(b, 1);
        self.inner.read_block(b, buf).await
    }
    async fn read_blocks(
        &self,
        b: crate::coords::PoolLba,
        buf: &mut [crate::disk::Block],
    ) -> Result<(), crate::disk::DiskError> {
        self.note(b, buf.len());
        self.inner.read_blocks(b, buf).await
    }
    async fn write_block(
        &self,
        b: crate::coords::PoolLba,
        buf: &crate::disk::Block,
    ) -> Result<(), crate::disk::DiskError> {
        self.inner.write_block(b, buf).await
    }
    async fn write_blocks(
        &self,
        b: crate::coords::PoolLba,
        buf: &[crate::disk::Block],
    ) -> Result<(), crate::disk::DiskError> {
        self.inner.write_blocks(b, buf).await
    }
    async fn reconstruct_candidates(
        &self,
        b: crate::coords::PoolLba,
    ) -> Result<crate::disk::Candidates, crate::disk::DiskError> {
        self.note(b, 1);
        self.inner.reconstruct_candidates(b).await
    }
    async fn repair_block(
        &self,
        b: crate::coords::PoolLba,
        buf: &crate::disk::Block,
    ) -> Result<(), crate::disk::DiskError> {
        self.inner.repair_block(b, buf).await
    }
    fn pool(&self) -> &Pool {
        self.inner.pool()
    }
}

/// A writer's free space is only what the committer lends it, so opening
/// the pool as a writer reads no space map: on a pool the committer keeps
/// syncing, that read raced it, found both slots of a busy metaslab
/// rewritten past the TXG the open chose, and warned "no valid space map
/// slot" (seen on compose, Phase 3 gate). Every metaslab starts with
/// nothing free.
#[tokio::test]
async fn a_writer_opens_without_reading_the_space_maps() {
    use crate::writer::{
        CommitError, CommitSink, Committed, DatasetCommit, FsCommit, FsCommitted, LentMetaslab,
    };
    struct NoSink;
    #[async_trait::async_trait]
    impl CommitSink for NoSink {
        fn writer(&self) -> crate::types::LeaseRef {
            unreachable!()
        }
        async fn lease_metaslab(&self, _: u64) -> Result<LentMetaslab, CommitError> {
            unreachable!()
        }
        async fn return_metaslab(&self, _: crate::types::MetaslabIdx) -> Result<(), CommitError> {
            unreachable!()
        }
        async fn commit(&self, _: DatasetCommit) -> Result<Committed, CommitError> {
            unreachable!()
        }
        async fn commit_fs(&self, _: FsCommit) -> Result<FsCommitted, CommitError> {
            unreachable!()
        }
        async fn claim_dataset(
            &self,
            _: &crate::types::DatasetName,
            _: &crate::types::Holding,
        ) -> Result<(), CommitError> {
            unreachable!()
        }
    }
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    let l = fs.layout;
    let slots = l.slot_lba(0, 0).get()
        ..l.slot_lba(0, 0).get() + l.metaslab_count * SPACEMAP_SLOTS * l.spacemap_slot_blocks;
    drop(fs);

    let open = |hits: Arc<std::sync::atomic::AtomicU64>| {
        let slots = slots.clone();
        let pool = &pool;
        async move {
            RangeReads {
                inner: pool.dev().await,
                range: slots,
                hits,
            }
        }
    };
    // The committer does read them (the counter sees slot reads).
    let hits = Arc::new(std::sync::atomic::AtomicU64::new(0));
    drop(FileSystem::load(open(hits.clone()).await).await.unwrap());
    assert!(hits.load(std::sync::atomic::Ordering::SeqCst) > 0);

    let hits = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let w = FileSystem::load_writer(open(hits.clone()).await, Arc::new(NoSink))
        .await
        .unwrap();
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(w.metaslabs.len(), l.metaslab_count as usize);
    for ms in w.metaslabs.iter() {
        let ms = ms.read().await;
        assert_eq!(ms.free_blocks(), 0);
        assert!(!ms.dirty);
    }
}

fn uberblock_at(txg: u64) -> crate::fs::Uberblock {
    crate::fs::Uberblock {
        magic: 0,
        version: 0,
        txg: Txg::from_raw(txg),
        timestamp: 0,
        objects: crate::object::TreeRoot {
            ptr: None,
            levels: 0,
        },
        degraded: Vec::new(),
        next_object: 0,
        datasets: crate::disk::FileId::from_raw(0),
    }
}

/// D5: a settle given up on while it waits for the in-memory uberblock's
/// lock must leave the landed uberblock in the tail. Losing it would let
/// the metaslabs advance to the commit's TXG while the uberblock stays at
/// the one before, and the next commit would reuse that TXG.
#[tokio::test]
async fn settle_cancelled_waiting_for_the_uberblock_keeps_it() {
    let txg = Txg::from_raw(5);
    let metaslabs = vec![Arc::new(tokio::sync::RwLock::new(
        MetaslabState::new_empty(0, 64, ALIGN),
    ))];
    let scan_hold = std::sync::atomic::AtomicUsize::new(0);
    let uberblock = tokio::sync::Mutex::new(uberblock_at(4));
    let mut tail = crate::tx::CommitTail {
        txg,
        synced: vec![SyncedMetaslab {
            ms_idx: 0,
            slot: 1,
            freeing: Vec::new(),
        }],
        landed: true,
        uberblock: Some(uberblock_at(5)),
    };

    // Someone else holds the uberblock: the settle waits, and is dropped.
    let held = uberblock.lock().await;
    {
        let settle = settle_tail(&mut tail, &metaslabs, &scan_hold, &uberblock);
        futures::pin_mut!(settle);
        assert!(futures::poll!(settle.as_mut()).is_pending());
    }
    drop(held);
    assert!(
        tail.uberblock.is_some(),
        "the landed uberblock was dropped with the cancelled settle"
    );
    assert_eq!(tail.synced.len(), 1, "nothing after the uberblock ran");

    // The settle that finishes the job (as `Tx`'s drop does) advances both.
    settle_tail(&mut tail, &metaslabs, &scan_hold, &uberblock).await;
    assert_eq!(uberblock.lock().await.txg, txg);
    let ms = metaslabs[0].read().await;
    assert_eq!(ms.synced_txg, txg);
    assert_eq!(ms.active_slot, Some(1));
}

/// Refuses writes into a range of pool blocks (a crash before they land).
struct FailWrites<D> {
    inner: D,
    range: std::ops::Range<u64>,
}

impl<D> FailWrites<D> {
    fn check(&self, b: crate::coords::PoolLba, n: usize) -> Result<(), crate::disk::DiskError> {
        let (s, e) = (b.get(), b.get() + n as u64);
        if s < self.range.end && self.range.start < e {
            return Err(crate::disk::DiskError::IoError(std::io::Error::other(
                "test: crashed before this write",
            )));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl<D: crate::disk::PoolDevice> crate::disk::PoolDevice for FailWrites<D> {
    async fn flush(&self) -> Result<(), crate::disk::DiskError> {
        self.inner.flush().await
    }
    async fn capacity_blocks(&self) -> Result<u64, crate::disk::DiskError> {
        self.inner.capacity_blocks().await
    }
    async fn read_block(
        &self,
        b: crate::coords::PoolLba,
        buf: &mut crate::disk::Block,
    ) -> Result<(), crate::disk::DiskError> {
        self.inner.read_block(b, buf).await
    }
    async fn read_blocks(
        &self,
        b: crate::coords::PoolLba,
        buf: &mut [crate::disk::Block],
    ) -> Result<(), crate::disk::DiskError> {
        self.inner.read_blocks(b, buf).await
    }
    async fn write_block(
        &self,
        b: crate::coords::PoolLba,
        buf: &crate::disk::Block,
    ) -> Result<(), crate::disk::DiskError> {
        self.check(b, 1)?;
        self.inner.write_block(b, buf).await
    }
    async fn write_blocks(
        &self,
        b: crate::coords::PoolLba,
        buf: &[crate::disk::Block],
    ) -> Result<(), crate::disk::DiskError> {
        self.check(b, buf.len())?;
        self.inner.write_blocks(b, buf).await
    }
    async fn reconstruct_candidates(
        &self,
        b: crate::coords::PoolLba,
    ) -> Result<crate::disk::Candidates, crate::disk::DiskError> {
        self.inner.reconstruct_candidates(b).await
    }
    async fn repair_block(
        &self,
        b: crate::coords::PoolLba,
        buf: &crate::disk::Block,
    ) -> Result<(), crate::disk::DiskError> {
        self.check(b, 1)?;
        self.inner.repair_block(b, buf).await
    }
    fn pool(&self) -> &Pool {
        self.inner.pool()
    }
}

/// D6: a writable rewind commits past the newest TXG in the ring. Its
/// space maps must not go into the slot that newest TXG's uberblock relies
/// on: if the rewind then dies before its own uberblock lands, a normal
/// import opens that newest TXG and must still find its space maps.
#[tokio::test]
async fn a_rewind_that_dies_before_its_uberblock_leaves_the_newest_txg_whole() {
    use crate::fs::{LoadOptions, Rewind};
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    fs.write_file(Path::new("/a"), &[1u8; 200_000])
        .await
        .unwrap();
    let target = fs.uberblock().await.txg;
    // The next TXG allocates in the same metaslabs: their other slot.
    fs.write_file(Path::new("/b"), &[2u8; 200_000])
        .await
        .unwrap();
    let newest = fs.uberblock().await.txg;
    assert!(newest > target);
    let header = fs.header.clone();
    drop(fs);

    // The rewind to `target` dies before its uberblock lands.
    let ring =
        header.uberblock_start.get()..header.uberblock_start.get() + header.uberblock_blocks();
    let dying = FailWrites {
        inner: pool.dev().await,
        range: ring,
    };
    assert!(
        FileSystem::load_with(
            dying,
            LoadOptions {
                rewind: Rewind::Txg(target)
            }
        )
        .await
        .is_err(),
        "the rewind's uberblock write was refused"
    );

    // A normal import is still TXG `newest`, with /b's space allocated.
    let fs = pool.load().await;
    assert_eq!(fs.uberblock().await.txg, newest);
    assert_eq!(
        fs.read_file(Path::new("/b")).await.unwrap(),
        vec![2u8; 200_000]
    );
    let report = fs.fsck().await.unwrap();
    assert!(
        report.is_clean(),
        "newest TXG lost its space maps to the rewind: {}",
        report
    );
}
