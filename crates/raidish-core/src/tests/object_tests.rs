use super::*;
use crate::coords::PoolLba;
use crate::role::CommitterFs;
use crate::test_util::TestPool;
use crate::test_util::VOLBLOCK_ALIGN;
use crate::vdev::Pool;

fn pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| ((i / 3) as u8).wrapping_mul(13).wrapping_add(seed))
        .collect()
}

async fn allocated(fs: &CommitterFs<Pool>) -> u64 {
    let mut used = 0;
    for ms in fs.metaslabs.iter() {
        let ms = ms.read().await;
        used += ms.block_count - ms.free_blocks() - ms.pending_free_blocks();
    }
    used
}

/// Commit enough TXGs that every deferred free is released.
async fn settle(fs: &CommitterFs<Pool>) {
    for _ in 0..=crate::metaslab::TXG_DEFER_SIZE {
        fs.sync().await.unwrap();
    }
}

/// Sync `obj`'s dirty records into a new tree and commit, the way an
/// owner of the tree does: switch to the new root, free what it replaced.
async fn sync_obj(fs: &CommitterFs<Pool>, obj: &ObjTree) {
    if let Some(taken) = obj.begin_sync() {
        let (mut allocated, mut replaced) = (Vec::new(), Vec::new());
        let root = fs
            .build_tree(obj, &taken, &mut allocated, &mut replaced)
            .await
            .unwrap();
        obj.set_root(root);
        let mut tx = fs.begin_tx().await;
        for p in &replaced {
            fs.free_record(&mut tx, p).await.unwrap();
        }
        tx.applied();
        obj.end_sync(&taken, Some(&taken));
    }
    fs.sync().await.unwrap();
}

async fn read(fs: &CommitterFs<Pool>, obj: &ObjTree, offset: u64, len: usize) -> Vec<u8> {
    let mut buf = vec![0xEEu8; len];
    let n = fs.object_read(obj, offset, &mut buf).await.unwrap();
    buf.truncate(n);
    buf
}

async fn tree_blocks(fs: &CommitterFs<Pool>, obj: &ObjTree) -> u64 {
    let ext = fs.tree_extents(&obj.root()).await.unwrap();
    ext.iter().map(|e| e.len).sum()
}

fn growable(bs: usize) -> ObjTree {
    ObjTree::new(
        bs,
        Sizing::Growable,
        0,
        TreeRoot {
            ptr: None,
            levels: 1,
        },
    )
}

#[test]
fn levels_for_counts_indirect_levels() {
    assert_eq!(levels_for(0), 0);
    assert_eq!(levels_for(1), 0);
    assert_eq!(levels_for(2), 1);
    assert_eq!(levels_for(INDIRECT_FANOUT), 1);
    assert_eq!(levels_for(INDIRECT_FANOUT + 1), 2);
    assert_eq!(levels_for(INDIRECT_FANOUT * INDIRECT_FANOUT + 1), 3);
}

#[test]
fn record_cache_is_bounded() {
    let mut c = RecordCache::default();
    let rec = Arc::new(vec![0u8; 48 * 1024]);
    let n = RECORD_CACHE_BYTES / rec.len() * 2;
    for i in 0..n as u64 {
        c.insert((PoolLba::new(i), Txg::from_raw(1)), rec.clone());
    }
    assert!(c.bytes <= RECORD_CACHE_BYTES);
    assert_eq!(c.map.len(), c.order.len());
    assert!(
        c.get((PoolLba::new(0), Txg::from_raw(1))).is_none(),
        "oldest evicted"
    );
    assert!(
        c.get((PoolLba::new(n as u64 - 1), Txg::from_raw(1)))
            .is_some(),
        "newest kept"
    );
    // Same lba, newer birth TXG: a different entry, never a stale hit.
    assert!(
        c.get((PoolLba::new(n as u64 - 1), Txg::from_raw(2)))
            .is_none()
    );
}

/// A growable object gains levels as writes go past what its tree
/// addresses, one or several at a time, and keeps everything written before.
#[tokio::test]
async fn growable_object_grows_its_tree() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    settle(&fs).await;
    let base = allocated(&fs).await;
    let bs = VOLBLOCK_ALIGN as usize;
    let obj = growable(bs);

    let a = pattern(bs + 100, 1);
    fs.object_modify(&obj, 0, a.len(), Some(&a)).await.unwrap();
    assert_eq!(obj.size(), a.len() as u64);
    sync_obj(&fs, &obj).await;
    assert_eq!(obj.levels(), 1);

    // Past one indirect block: one more level.
    let at_b = 600 * bs as u64 + 7;
    let b = pattern(300, 2);
    fs.object_modify(&obj, at_b, b.len(), Some(&b))
        .await
        .unwrap();
    // Readable before the sync, from the dirty records.
    assert_eq!(read(&fs, &obj, at_b, b.len()).await, b);
    sync_obj(&fs, &obj).await;
    assert_eq!(obj.levels(), 2);

    // Past FANOUT^2 records: a third level.
    let at_c = (INDIRECT_FANOUT * INDIRECT_FANOUT + 5) * bs as u64;
    let c = pattern(bs, 3);
    fs.object_modify(&obj, at_c, c.len(), Some(&c))
        .await
        .unwrap();
    sync_obj(&fs, &obj).await;
    assert_eq!(obj.levels(), 3);
    assert_eq!(obj.size(), at_c + c.len() as u64);

    assert_eq!(read(&fs, &obj, 0, a.len()).await, a);
    assert_eq!(read(&fs, &obj, at_b, b.len()).await, b);
    assert_eq!(read(&fs, &obj, at_c, c.len()).await, c);
    // Holes in between read as zeros; reads stop at the end.
    assert_eq!(read(&fs, &obj, 10 * bs as u64, 50).await, vec![0u8; 50]);
    assert!(read(&fs, &obj, at_c + c.len() as u64, 10).await.is_empty());

    // From one level straight to three.
    let jump = growable(bs);
    fs.object_modify(&jump, 0, 10, Some(&[9u8; 10]))
        .await
        .unwrap();
    sync_obj(&fs, &jump).await;
    fs.object_modify(&jump, at_c, c.len(), Some(&c))
        .await
        .unwrap();
    sync_obj(&fs, &jump).await;
    assert_eq!(jump.levels(), 3);
    assert_eq!(read(&fs, &jump, 0, 10).await, vec![9u8; 10]);
    assert_eq!(read(&fs, &jump, at_c, c.len()).await, c);

    // Nothing leaked: what's allocated is exactly the two trees.
    settle(&fs).await;
    assert_eq!(
        allocated(&fs).await,
        base + tree_blocks(&fs, &obj).await + tree_blocks(&fs, &jump).await
    );
}

/// The committed tree never aliases indices past what it addresses.
#[tokio::test]
async fn lookups_past_the_tree_are_holes() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    let bs = VOLBLOCK_ALIGN as usize;
    let obj = growable(bs);
    fs.object_modify(&obj, 0, bs, Some(&pattern(bs, 4)))
        .await
        .unwrap();
    sync_obj(&fs, &obj).await;
    let root = obj.root();
    assert!(fs.tree_lookup(&obj, &root, 0, 0).await.unwrap().is_some());
    // Index 512 would land in slot 0 again if it wrapped.
    let past = fs.tree_lookup(&obj, &root, 0, INDIRECT_FANOUT).await;
    assert!(past.unwrap().is_none());
}

/// Truncating zeroes the tail of the last record, frees every record past
/// it, and growing again reads zeros there.
#[tokio::test]
async fn truncate_shrinks_and_frees() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    settle(&fs).await;
    let base = allocated(&fs).await;
    let bs = VOLBLOCK_ALIGN as usize;
    let obj = growable(bs);

    let data = pattern(20 * bs, 5);
    fs.object_modify(&obj, 0, data.len(), Some(&data))
        .await
        .unwrap();
    sync_obj(&fs, &obj).await;
    // Dirty (not yet synced) records past the cut go too.
    fs.object_modify(&obj, 25 * bs as u64, 10, Some(&[1u8; 10]))
        .await
        .unwrap();
    let full = tree_blocks(&fs, &obj).await;

    let cut = 3 * bs as u64 + 100;
    fs.object_truncate(&obj, cut).await.unwrap();
    assert_eq!(obj.size(), cut);
    assert_eq!(
        read(&fs, &obj, 0, 2 * data.len()).await,
        data[..cut as usize]
    );
    sync_obj(&fs, &obj).await;
    assert_eq!(fs.tree_leaves(&obj.root()).await.unwrap().len(), 4);
    assert!(tree_blocks(&fs, &obj).await < full);

    fs.object_truncate(&obj, 30 * bs as u64).await.unwrap();
    let after = read(&fs, &obj, 0, 30 * bs).await;
    assert_eq!(after.len(), 30 * bs);
    assert_eq!(&after[..cut as usize], &data[..cut as usize]);
    assert!(after[cut as usize..].iter().all(|&b| b == 0));

    sync_obj(&fs, &obj).await;
    settle(&fs).await;
    assert_eq!(allocated(&fs).await, base + tree_blocks(&fs, &obj).await);

    // To zero: nothing left.
    fs.object_truncate(&obj, 0).await.unwrap();
    sync_obj(&fs, &obj).await;
    assert!(obj.root().ptr.is_none());
    settle(&fs).await;
    assert_eq!(allocated(&fs).await, base);
}

#[tokio::test]
async fn fixed_objects_cut_writes_and_refuse_truncate() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    let bs = VOLBLOCK_ALIGN as usize;
    let size = 2 * bs as u64;
    let obj = ObjTree::new(
        bs,
        Sizing::Fixed,
        size,
        TreeRoot {
            ptr: None,
            levels: 1,
        },
    );
    let data = pattern(3 * bs, 6);
    let n = fs
        .object_modify(&obj, bs as u64, data.len(), Some(&data))
        .await
        .unwrap();
    assert_eq!(n, bs);
    assert_eq!(obj.size(), size);
    assert!(fs.object_truncate(&obj, bs as u64).await.is_err());
}

/// A single-record object (no indirect level) truncated within its record
/// keeps what's left of it.
#[tokio::test]
async fn truncating_a_single_record_object_keeps_its_head() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    let bs = VOLBLOCK_ALIGN as usize;
    let obj = ObjTree::new(
        bs,
        Sizing::Growable,
        0,
        TreeRoot {
            ptr: None,
            levels: 0,
        },
    );
    fs.object_modify(&obj, 0, 5, Some(b"hello")).await.unwrap();
    sync_obj(&fs, &obj).await;
    assert_eq!(obj.levels(), 0);
    fs.object_truncate(&obj, 2).await.unwrap();
    sync_obj(&fs, &obj).await;
    assert_eq!(read(&fs, &obj, 0, 10).await, b"he");
}

#[test]
fn restored_operations_go_back_ahead_of_newer_ones() {
    use crate::zil::KeyedOp;
    use std::collections::BTreeMap;
    let op = |k: &str| KeyedOp::Delete(k.as_bytes().to_vec());
    let mut d = DirtyState {
        ops: vec![(0, op("a")), (1, op("b"))],
        next_op: 2,
        ..Default::default()
    };
    let taken = std::mem::take(&mut d.ops);
    d.ops.push((2, op("c")));
    d.next_op = 3;
    d.restore_unlogged(BTreeMap::new(), taken.clone());
    assert_eq!(d.ops, vec![(0, op("a")), (1, op("b")), (2, op("c"))]);
    // Committed meanwhile: not put back.
    let taken = std::mem::take(&mut d.ops);
    d.ops_synced = 2;
    d.restore_unlogged(BTreeMap::new(), taken);
    assert_eq!(d.ops, vec![(2, op("c"))]);
}

/// I-1: an `Unsettled::all` dropped partway through its list (a commit
/// given up on while freeing what the new table replaced) gives back
/// what's left of it, however much was popped. Before, it guarded only
/// what was pushed after it was made: nothing (all of it leaked), or,
/// once one was popped, a drain out of range (a panic in `Drop`).
#[tokio::test]
async fn an_unsettled_list_dropped_partway_gives_back_the_rest() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    for popped in [0, 1] {
        let mut ptrs = Vec::new();
        for i in 0..3 {
            ptrs.push(fs.write_record(&pattern(BLOCK_SIZE, i)).await.unwrap());
        }
        let left: u64 = ptrs[..3 - popped].iter().map(|p| p.asize as u64).sum();
        let before = allocated(&fs).await;
        {
            let g = Unsettled::all(&fs, &mut ptrs);
            for _ in 0..popped {
                g.ptrs.pop();
            }
        }
        assert!(
            ptrs.is_empty(),
            "popped {popped}: {} left in the list",
            ptrs.len()
        );
        assert_eq!(before - allocated(&fs).await, left, "popped {popped}");
    }
}

/// H-5 review: a writer's commit names the tree it replaced (`base`), and
/// its frees are looked up in it before anything checks it's the committed
/// one. A forged root (any height, pointing at any block) is an error, not
/// a panic of the committer.
#[tokio::test]
async fn a_forged_root_is_an_error_not_a_panic() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    let bs = VOLBLOCK_ALIGN as usize;

    // A real indirect block, claimed to sit atop 9 levels: the span of
    // a slot up there is past u64.
    let tall = growable(bs);
    fs.object_modify(&tall, 600 * bs as u64, bs, Some(&pattern(bs, 1)))
        .await
        .unwrap();
    sync_obj(&fs, &tall).await;
    assert!(tall.root().levels >= 1);
    let forged = crate::object::TreeRoot {
        ptr: tall.root().ptr,
        levels: 9,
    };
    let _ = fs.tree_lookup(&tall, &forged, 0, 0).await;

    // A data record that reads as an indirect block of 3 entries.
    let short = growable(bs);
    let mut rec = bincode::serialize(&vec![None::<BlockPtr>; 3]).unwrap();
    rec.resize(bs, 0);
    fs.object_modify(&short, 0, bs, Some(&rec)).await.unwrap();
    sync_obj(&fs, &short).await;
    let record = fs.tree_lookup(&short, &short.root(), 0, 0).await.unwrap();
    assert!(record.is_some());
    let forged = crate::object::TreeRoot {
        ptr: record,
        levels: 1,
    };
    let r = fs.tree_lookup(&short, &forged, 0, 100).await;
    assert!(r.is_err(), "{:?}", r);
}

/// H-8 review: on a writer, a deferred unallocate (its metaslab was locked
/// at the drop) that runs after the metaslab was given back must not put
/// the space back in its free map: the writer would allocate there and be
/// fenced out. Into a metaslab still lent, it goes back as before.
#[tokio::test]
async fn a_deferred_unallocate_skips_a_metaslab_given_back() {
    use crate::writer::{
        CommitError, CommitSink, Committed, DatasetCommit, FsCommit, FsCommitted, LentMetaslab,
        WriterState,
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
    let idx = crate::types::MetaslabIdx::of_index(0);
    let start = fs.layout.metaslab_start(0);
    let w = Arc::new(WriterState {
        sink: Arc::new(NoSink),
        datasets: Default::default(),
        lent: Default::default(),
        pinned: Default::default(),
    });
    let ms = fs.metaslabs[0].clone();

    for lent in [false, true] {
        *w.lent.lock() = if lent { vec![idx] } else { vec![] };
        // As a writer holds a metaslab it doesn't have: nothing free.
        ms.write().await.free_extents.clear();
        {
            let _busy = ms.write().await; // the drop can't take it: deferred
            unallocate_now(&fs.metaslabs, fs.layout, Some(w.clone()), [(start, 8)]);
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(
            ms.read().await.free_blocks(),
            if lent { 8 } else { 0 },
            "lent: {}",
            lent
        );
    }
}

/// H-9: the indirect cache stays within its bound whichever way entries
/// come in (written ones as well as read ones).
#[test]
fn h9_the_indirect_cache_is_bounded() {
    let root = TreeRoot {
        ptr: None,
        levels: 0,
    };
    let obj = ObjTree::new(4096, Sizing::Fixed, 0, root);
    for i in 0..3 * INDIRECT_CACHE_ENTRIES as u64 {
        obj.cache_indirect((PoolLba::new(i), Txg::from_raw(1)), Arc::new(Vec::new()));
        assert!(obj.cached_indirects() <= INDIRECT_CACHE_ENTRIES);
    }
}

/// H-9: an indirect block is exactly `INDIRECT_FANOUT` slots; a short (or
/// long) one is malformed, not indexed past its end.
#[test]
fn h9_indirect_blocks_are_shape_checked() {
    let full: Indirect = vec![None; INDIRECT_FANOUT as usize];
    assert!(decode_indirect(&bincode::serialize(&full).unwrap()).is_ok());
    for n in [
        0,
        1,
        INDIRECT_FANOUT as usize - 1,
        INDIRECT_FANOUT as usize + 1,
    ] {
        let ind: Indirect = vec![None; n];
        let e = decode_indirect(&bincode::serialize(&ind).unwrap()).unwrap_err();
        assert!(e.to_string().contains("malformed indirect"), "{}: {}", n, e);
    }
}
