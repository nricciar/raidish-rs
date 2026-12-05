//! Block pointers and the object layer.
//!
//! Everything except the self-describing labels (superblock, uberblocks and
//! space map slots) is stored as raw, full-size blocks with no in-block
//! header. Integrity lives in the *parent*: a `BlockPtr` records where a
//! record is, how big it is, the TXG it was born in and its checksum. A
//! corrupted or misdirected block can therefore never vouch for itself.
//!
//! An *object* (file contents, an inode, a directory index) is a byte string
//! stored as a list of records. Each record is a contiguous, stripe-aligned
//! run of at most `max_record_blocks()` blocks, so a record never shares a
//! RaidZ stripe with anything else.

use crate::coords::PoolLba;
use crate::disk::{BLOCK_SIZE, PoolDevice, zeroed_blocks};
use crate::fs::{FileSystem, FileSystemError};
use crate::inode::Extent;
use crate::role::{Mutable, Role, View};
use crate::types::Txg;
use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};

/// Most blocks fetched by one coalesced read of physically adjacent records.
pub const COALESCE_MAX_BLOCKS: u64 = 256;
/// Coalesced reads in flight at once.
const READ_CONCURRENCY: usize = 8;

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct BlockPtr {
    /// First block of the record.
    pub lba: PoolLba,
    /// Blocks allocated to the record (stripe aligned; may exceed what `lsize` needs).
    pub asize: u32,
    /// Logical bytes stored in the record.
    pub lsize: u32,
    /// TXG in which the record was written.
    pub birth_txg: Txg,
    /// blake3 of the record's `lsize` bytes.
    pub checksum: [u8; 32],
}

/// The most rebuilt versions of one record a self-heal checksums before
/// it reports the record bad.
const MAX_HEAL_TRIALS: usize = 4096;

/// Blocks of a record replaced by rebuilt versions: (index, block).
type Fix = Vec<(usize, Vec<u8>)>;

impl BlockPtr {
    /// A record of `data` written at `lba` in `asize` blocks, in `txg`.
    /// Refused if its sizes don't fit a pointer.
    pub fn new(lba: PoolLba, asize: u64, data: &[u8], txg: Txg) -> Result<Self, FileSystemError> {
        let too_big = || {
            FileSystemError::InvalidArgument(format!(
                "a record of {} blocks, {} bytes",
                asize,
                data.len()
            ))
        };
        if (data.len() as u64).div_ceil(BLOCK_SIZE as u64) > asize {
            return Err(too_big());
        }
        Ok(BlockPtr {
            lba,
            asize: u32::try_from(asize).map_err(|_| too_big())?,
            lsize: u32::try_from(data.len()).map_err(|_| too_big())?,
            birth_txg: txg,
            checksum: *blake3::hash(data).as_bytes(),
        })
    }

    /// The space this record occupies on disk.
    pub fn extent(&self) -> Extent {
        Extent {
            start: self.lba.get(),
            len: self.asize as u64,
        }
    }

    /// Blocks that actually hold data and need to be read.
    pub fn data_blocks(&self) -> u64 {
        (self.lsize as u64).div_ceil(BLOCK_SIZE as u64)
    }
}

/// Split `ptrs` into runs of records that are physically adjacent (each
/// starts where the previous one's allocation ends), so each run can be
/// fetched with one read of at most `COALESCE_MAX_BLOCKS` blocks.
pub fn coalesce_groups(ptrs: &[BlockPtr]) -> Vec<std::ops::Range<usize>> {
    let mut groups = Vec::new();
    let mut i = 0;
    while i < ptrs.len() {
        let mut j = i + 1;
        while j < ptrs.len()
            && ptrs[j].lba == ptrs[j - 1].lba + ptrs[j - 1].asize as u64
            && ptrs[j].lba + ptrs[j].data_blocks() - ptrs[i].lba <= COALESCE_MAX_BLOCKS
        {
            j += 1;
        }
        groups.push(i..j);
        i = j;
    }
    groups
}

/// Logical size of an object.
#[cfg(any(test, feature = "testutil"))]
pub fn object_size(ptrs: &[BlockPtr]) -> u64 {
    ptrs.iter().map(|p| p.lsize as u64).sum()
}

impl<D: PoolDevice, R: Role> FileSystem<D, R> {
    /// Write `records` back to back at `start`, each in `record_blocks`
    /// (stripe aligned) blocks, with a single device write. The space must
    /// already be allocated; returns one pointer per record.
    pub(crate) async fn write_records_at(
        &self,
        start: PoolLba,
        record_blocks: u64,
        records: &[&[u8]],
    ) -> Result<Vec<BlockPtr>, FileSystemError> {
        debug_assert_eq!(record_blocks, self.align_blocks(record_blocks));
        let txg = self.open_txg().await;
        let stride = record_blocks as usize * BLOCK_SIZE;
        let mut blocks = zeroed_blocks(record_blocks as usize * records.len());
        let buf = blocks.as_flattened_mut();
        let mut ptrs = Vec::with_capacity(records.len());
        for (i, data) in records.iter().enumerate() {
            assert!(data.len() <= stride, "record larger than its slot");
            buf[i * stride..i * stride + data.len()].copy_from_slice(data);
            ptrs.push(BlockPtr::new(
                start + i as u64 * record_blocks,
                record_blocks,
                data,
                txg,
            )?);
        }
        self.dev.write_blocks(start, &blocks).await?;
        Ok(ptrs)
    }

    /// Read and verify a whole object.
    #[cfg(test)]
    pub(crate) async fn read_object(&self, ptrs: &[BlockPtr]) -> Result<Vec<u8>, FileSystemError> {
        let mut out = Vec::with_capacity(object_size(ptrs) as usize);
        for data in self.read_records(ptrs).await? {
            out.extend_from_slice(&data);
        }
        Ok(out)
    }

    /// Read and verify several records, in order. Records that sit back to
    /// back on disk are fetched with one device read (up to
    /// `COALESCE_MAX_BLOCKS`); any record of such a read that fails its
    /// checksum is re-read on its own through the self-healing path.
    pub(crate) async fn read_records(
        &self,
        ptrs: &[BlockPtr],
    ) -> Result<Vec<Vec<u8>>, FileSystemError> {
        let groups = coalesce_groups(ptrs);
        let reads = groups.into_iter().map(|g| self.read_group(&ptrs[g]));
        let results: Vec<_> = stream::iter(reads)
            .buffered(READ_CONCURRENCY)
            .collect()
            .await;
        let mut out = Vec::with_capacity(ptrs.len());
        for r in results {
            out.extend(r?);
        }
        Ok(out)
    }

    async fn read_group(&self, ptrs: &[BlockPtr]) -> Result<Vec<Vec<u8>>, FileSystemError> {
        if ptrs.len() == 1 {
            return Ok(vec![self.read_record(&ptrs[0]).await?]);
        }
        let first = ptrs[0].lba;
        let last = &ptrs[ptrs.len() - 1];
        let span = last.lba + last.data_blocks() - first;
        let mut raw = zeroed_blocks(span as usize);
        let read_ok = self.dev.read_blocks(first, &mut raw).await.is_ok();
        let raw = raw.as_flattened();
        let mut out = Vec::with_capacity(ptrs.len());
        for p in ptrs {
            if read_ok {
                let at = (p.lba - first) as usize * BLOCK_SIZE;
                let data = &raw[at..at + p.lsize as usize];
                if *blake3::hash(data).as_bytes() == p.checksum {
                    out.push(data.to_vec());
                    continue;
                }
            }
            out.push(self.read_record(p).await?);
        }
        Ok(out)
    }

    /// Read and verify one record. On a checksum mismatch, try rebuilding each
    /// block from parity; if that yields the right checksum, repair the bad
    /// shard on disk (on a committer: the only role that may rewrite any
    /// block) and return the good data.
    pub(crate) async fn read_record(&self, ptr: &BlockPtr) -> Result<Vec<u8>, FileSystemError> {
        let heal = matches!(self.by_role(), View::Committer(_));
        self.read_record_healing(ptr, heal).await
    }

    /// `read_record`, choosing whether bad shards found on the way are
    /// rewritten (a scrub repairs, and accounts for, them itself).
    pub(crate) async fn read_record_healing(
        &self,
        ptr: &BlockPtr,
        heal: bool,
    ) -> Result<Vec<u8>, FileSystemError> {
        let want = ptr.checksum;
        self.read_verified(
            ptr.lba,
            ptr.data_blocks(),
            ptr.lsize as usize,
            &|data: &[u8]| *blake3::hash(data).as_bytes() == want,
            heal,
        )
        .await
    }

    /// Read `n` blocks at `lba` (the first `lsize` bytes of them) that
    /// `check` accepts, rebuilding bad blocks from parity until it does (see
    /// `read_record_healing`). For records whose checksum isn't in a
    /// pointer, like intent log records (see `crate::zil`).
    pub(crate) async fn read_verified(
        &self,
        lba: PoolLba,
        n: u64,
        lsize: usize,
        check: &(dyn Fn(&[u8]) -> bool + Send + Sync),
        heal: bool,
    ) -> Result<Vec<u8>, FileSystemError> {
        let mut raw = zeroed_blocks(n as usize);
        self.dev.read_blocks(lba, &mut raw).await?;
        let blocks: Vec<Vec<u8>> = raw.iter().map(|b| b.to_vec()).collect();

        let assemble = |blocks: &[Vec<u8>]| -> Vec<u8> {
            let mut data: Vec<u8> = blocks.concat();
            data.truncate(lsize);
            data
        };

        let data = assemble(&blocks);
        if check(&data) {
            return Ok(data);
        }

        // Rebuilding and repairing can take a while: keep these blocks from
        // being freed, reallocated and rewritten before the repair lands on
        // them (audit D5a; see `RepairHold`). Only here, not on every read:
        // under steady reads that would never let frees go. A pointer that
        // was already freed TXG_DEFER_SIZE commits before this read began
        // is the caller's bug either way. A writer repairs only its own
        // lent space: elsewhere no hold of its reaches the committer.
        let hold = if heal { self.repair_hold(lba, n) } else { None };
        let heal = hold.is_some();

        // Rebuild every block several ways (see `Candidates`), then test
        // hypotheses about which disks are bad; the record checksum decides.
        let rebuilds =
            (0..n).map(|i| async move { self.dev.reconstruct_candidates(lba + i).await.ok() });
        // A block nothing could rebuild stays as read under every hypothesis.
        let cands: Vec<Option<crate::disk::Candidates>> = futures::future::join_all(rebuilds).await;

        // Guess which disks are bad, then the record checksum decides
        // (H-4). Guesses are made per vdev (its blocks only depend on its
        // own disks), up to as many as it can lose: its parity, or its
        // copies less one. Under a guess every block of the vdev is taken
        // as made without the guessed disks (as read, if it can't be).
        let mut groups: Vec<(&crate::disk::Candidates, Vec<usize>)> = Vec::new();
        for (i, c) in cands.iter().enumerate() {
            let Some(c) = c else { continue };
            if c.tolerance == 0 || c.rebuilt.is_empty() {
                continue;
            }
            match groups.iter_mut().find(|(g, _)| g.members == c.members) {
                Some((_, idxs)) => idxs.push(i),
                None => groups.push((c, vec![i])),
            }
        }
        // Each vdev's distinct fixes (block index, block), "none" first.
        let mut options: Vec<Vec<Fix>> = Vec::new();
        for (g, idxs) in &groups {
            let mut fixes = vec![Vec::new()];
            for bad in crate::vdev::subsets(&g.members, g.tolerance)
                .into_iter()
                .skip(1)
            {
                let fix: Fix = idxs
                    .iter()
                    .filter_map(|&i| {
                        let b = cands[i].as_ref()?.without(&bad)?;
                        (b[..] != blocks[i][..]).then(|| (i, b.to_vec()))
                    })
                    .collect();
                if !fixes.contains(&fix) {
                    fixes.push(fix);
                }
            }
            options.push(fixes);
        }
        // Every combination of the vdevs' fixes but "none anywhere", up to
        // a bound: past it, the record is reported bad.
        let mut trials: Vec<Fix> = Vec::new();
        let mut pick = vec![0usize; options.len()];
        'combos: loop {
            let mut k = 0;
            loop {
                if k == pick.len() {
                    break 'combos;
                }
                pick[k] += 1;
                if pick[k] < options[k].len() {
                    break;
                }
                pick[k] = 0;
                k += 1;
            }
            if trials.len() >= MAX_HEAL_TRIALS {
                tracing::warn!(
                    "self-heal: record at {} has too many ways to be rebuilt; giving up",
                    lba
                );
                break;
            }
            trials.push(
                pick.iter()
                    .zip(&options)
                    .flat_map(|(&p, o)| o[p].iter().cloned())
                    .collect(),
            );
        }

        for fix in trials {
            let mut trial = blocks.clone();
            for (i, b) in &fix {
                trial[*i] = b.clone();
            }
            let data = assemble(&trial);
            if !check(&data) {
                continue;
            }
            for (i, b) in &fix {
                let lba = lba + *i as u64;
                tracing::warn!(
                    "self-heal: block {} failed its checksum; rebuilt from parity",
                    lba
                );
                let fixed: &[u8; BLOCK_SIZE] = b.as_slice().try_into().unwrap();
                if !heal {
                    continue;
                }
                if let Err(e) = self.dev.repair_block(lba, fixed).await {
                    tracing::warn!("self-heal: unable to repair block {}: {}", lba, e);
                }
            }
            return Ok(data);
        }

        Err(FileSystemError::ChecksumMismatch)
    }
}

impl<D: PoolDevice, R: Mutable> FileSystem<D, R> {
    /// Write a record's data, zero-padded to whole stripes so the device can
    /// write full stripes directly instead of read-modify-writing parity.
    /// Write `data` as a single contiguous record (at most `max_record_blocks()`).
    pub async fn write_record(&self, data: &[u8]) -> Result<BlockPtr, FileSystemError> {
        let blocks = data.len().div_ceil(BLOCK_SIZE) as u64;
        assert!(
            blocks > 0 && blocks <= self.max_record_blocks(),
            "record of {} blocks",
            blocks
        );
        let txg = self.open_txg().await;
        let extent = self.allocate_contiguous(blocks).await?;
        let unwritten = crate::tx::Unwritten::new(
            extent.start,
            extent.len,
            self.metaslabs.clone(),
            self.layout,
            self.role.writer().is_some(),
        );
        let r = self
            .write_record_blocks(PoolLba::new(extent.start), data)
            .await;
        unwritten.disarm();
        if let Err(e) = r {
            self.release_unsettled(extent.start, extent.len).await;
            return Err(e);
        }
        BlockPtr::new(PoolLba::new(extent.start), extent.len, data, txg)
    }

    pub async fn write_record_blocks(
        &self,
        lba: PoolLba,
        data: &[u8],
    ) -> Result<(), FileSystemError> {
        let blocks = self.align_blocks(data.len().div_ceil(BLOCK_SIZE) as u64);
        let mut buf = zeroed_blocks(blocks as usize);
        buf.as_flattened_mut()[..data.len()].copy_from_slice(data);
        self.dev.write_blocks(lba, &buf).await?;
        Ok(())
    }

    /// Allocate space for `data` (scattered if need be), write it, and
    /// return the record pointers. The records belong to the open TXG.
    /// (Objects are trees of records now; only tests still use this.)
    #[cfg(test)]
    pub(crate) async fn write_object(&self, data: &[u8]) -> Result<Vec<BlockPtr>, FileSystemError> {
        if data.is_empty() {
            return Ok(Vec::new());
        }

        let txg = self.open_txg().await;
        let blocks_needed = data.len().div_ceil(BLOCK_SIZE) as u64;
        let extents = self.allocate_blocks_stripe_aligned(blocks_needed).await?;

        let mut ptrs = Vec::new();
        let mut rest = data;
        for extent in extents {
            let mut lba = PoolLba::new(extent.start);
            let end = lba + extent.len;
            while lba < end {
                let asize = self.max_record_blocks().min(end - lba);
                let take = rest.len().min(asize as usize * BLOCK_SIZE);
                let (chunk, tail) = rest.split_at(take);
                rest = tail;

                self.write_record_blocks(lba, chunk).await?;
                ptrs.push(BlockPtr::new(lba, asize, chunk, txg)?);
                lba += asize;
            }
        }
        debug_assert!(rest.is_empty());

        Ok(ptrs)
    }
}

#[cfg(test)]
#[path = "tests/blkptr_tests.rs"]
mod tests;
