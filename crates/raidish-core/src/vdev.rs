//! Pool topology: a small tree of vdevs over the pool's leaf disks.
//!
//! A pool is one root vdev: a `RaidZ` group, a `Mirror`, or a `Stripe`
//! (RAID0) whose children are raidz groups, mirrors or single disks. Every
//! vdev addresses its member disks by their index in the pool's `DiskSet`,
//! so health tracking (labels, fencing, missed writes) stays per leaf disk
//! no matter how the tree is shaped.
//!
//! Each vdev has a *width*: the alignment, in blocks, that records must keep
//! so a record never shares a raidz stripe with anything else (the number of
//! data shards for raidz, 1 for a mirror, the LCM of its children for a
//! stripe). The pool's alignment is the root's width.

use crate::coords::{DiskShard, PoolDiskIdx, PoolLba, VdevLba};
use crate::disk::{Block, Candidates, DiskError, DiskOptions, PoolDevice};
use crate::disks::{Caddy, DiskSet, MAX_DISKS};
use crate::mirror::Mirror;
use crate::raidz::{RaidZ, RaidZError};
use crate::stripe::Stripe;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Target record size in blocks; the largest record is the biggest multiple
/// of the pool's alignment that fits (30 blocks, ~120 KiB, for most pools).
pub const RECORD_TARGET_BLOCKS: u64 = 30;

/// The most parity a raidz group may have (raidz3).
pub const MAX_RAIDZ_PARITY: usize = 3;

/// Largest record, in blocks, for a pool aligned to `align`.
pub fn max_record_blocks(align: u64) -> u64 {
    align * (RECORD_TARGET_BLOCKS / align).max(1)
}

fn gcd(a: u64, b: u64) -> u64 {
    if b == 0 { a } else { gcd(b, a % b) }
}

/// Every subset of `items` with at most `max` elements (the empty one
/// first, then by size), in `items`' order.
pub fn subsets<T: Clone>(items: &[T], max: usize) -> Vec<Vec<T>> {
    let mut out: Vec<Vec<T>> = vec![Vec::new()];
    let mut last: Vec<(usize, Vec<T>)> = vec![(0, Vec::new())];
    for _ in 0..max.min(items.len()) {
        let mut next = Vec::new();
        for (from, set) in &last {
            for (i, item) in items.iter().enumerate().skip(*from) {
                let mut s = set.clone();
                s.push(item.clone());
                next.push((i + 1, s));
            }
        }
        out.extend(next.iter().map(|(_, s)| s.clone()));
        last = next;
    }
    out
}

/// Least common multiple; 0 when either is (H-9: `lcm(0, 0)` divided by
/// zero).
pub fn lcm(a: u64, b: u64) -> u64 {
    match (a, b) {
        (0, _) | (_, 0) => 0,
        _ => a / gcd(a, b) * b,
    }
}

/// The shape of a pool, with leaf disks as indices into its `DiskSet`.
/// Stored in the superblock, so a pool can't be opened with a different
/// layout than it was formatted with.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub enum Topology {
    /// A single disk (no redundancy); only as a stripe member.
    Disk(usize),
    RaidZ {
        parity: usize,
        disks: Vec<usize>,
    },
    Mirror {
        disks: Vec<usize>,
    },
    Stripe {
        children: Vec<Topology>,
    },
}

impl Topology {
    /// Leaf disks, in order.
    pub fn leaves(&self) -> Vec<usize> {
        match self {
            Topology::Disk(d) => vec![*d],
            Topology::RaidZ { disks, .. } | Topology::Mirror { disks } => disks.clone(),
            Topology::Stripe { children } => children.iter().flat_map(|c| c.leaves()).collect(),
        }
    }

    /// Alignment in blocks (see the module docs).
    pub fn width(&self) -> u64 {
        match self {
            Topology::Disk(_) | Topology::Mirror { .. } => 1,
            Topology::RaidZ { parity, disks } => (disks.len() - parity) as u64,
            Topology::Stripe { children } => children.iter().map(|c| c.width()).fold(1, lcm),
        }
    }

    /// The pool blocks whose data or parity shard `shard`
    /// (a block after the label area) of leaf `disk` holds, or None if
    /// `disk` isn't in this tree. The inverse of how each vdev places
    /// blocks: raidz stripe `s` holds blocks `s*data..(s+1)*data`, a
    /// mirror (or plain disk) block `s`, a stripe interleaves its
    /// children in chunks.
    /// `None` too where the range would overflow (a shard no disk has).
    pub fn pool_range_of(
        &self,
        disk: PoolDiskIdx,
        shard: DiskShard,
    ) -> Option<std::ops::Range<PoolLba>> {
        let range = |first: u64, len: u64| {
            let end = first.checked_add(len)?;
            Some(PoolLba::new(first)..PoolLba::new(end))
        };
        let (disk, shard) = (disk.as_usize(), shard.get());
        match self {
            Topology::Disk(d) => (*d == disk).then(|| range(shard, 1)).flatten(),
            Topology::Mirror { disks } => disks.contains(&disk).then(|| range(shard, 1)).flatten(),
            Topology::RaidZ { parity, disks } => {
                let data = (disks.len() - parity) as u64;
                disks
                    .contains(&disk)
                    .then(|| range(shard.checked_mul(data)?, data))
                    .flatten()
            }
            Topology::Stripe { children } => {
                let n = children.len() as u64;
                let chunk = max_record_blocks(self.width());
                let (disk, shard) = (PoolDiskIdx::new(disk)?, DiskShard::new(shard));
                children.iter().enumerate().find_map(|(i, c)| {
                    let r = c.pool_range_of(disk, shard)?;
                    // A child's range never crosses a chunk (the chunk is
                    // a multiple of every child's width).
                    let global = |local: PoolLba| {
                        let l = local.get();
                        (l / chunk)
                            .checked_mul(n)?
                            .checked_add(i as u64)?
                            .checked_mul(chunk)?
                            .checked_add(l % chunk)
                            .map(PoolLba::new)
                    };
                    Some(global(r.start)?..global(PoolLba::new(r.end.get() - 1))? + 1)
                })
            }
        }
    }

    /// How many disks can fail (in the worst place) without losing data.
    pub fn fault_tolerance(&self) -> usize {
        match self {
            Topology::Disk(_) => 0,
            Topology::Mirror { disks } => disks.len() - 1,
            Topology::RaidZ { parity, .. } => *parity,
            Topology::Stripe { children } => children
                .iter()
                .map(|c| c.fault_tolerance())
                .min()
                .unwrap_or(0),
        }
    }

    /// Check the shape is buildable over `disk_count` leaf disks, each used
    /// exactly once.
    pub fn validate(&self, disk_count: usize) -> Result<(), String> {
        if disk_count > MAX_DISKS {
            return Err(format!("at most {} disks are supported", MAX_DISKS));
        }
        self.validate_node(true)?;
        let mut leaves = self.leaves();
        leaves.sort_unstable();
        if leaves != (0..disk_count).collect::<Vec<_>>() {
            return Err("every disk must be used exactly once".into());
        }
        let width = self.width();
        if width > RECORD_TARGET_BLOCKS {
            return Err(format!(
                "pool alignment of {} blocks is too wide (at most {}); use narrower raidz groups",
                width, RECORD_TARGET_BLOCKS
            ));
        }
        Ok(())
    }

    fn validate_node(&self, top: bool) -> Result<(), String> {
        match self {
            Topology::Disk(_) if top => {
                Err("a single disk pool has no redundancy; use a stripe of one disk".into())
            }
            Topology::Disk(_) => Ok(()),
            Topology::RaidZ { parity, disks } => {
                if *parity == 0 {
                    return Err("raidz parity must be at least 1".into());
                }
                // Label repair tries every way of leaving `parity` shards
                // out (C(disks, parity) rebuilds), and raidz3 is as far as
                // the rest is built and tested for (audit D6b).
                if *parity > MAX_RAIDZ_PARITY {
                    return Err(format!(
                        "raidz parity is at most {} (raidz{} asked for)",
                        MAX_RAIDZ_PARITY, parity
                    ));
                }
                if disks.len() <= *parity {
                    return Err(format!(
                        "raidz{} needs more than {} disks (has {})",
                        parity,
                        parity,
                        disks.len()
                    ));
                }
                Ok(())
            }
            Topology::Mirror { disks } => {
                if disks.len() < 2 {
                    return Err("a mirror needs at least 2 disks".into());
                }
                Ok(())
            }
            Topology::Stripe { children } => {
                if !top {
                    return Err("stripes can't be nested".into());
                }
                if children.is_empty() {
                    return Err("a stripe needs at least one member".into());
                }
                children.iter().try_for_each(|c| c.validate_node(false))
            }
        }
    }

    /// One-line description, e.g. `raidz2 (5 disks)`.
    pub fn summary(&self) -> String {
        match self {
            Topology::Disk(d) => format!("disk {}", d),
            Topology::RaidZ { parity, disks } => format!("raidz{} ({} disks)", parity, disks.len()),
            Topology::Mirror { disks } => format!("mirror ({} disks)", disks.len()),
            Topology::Stripe { children } => format!(
                "stripe of [{}]",
                children
                    .iter()
                    .map(|c| c.summary())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        }
    }
}

/// What a vdev's shard check found (and, if asked, fixed), per leaf disk
/// (indexed like the pool's `DiskSet`; vectors grow as needed).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct StripeCheck {
    pub stripes: u64,
    /// Shards that didn't match what the verified data encodes to.
    pub mismatched: Vec<u64>,
    /// Of those, rewritten successfully.
    pub repaired: Vec<u64>,
    /// Disks that couldn't be read (offline), so weren't verified.
    pub unreadable: Vec<bool>,
    /// Disks a repair write failed on.
    pub write_failed: Vec<bool>,
    /// Stripes skipped because they have unflushed buffered writes.
    pub skipped: u64,
}

impl StripeCheck {
    pub fn new(disks: usize, stripes: u64) -> Self {
        StripeCheck {
            stripes,
            mismatched: vec![0; disks],
            repaired: vec![0; disks],
            unreadable: vec![false; disks],
            write_failed: vec![false; disks],
            skipped: 0,
        }
    }

    fn grow(&mut self, n: usize) {
        if self.mismatched.len() < n {
            self.mismatched.resize(n, 0);
            self.repaired.resize(n, 0);
            self.unreadable.resize(n, false);
            self.write_failed.resize(n, false);
        }
    }

    pub fn add(&mut self, o: &StripeCheck) {
        self.grow(o.mismatched.len());
        self.stripes += o.stripes;
        self.skipped += o.skipped;
        for d in 0..o.mismatched.len() {
            self.mismatched[d] += o.mismatched[d];
            self.repaired[d] += o.repaired[d];
            self.unreadable[d] |= o.unreadable[d];
            self.write_failed[d] |= o.write_failed[d];
        }
    }

    pub fn disks(&self) -> usize {
        self.mismatched.len()
    }

    pub fn is_unreadable(&self, d: usize) -> bool {
        self.unreadable.get(d).copied().unwrap_or(false)
    }

    pub fn has_write_failed(&self, d: usize) -> bool {
        self.write_failed.get(d).copied().unwrap_or(false)
    }
}

/// Result of verifying a range of label blocks (see `Vdev::verify_labels`).
#[derive(Debug, Default, Clone)]
pub struct LabelScan {
    pub check: StripeCheck,
    /// Units checked (raidz stripes, mirror blocks).
    pub units: u64,
    /// First block (in the caller's address space) of every unit for which
    /// no valid contents could be found.
    pub unrecoverable: Vec<VdevLba>,
    /// First block of every unit decided with stale members' copies voting
    /// (too few current ones were readable to decide alone) while some
    /// member's copy couldn't be read at all. That member may hold the
    /// newer version the stale ones missed, so the decision is only the
    /// best for now, and no disk is brought back in sync on such a scan:
    /// a stale member can't vouch for itself (structural triage I-19).
    /// With every copy read, the stale ones deciding is the best the pool
    /// can ever do (every member was away at some point), so it counts.
    pub stale_votes: Vec<VdevLba>,
}

impl LabelScan {
    pub fn add(&mut self, o: LabelScan) {
        self.check.add(&o.check);
        self.units += o.units;
        self.unrecoverable.extend(o.unrecoverable);
        self.stale_votes.extend(o.stale_votes);
    }
}

/// A [`LabelScan`] of the whole pool, in its addresses.
#[derive(Debug, Default, Clone)]
pub struct PoolLabelScan {
    pub check: StripeCheck,
    pub units: u64,
    pub unrecoverable: Vec<PoolLba>,
    pub stale_votes: Vec<PoolLba>,
}

/// Scores a label block: `Some(txg)` if it is a valid label.
pub type LabelScore<'a> = &'a (dyn Fn(&[u8]) -> Option<u64> + Send + Sync);

/// A node of the pool tree, over its members' [`RawDisk`]s (through the
/// pool's `DiskSet`). Addresses are its own ([`VdevLba`]): the pool's for
/// the root, the stripe's chunk of it for a stripe's child.
#[async_trait]
pub trait Vdev: Send + Sync + std::fmt::Debug {
    /// Alignment in blocks.
    fn width(&self) -> u64;

    async fn flush(&self) -> Result<(), DiskError>;
    /// Usable capacity in blocks.
    async fn capacity_blocks(&self) -> Result<u64, DiskError>;
    async fn read_blocks(&self, start: VdevLba, buf: &mut [Block]) -> Result<(), DiskError>;
    async fn write_blocks(&self, start: VdevLba, buf: &[Block]) -> Result<(), DiskError>;
    async fn read_block(&self, lba: VdevLba, buf: &mut Block) -> Result<(), DiskError> {
        self.read_blocks(lba, std::slice::from_mut(buf)).await
    }
    async fn write_block(&self, lba: VdevLba, buf: &Block) -> Result<(), DiskError> {
        self.write_blocks(lba, std::slice::from_ref(buf)).await
    }
    /// See [`PoolDevice::reconstruct_candidates`].
    async fn reconstruct_candidates(&self, lba: VdevLba) -> Result<Candidates, DiskError>;
    /// See [`PoolDevice::repair_block`].
    async fn repair_block(&self, lba: VdevLba, buf: &Block) -> Result<(), DiskError>;

    /// Check `data` (whole multiples of `width`, known-good contents, e.g. a
    /// record that passed its checksum, starting at aligned `lba`) against
    /// every copy and every parity shard on disk. With `repair`, rewrite the
    /// ones that differ.
    async fn verify_blocks(
        &self,
        lba: VdevLba,
        data: &[u8],
        repair: bool,
    ) -> Result<StripeCheck, RaidZError>;

    /// Verify `blocks` self-describing label blocks (superblock, uberblocks,
    /// space map slots) starting at aligned `lba`. They have no parent
    /// checksum, so `score` decides which version is right. Never-written
    /// (all zero) units are fine. Members `stale` marks (by pool disk:
    /// degraded ones) don't vote while the others can decide alone: their
    /// copies are only repaired (audit D3).
    async fn verify_labels(
        &self,
        lba: VdevLba,
        blocks: u64,
        repair: bool,
        score: LabelScore<'_>,
        stale: &[bool],
    ) -> Result<LabelScan, RaidZError>;
}

/// Build the vdev tree for `t` (validated: every leaf below `MAX_DISKS`)
/// over `disks`.
fn build(disks: &Arc<DiskSet>, t: &Topology) -> Box<dyn Vdev> {
    let idx = |members: &[usize]| -> Vec<PoolDiskIdx> {
        members
            .iter()
            .map(|&d| PoolDiskIdx::new(d).expect("validated topology"))
            .collect()
    };
    match t {
        Topology::Disk(d) => Box::new(Mirror::new(disks.clone(), idx(&[*d]))),
        Topology::Mirror { disks: members } => Box::new(Mirror::new(disks.clone(), idx(members))),
        Topology::RaidZ {
            parity,
            disks: members,
        } => Box::new(RaidZ::new(disks.clone(), idx(members), *parity)),
        Topology::Stripe { children } => Box::new(Stripe::new(
            children.iter().map(|c| build(disks, c)).collect(),
        )),
    }
}

/// A pool: its leaf disks and the vdev tree over them. This is the device a
/// `FileSystem` sits on.
#[derive(Debug)]
pub struct Pool {
    disks: Arc<DiskSet>,
    root: Box<dyn Vdev>,
    topology: Topology,
    /// Record alignment in blocks (the root's width).
    align: u64,
}

impl Pool {
    /// Its leaf disks.
    pub fn disks(&self) -> &Arc<DiskSet> {
        &self.disks
    }

    /// The vdev tree over the disks.
    pub fn root(&self) -> &dyn Vdev {
        self.root.as_ref()
    }

    pub fn topology(&self) -> &Topology {
        &self.topology
    }

    /// Record alignment in blocks (the root's width).
    pub fn align(&self) -> u64 {
        self.align
    }

    pub fn new(disks: Arc<DiskSet>, topology: Topology) -> Result<Self, String> {
        topology.validate(disks.len())?;
        let root = build(&disks, &topology);
        let align = root.width();
        Ok(Pool {
            disks,
            root,
            topology,
            align,
        })
    }

    /// Check the shards of `data` at `lba` (see [`Vdev::verify_blocks`]).
    pub async fn verify_blocks(
        &self,
        lba: PoolLba,
        data: &[u8],
        repair: bool,
    ) -> Result<StripeCheck, RaidZError> {
        self.root.verify_blocks(lba.at_root(), data, repair).await
    }

    /// Verify `blocks` label blocks at `lba` (see [`Vdev::verify_labels`]).
    pub async fn verify_labels(
        &self,
        lba: PoolLba,
        blocks: u64,
        repair: bool,
        score: LabelScore<'_>,
        stale: &[bool],
    ) -> Result<PoolLabelScan, RaidZError> {
        let scan = self
            .root
            .verify_labels(lba.at_root(), blocks, repair, score, stale)
            .await?;
        Ok(PoolLabelScan {
            check: scan.check,
            units: scan.units,
            unrecoverable: scan
                .unrecoverable
                .into_iter()
                .map(VdevLba::root_to_pool)
                .collect(),
            stale_votes: scan
                .stale_votes
                .into_iter()
                .map(VdevLba::root_to_pool)
                .collect(),
        })
    }

    /// A pool of one disk: a stripe of it, no redundancy. A supported
    /// pool, for whoever has one disk (an application with a filesystem
    /// of its own, a single machine): checksums still catch corruption,
    /// which then reads as an error, with no copy to repair it from. Its
    /// label and superblock are a pool's like any other's, so it can be
    /// opened (and checked) as one.
    pub fn single(disk: Caddy) -> Self {
        Self::new(
            Arc::new(DiskSet::from_caddies(vec![disk])),
            Topology::Stripe {
                children: vec![Topology::Disk(0)],
            },
        )
        .expect("a stripe of one disk")
    }

    /// The 5-disk raidz2 every pool used to be.
    pub fn raidz(disks: Arc<DiskSet>, parity: usize) -> Self {
        let n = disks.len();
        Self::new(
            disks,
            Topology::RaidZ {
                parity,
                disks: (0..n).collect(),
            },
        )
        .expect("valid raidz")
    }
}

#[async_trait]
impl PoolDevice for Pool {
    async fn flush(&self) -> Result<(), DiskError> {
        self.root.flush().await
    }
    async fn read_block(&self, lba: PoolLba, buf: &mut Block) -> Result<(), DiskError> {
        self.root.read_block(lba.at_root(), buf).await
    }
    async fn write_block(&self, lba: PoolLba, buf: &Block) -> Result<(), DiskError> {
        self.root.write_block(lba.at_root(), buf).await
    }
    async fn capacity_blocks(&self) -> Result<u64, DiskError> {
        self.root.capacity_blocks().await
    }
    async fn read_blocks(&self, lba: PoolLba, buf: &mut [Block]) -> Result<(), DiskError> {
        self.root.read_blocks(lba.at_root(), buf).await
    }
    async fn write_blocks(&self, lba: PoolLba, buf: &[Block]) -> Result<(), DiskError> {
        self.root.write_blocks(lba.at_root(), buf).await
    }
    async fn reconstruct_candidates(&self, lba: PoolLba) -> Result<Candidates, DiskError> {
        self.root.reconstruct_candidates(lba.at_root()).await
    }
    async fn repair_block(&self, lba: PoolLba, buf: &Block) -> Result<(), DiskError> {
        self.root.repair_block(lba.at_root(), buf).await
    }
    fn pool(&self) -> &Pool {
        self
    }
}

/// A pool layout with its disks numbered: `topology` refers to `paths` by index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolSpec {
    pub paths: Vec<String>,
    pub topology: Topology,
}

impl PoolSpec {
    /// Open the disks and build the pool.
    pub async fn open(&self, opts: DiskOptions) -> Pool {
        self.open_fenced(opts, Default::default()).await
    }

    /// `open`, its requests carrying `fence`'s epochs from the first.
    pub async fn open_fenced(
        &self,
        opts: DiskOptions,
        fence: Arc<crate::fence::ClientFence>,
    ) -> Pool {
        let paths: Vec<&str> = self.paths.iter().map(|s| s.as_str()).collect();
        let disks = Arc::new(DiskSet::new_fenced(&paths, opts, fence).await);
        self.on(disks)
    }

    /// `open`, sharing the disks already open in `open` (by path) instead
    /// of opening them again: a locked local file can't be opened twice.
    pub async fn open_sharing(&self, opts: DiskOptions, open: &DiskSet) -> Pool {
        let paths: Vec<&str> = self.paths.iter().map(|s| s.as_str()).collect();
        self.on(Arc::new(DiskSet::new_sharing(&paths, opts, open).await))
    }

    /// Build the pool over already opened `disks` (in `paths` order).
    pub fn on(&self, disks: Arc<DiskSet>) -> Pool {
        Pool::new(disks, self.topology.clone()).expect("validated topology")
    }
}

#[cfg(test)]
#[path = "tests/topology_tests.rs"]
mod tests;
