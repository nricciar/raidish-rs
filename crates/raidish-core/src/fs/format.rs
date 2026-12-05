//! The pool's on-disk headers: superblock, uberblock ring, labels.

use super::*;

/// The on-disk format: a superblock's magic. Bumped by every format change.
pub const FS_ID: u64 = u64::from_be_bytes(*b"RAIDIS24");
/// A self-describing label block's magic ("RAID").
pub const LABEL_MAGIC: u32 = 0x52414944;
/// Version of the uberblock layout written.
pub const UBERBLOCK_VERSION: u32 = 2;
pub const BLOCK_HEADER_SIZE: usize = std::mem::size_of::<BlockHeader>();
pub const BLOCK_PAYLOAD_SIZE: usize = BLOCK_SIZE - BLOCK_HEADER_SIZE;
pub const SUPERBLOCK_LBA: PoolLba = PoolLba::new(0);

pub const UBERBLOCK_MAGIC: u64 = 0x5241494449534855; // "RAIDISHU"
/// Fewest copies kept of the superblock and of each uberblock.
pub const LABEL_COPIES: u64 = 3;
/// Uberblock ring length (the newest valid one wins at load).
pub const UBERBLOCK_SLOTS: u64 = 5;

/// Where the fixed headers live, for a pool aligned to `align` blocks:
/// the superblock region (one copy per block), then the uberblock ring
/// (`UBERBLOCK_SLOTS` slots, one copy per block), then the space maps.
/// Every region is a whole number of aligned units, so a header never
/// shares a raidz stripe with anything else. With 3 data shards that's
/// superblock 0..3, uberblocks 3..18, space maps from 18.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeaderLayout {
    pub align: u64,
    pub superblock_blocks: u64,
    pub uberblock_start: PoolLba,
    pub uberblock_slot_blocks: u64,
    /// First block after the fixed headers; start of the space map slot region.
    pub spacemap_start: PoolLba,
}

impl HeaderLayout {
    pub fn new(align: u64) -> Self {
        let unit = LABEL_COPIES.div_ceil(align) * align;
        HeaderLayout {
            align,
            superblock_blocks: unit,
            uberblock_start: PoolLba::new(unit),
            uberblock_slot_blocks: unit,
            spacemap_start: PoolLba::new(unit + UBERBLOCK_SLOTS * unit),
        }
    }

    pub fn uberblock_blocks(&self) -> u64 {
        UBERBLOCK_SLOTS * self.uberblock_slot_blocks
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Superblock {
    /// [`FS_ID`].
    pub magic: u64,
    pub block_size: u32,
    pub total_blocks: u64,
    pub metaslab_count: u64,
    pub metaslab_size_blocks: u64,
    pub spacemap_start: u64,
    pub spacemap_slot_blocks: u64,
    pub data_start: u64,
    /// Identifies the pool; every member disk's label carries it.
    pub pool_guid: u64,
    /// Record alignment in blocks (see `vdev`).
    pub align: u64,
    /// The vdev tree the pool was formatted with.
    pub topology: Topology,
}

/// Which committed state to open.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Rewind {
    /// The newest valid uberblock (normal import).
    #[default]
    None,
    /// The newest uberblock whose whole tree (metadata and data) reads back
    /// with good checksums.
    Auto,
    /// The newest uberblock whose root directory reads (data may be damaged;
    /// for salvage).
    Readable,
    /// The uberblock of exactly this TXG.
    Txg(Txg),
}

/// What `open` chose when it rewound: the ring it chose from and the TXG
/// it opened. A committer settles it (`settle_rewind`).
pub(crate) struct Rewound {
    pub(super) ring: Vec<Uberblock>,
    pub(super) txg: Txg,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct LoadOptions {
    pub rewind: Rewind,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Uberblock {
    pub magic: u64,
    pub version: u32,
    pub txg: Txg,       // transaction group
    pub timestamp: u64, // optional but useful
    /// The object table (see `crate::inode`).
    pub objects: TreeRoot,
    /// Per member disk: the earliest TXG it may have missed writes from
    /// (None = in sync). Cleared by a successful resilver.
    pub degraded: Vec<Option<Txg>>,
    /// The next pool-wide object number (inode id). Never reused.
    pub next_object: u64,
    /// The dataset directory's object number (see `crate::dataset`).
    pub datasets: FileId,
}

impl Uberblock {
    /// One that no import takes (it overwrites a ring slot).
    pub(super) fn blank() -> Self {
        Uberblock {
            magic: 0,
            version: 0,
            txg: Txg::ZERO,
            timestamp: 0,
            objects: TreeRoot {
                ptr: None,
                levels: 0,
            },
            degraded: Vec::new(),
            next_object: 0,
            datasets: FileId::from_raw(0),
        }
    }

    /// Whether it's a pool state to import: its magic and version, and the
    /// TXG its label was written in (`txg`).
    pub fn validate(&self, txg: Txg) -> Result<(), String> {
        if self.magic != UBERBLOCK_MAGIC {
            return Err("not an uberblock".into());
        }
        if self.version != UBERBLOCK_VERSION {
            return Err(format!("uberblock version {}", self.version));
        }
        if self.txg != txg {
            return Err(format!("TXG {} in a label of TXG {}", self.txg, txg));
        }
        if self.txg == Txg::ZERO {
            return Err("TXG 0".into());
        }
        if self.datasets.get() == 0 || self.datasets.get() >= self.next_object {
            return Err(format!(
                "dataset directory object {} (next object {})",
                self.datasets, self.next_object
            ));
        }
        Ok(())
    }
}

/// Identity of a member disk, stored (twice) in its label area outside the
/// RAID address space.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct DiskLabel {
    pub pool_guid: u64,
    pub disk_index: u8,
    pub disk_guid: u64,
}

/// How a member disk's label compares to the pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LabelState {
    Ok,
    /// Couldn't be read: the disk is offline.
    Offline,
    /// Readable, but no valid label of this pool for this slot: a new,
    /// replaced or foreign disk. Its contents can't be trusted.
    Foreign,
}

pub use crate::types::now_ms;

/// A random-enough 64-bit id (no RNG dependency needed).
pub fn new_guid(salt: u64) -> u64 {
    let mut h = blake3::Hasher::new();
    // Secret per process: a restarted process (same pid in a container, a
    // clock stepped back) doesn't repeat ids, and nonces can't be guessed.
    #[cfg(not(target_arch = "wasm32"))]
    h.update(&process_seed().to_le_bytes());
    h.update(
        &web_time::SystemTime::now()
            .duration_since(web_time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
            .to_le_bytes(),
    );
    h.update(&std::process::id().to_le_bytes());
    h.update(&salt.to_le_bytes());
    h.update(&(&salt as *const u64 as usize).to_le_bytes());
    u64::from_le_bytes(h.finalize().as_bytes()[..8].try_into().unwrap())
}

/// Header of a self-describing *label* block (superblock, uberblock, space
/// map slot). Everything else carries its checksum in the parent `BlockPtr`.
#[repr(C)]
#[derive(Serialize, Deserialize, Debug)]
pub struct BlockHeader {
    pub magic: u32,
    pub txg: Txg,
    pub checksum: [u8; 32],
    pub payload_len: u32,
}

/// A label's checksum: over the header fields as well as the payload, so a
/// flipped bit in the TXG (which decides which copy is newest) is caught.
pub(super) fn label_checksum(txg: Txg, payload: &[u8]) -> [u8; 32] {
    let mut h = blake3::Hasher::new();
    h.update(&LABEL_MAGIC.to_le_bytes());
    h.update(&txg.get().to_le_bytes());
    h.update(&(payload.len() as u32).to_le_bytes());
    h.update(payload);
    *h.finalize().as_bytes()
}

/// Validate a self-describing label block in place; returns (txg, payload length).
pub(crate) fn parse_label(buf: &[u8]) -> Result<(Txg, usize), FileSystemError> {
    let header: BlockHeader = bincode::deserialize(&buf[..BLOCK_HEADER_SIZE])?;
    if header.magic != LABEL_MAGIC {
        return Err(FileSystemError::InvalidMagic);
    }
    let payload_len = header.payload_len as usize;
    if payload_len > buf.len().saturating_sub(BLOCK_HEADER_SIZE) {
        return Err(FileSystemError::ChecksumMismatch);
    }
    let payload = &buf[BLOCK_HEADER_SIZE..BLOCK_HEADER_SIZE + payload_len];
    if label_checksum(header.txg, payload) != header.checksum {
        return Err(FileSystemError::ChecksumMismatch);
    }
    Ok((header.txg, payload_len))
}

#[cfg(not(target_arch = "wasm32"))]
pub(crate) use crate::types::process_seed;

/// Read a pool device's superblock without loading the pool (None: not
/// formatted, or unreadable).
pub async fn read_superblock_of<D: PoolDevice>(dev: &D) -> Option<Superblock> {
    probe_superblock_of(dev).await.ok().flatten()
}

/// No copy of the superblock could be read.
#[derive(Debug)]
pub struct Unreadable;

/// `read_superblock_of`, telling the two Nones apart: `Ok(None)` if a copy
/// was read and none is a superblock (not formatted), `Err` if no copy
/// could be read at all.
pub async fn probe_superblock_of<D: PoolDevice>(dev: &D) -> Result<Option<Superblock>, Unreadable> {
    let header = HeaderLayout::new(dev.pool().align());
    let mut read_any = false;
    // Every copy of every mirror block, rebuilt ones too (audit D6c): on a
    // mirror every superblock block can come from one member, so a rotten
    // or blank copy there would fail the import with good copies elsewhere.
    // The normal read comes first, so a readable copy wins over a rebuild.
    for mirror in 0..header.superblock_blocks {
        let (read, versions) =
            label_versions_of::<_, Superblock>(dev, SUPERBLOCK_LBA + mirror).await;
        read_any |= read;
        if let Some((_, sb)) = versions.into_iter().find(|(_, sb)| sb.magic == FS_ID) {
            return Ok(Some(sb));
        }
    }
    if read_any { Ok(None) } else { Err(Unreadable) }
}

/// Whether `format` may write over what `dev` holds (O1). Blank disks are
/// fine. An existing pool is destroyed only when the operator names its
/// guid (`destroy`, as `--destroy-pool` gives it), so a mistyped config or
/// a free `pool` lease can't wipe a live pool. Disks that can't be read
/// at all are refused: nothing says whether a pool is on them.
pub async fn check_format_target<D: PoolDevice>(
    dev: &D,
    destroy: Option<u64>,
) -> Result<(), String> {
    match probe_superblock_of(dev).await {
        Ok(None) => Ok(()),
        Ok(Some(sb)) if destroy == Some(sb.pool_guid) => Ok(()),
        Ok(Some(sb)) => Err(format!(
            "these disks hold pool {:016x} ({} blocks): formatting destroys it. \
             To do that anyway, pass --destroy-pool {:016x}",
            sb.pool_guid, sb.total_blocks, sb.pool_guid
        )),
        Err(Unreadable) => Err(
            "no superblock copy could be read, so whether a pool is on these disks \
             can't be checked: bring the disks online first"
                .into(),
        ),
    }
}

/// Every valid uberblock version in `dev`'s ring, newest first (one per
/// TXG). Read without a pool value, to decide whether there is one.
pub(crate) async fn uberblock_ring_of<D: PoolDevice>(dev: &D) -> Vec<Uberblock> {
    let header = HeaderLayout::new(dev.pool().align());
    let mut found: Vec<Uberblock> = Vec::new();
    for i in 0..header.uberblock_blocks() {
        let lba = header.uberblock_start + i;
        for (txg, ub) in label_versions_of::<_, Uberblock>(dev, lba).await.1 {
            if ub.validate(txg).is_err() {
                continue;
            }
            if !found.iter().any(|u| u.txg == txg) {
                found.push(ub);
            }
        }
    }
    found.sort_by_key(|u| std::cmp::Reverse(u.txg));
    found
}

/// Every valid version of label block `lba` of `dev`: as normally read
/// first, then as held by the other copies / rebuilt from parity. And
/// whether any copy could be read at all.
pub(crate) async fn label_versions_of<D: PoolDevice, T: for<'a> Deserialize<'a>>(
    dev: &D,
    lba: PoolLba,
) -> (bool, Vec<(Txg, T)>) {
    let mut blocks = Vec::new();
    let mut buf = [0u8; BLOCK_SIZE];
    if dev.read_block(lba, &mut buf).await.is_ok() {
        blocks.push(buf.to_vec());
    }
    if let Ok(c) = dev.reconstruct_candidates(lba).await {
        for b in c.blocks() {
            let b = b.to_vec();
            if !blocks.contains(&b) {
                blocks.push(b);
            }
        }
    }
    let read_any = !blocks.is_empty();
    let versions = blocks
        .iter()
        .filter_map(|buf| {
            let (txg, len) = parse_label(buf).ok()?;
            let value =
                bincode::deserialize(&buf[BLOCK_HEADER_SIZE..BLOCK_HEADER_SIZE + len]).ok()?;
            Some((txg, value))
        })
        .collect();
    (read_any, versions)
}
