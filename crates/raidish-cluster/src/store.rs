//! Raft log + state machine, kept in memory and persisted to a few small
//! files in the node's data directory (not on the pool: the control plane
//! has to work while the pool is degraded or not formatted yet).
//!
//! The log (and the committed mark) is an append-only file, `log.wal`: each
//! change is one checksummed record, appended and synced (one `fdatasync`).
//! It's rewritten whole, atomically, only when a snapshot purges the log
//! (every `LogsSinceLast` entries). The vote, the state machine and the
//! snapshot are small JSON files, each replaced atomically (a temp file,
//! fsynced, renamed). Every file write runs off the async threads
//! (`spawn_blocking`), one at a time (H-21).
//!
//! The directory is the node's alone (`0700`, files `0600`): it holds the
//! cluster CA's sealed keys, and the service key in the clear.

use super::TypeConfig;
use super::state::{ClusterState, Response};
use openraft::storage::{LogState, RaftLogReader, RaftSnapshotBuilder, RaftStorage, Snapshot};
use openraft::{
    Entry, EntryPayload, LogId, SnapshotMeta, StorageError, StorageIOError, StoredMembership, Vote,
};
use parking_lot::{Mutex, RwLock};
use raidish_types::pki::{PkiObserver, PkiState};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::io::{Cursor, Write};
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use raidish_types::types::NodeId;
type Node = openraft::BasicNode;
type SErr = StorageError<NodeId>;

#[derive(Serialize, Deserialize, Default, Clone)]
struct StateMachine {
    last_applied: Option<LogId<NodeId>>,
    membership: StoredMembership<NodeId, Node>,
    state: ClusterState,
}

/// The log as an older raidish stored it (`log.json`, rewritten whole on
/// every append): imported into `log.wal` on open.
#[derive(Serialize, Deserialize, Default)]
struct LogFile {
    last_purged: Option<LogId<NodeId>>,
    entries: Vec<Entry<TypeConfig>>,
}

/// The log file, appended to as the log changes.
const WAL_FILE: &str = "log.wal";
/// What `log.wal` replaced (imported, then removed).
const OLD_LOG_FILE: &str = "log.json";
const OLD_COMMITTED_FILE: &str = "committed.json";
/// The vote floor (see `Store::save_vote_floor`).
const VOTE_FLOOR_FILE: &str = "vote_floor.json";

/// One record of `log.wal`, replayed in order on open.
#[derive(Serialize, Deserialize)]
enum WalRec {
    /// The whole log as of a rewrite: always (and only) a file's first.
    Reset {
        last_purged: Option<LogId<NodeId>>,
        committed: Option<LogId<NodeId>>,
        entries: Vec<Entry<TypeConfig>>,
    },
    /// Entries added (an index already there is replaced).
    Append(Vec<Entry<TypeConfig>>),
    /// Entries from this index on are gone (a conflicting suffix).
    Truncate(u64),
    Committed(Option<LogId<NodeId>>),
}

/// The log as `log.wal` describes it.
#[derive(Default)]
struct LogMem {
    last_purged: Option<LogId<NodeId>>,
    committed: Option<LogId<NodeId>>,
    log: BTreeMap<u64, Entry<TypeConfig>>,
}

impl LogMem {
    fn apply(&mut self, rec: WalRec) {
        match rec {
            WalRec::Reset {
                last_purged,
                committed,
                entries,
            } => {
                self.last_purged = last_purged;
                self.committed = committed;
                self.log = entries.into_iter().map(|e| (e.log_id.index, e)).collect();
            }
            WalRec::Append(entries) => {
                for e in entries {
                    self.log.insert(e.log_id.index, e);
                }
            }
            WalRec::Truncate(from) => {
                self.log.split_off(&from);
            }
            WalRec::Committed(c) => self.committed = c,
        }
    }
}

/// A record's header: payload length (u32 LE), the first 4 bytes of the
/// length's BLAKE3 hash (so a damaged length is told from a torn record),
/// then the first 8 bytes of the payload's BLAKE3 hash.
const REC_HEADER: usize = 16;

fn len_sum(len: u32) -> [u8; 4] {
    blake3::hash(&len.to_le_bytes()).as_bytes()[..4]
        .try_into()
        .unwrap()
}

fn encode_rec(rec: &WalRec) -> std::io::Result<Vec<u8>> {
    let payload = serde_json::to_vec(rec).map_err(std::io::Error::other)?;
    let len = u32::try_from(payload.len()).map_err(std::io::Error::other)?;
    let mut out = Vec::with_capacity(REC_HEADER + payload.len());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&len_sum(len));
    out.extend_from_slice(&blake3::hash(&payload).as_bytes()[..8]);
    out.extend_from_slice(&payload);
    Ok(out)
}

/// The records in `bytes`, and how many bytes they take. A last record cut
/// short or failing its checksum is a write torn by a crash (every record
/// is synced before the next is written, so only the last can be): it ends
/// the log, as do zeros where a record would start (a file extended by a
/// crash, its data never written, or written only in part). One followed by
/// more bytes is corruption: refused. So is a damaged length, which would otherwise
/// look like a record running past the end and cut off every one after it.
fn decode_wal(bytes: &[u8]) -> Result<(Vec<WalRec>, usize), String> {
    let mut recs = Vec::new();
    let mut at = 0;
    while bytes.len() - at >= REC_HEADER {
        let len = u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap());
        if bytes[at + 4..at + 8] != len_sum(len) {
            // Nothing written past this header (a header across a page
            // boundary may have landed in part, the rest zeros): torn.
            if bytes
                .iter()
                .rposition(|&b| b != 0)
                .is_none_or(|last| last < at + REC_HEADER)
            {
                break;
            }
            return Err(format!(
                "{}: record at byte {}: its length is damaged",
                WAL_FILE, at
            ));
        }
        let Some(end) = at
            .checked_add(REC_HEADER)
            .and_then(|h| h.checked_add(len as usize))
            .filter(|&end| end <= bytes.len())
        else {
            break; // cut short: torn
        };
        let payload = &bytes[at + REC_HEADER..end];
        if blake3::hash(payload).as_bytes()[..8] != bytes[at + 8..at + REC_HEADER] {
            if end < bytes.len() {
                return Err(format!(
                    "{}: record at byte {} fails its checksum and isn't the last",
                    WAL_FILE, at
                ));
            }
            break; // the last one: torn
        }
        let rec = serde_json::from_slice(payload)
            .map_err(|e| format!("{}: record at byte {}: {}", WAL_FILE, at, e))?;
        recs.push(rec);
        at = end;
    }
    Ok((recs, at))
}

/// The files, written by one task at a time, off the async threads.
struct Files {
    dir: PathBuf,
    /// `log.wal`, opened for appending, and how long it is.
    wal: std::fs::File,
    wal_len: u64,
}

fn open_append(path: &Path) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .append(true)
        .mode(0o600)
        .open(path)
}

impl Files {
    fn path(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }

    /// Append `rec` to the log file, durably. A failed write is cut off
    /// again, so the next record doesn't follow a torn one.
    fn append(&mut self, rec: &WalRec) -> std::io::Result<()> {
        let bytes = encode_rec(rec)?;
        let written = self
            .wal
            .write_all(&bytes)
            .and_then(|()| self.wal.sync_data());
        if let Err(e) = written {
            let _ = self.wal.set_len(self.wal_len);
            return Err(e);
        }
        self.wal_len += bytes.len() as u64;
        Ok(())
    }

    /// Replace the log file with `rec` alone (a `Reset`), atomically.
    fn rewrite(&mut self, rec: &WalRec) -> std::io::Result<()> {
        let path = self.path(WAL_FILE);
        let bytes = encode_rec(rec)?;
        write_atomic(&path, &bytes)?;
        self.wal = open_append(&path)?;
        self.wal_len = bytes.len() as u64;
        Ok(())
    }
}

/// Open `dir`'s log file, importing an older raidish's `log.json` and
/// `committed.json` first (and removing them once it's in), and cutting
/// off a record torn by a crash.
fn open_log(dir: &Path) -> Result<(LogMem, Files), String> {
    let path = dir.join(WAL_FILE);
    let what = |e: std::io::Error| format!("{}: {}", path.display(), e);
    if !path.exists() {
        let err = |e: SErr| format!("{}: {}", dir.display(), e);
        let old: LogFile = read_json(&dir.join(OLD_LOG_FILE))
            .map_err(err)?
            .unwrap_or_default();
        let committed = read_json(&dir.join(OLD_COMMITTED_FILE))
            .map_err(err)?
            .flatten();
        let rec = WalRec::Reset {
            last_purged: old.last_purged,
            committed,
            entries: old.entries,
        };
        write_atomic(&path, &encode_rec(&rec).map_err(what)?).map_err(what)?;
    }
    // Imported (now, or before a crash that left them): gone.
    let mut removed = false;
    for old in [OLD_LOG_FILE, OLD_COMMITTED_FILE] {
        match std::fs::remove_file(dir.join(old)) {
            Ok(()) => removed = true,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(format!("{}: {}", dir.join(old).display(), e)),
        }
    }
    if removed {
        std::fs::File::open(dir)
            .and_then(|d| d.sync_all())
            .map_err(|e| format!("{}: {}", dir.display(), e))?;
    }
    let bytes = std::fs::read(&path).map_err(what)?;
    let (recs, good) = decode_wal(&bytes).map_err(|e| format!("{}: {}", dir.display(), e))?;
    if good < bytes.len() {
        tracing::warn!(
            "cluster: {}: dropping a torn last record ({} bytes)",
            path.display(),
            bytes.len() - good
        );
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .map_err(what)?;
        f.set_len(good as u64).map_err(what)?;
        f.sync_all().map_err(what)?;
    }
    let mut mem = LogMem::default();
    for rec in recs {
        mem.apply(rec);
    }
    let files = Files {
        dir: dir.to_path_buf(),
        wal: open_append(&path).map_err(what)?,
        wal_len: good as u64,
    };
    Ok((mem, files))
}

#[derive(Serialize, Deserialize, Clone)]
struct StoredSnapshot {
    meta: SnapshotMeta<NodeId, Node>,
    data: Vec<u8>,
}

struct Inner {
    vote: Option<Vote<NodeId>>,
    /// As stored (see `Store::save_vote_floor`).
    vote_floor: u64,
    committed: Option<LogId<NodeId>>,
    last_purged: Option<LogId<NodeId>>,
    log: BTreeMap<u64, Entry<TypeConfig>>,
    sm: StateMachine,
    snapshot: Option<StoredSnapshot>,
    snapshot_seq: u64,
}

/// Shared handle; the log reader and snapshot builder are clones of it.
#[derive(Clone)]
pub struct Store {
    /// What's stored, in memory. Never held across a file write.
    inner: Arc<Mutex<Inner>>,
    /// The files, one writer at a time (see `Store::io`).
    files: Arc<tokio::sync::Mutex<Files>>,
    /// The applied state, for readers outside Raft (status, fencing).
    view: Arc<RwLock<ClusterState>>,
    /// This node's disk server fencing, fed every applied state.
    fence: Arc<dyn raidish_types::types::FenceObserver>,
    /// Told of every change to the CA (see `PkiObserver`).
    pki_observers: Arc<RwLock<Vec<Arc<dyn PkiObserver>>>>,
}

/// The file naming the Raft protocol a data directory was written in.
const VERSION_FILE: &str = "version";

/// What the cluster CA (`raidish-ca`) keeps in the data directory, which
/// `ca init` makes before there's any Raft data: its staged CA and its
/// one-shot unseal file's directory. Not Raft data.
pub const CA_STAGED_FILE: &str = "pki_bootstrap.json";
pub const CA_DIR: &str = "pki";

/// Refuse Raft data of another protocol version (see
/// `super::RAFT_PROTOCOL`); stamp a new directory with ours.
fn check_version(dir: &Path) -> Result<(), String> {
    let path = dir.join(VERSION_FILE);
    let ours = super::RAFT_PROTOCOL;
    match std::fs::read_to_string(&path) {
        Ok(v) if v.trim().parse() == Ok(ours) => Ok(()),
        Ok(v) => Err(format!(
            "{}: Raft data of protocol {}, this raidish speaks {}",
            dir.display(),
            v.trim(),
            ours
        )),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let used = std::fs::read_dir(dir)
                .map_err(|e| format!("{}: {}", dir.display(), e))?
                .filter_map(|e| e.ok())
                .any(|e| {
                    let name = e.file_name();
                    name != CA_STAGED_FILE
                        && name != CA_DIR
                        && !name.to_string_lossy().ends_with(".tmp")
                });
            if used {
                return Err(format!(
                    "{}: Raft data of an older raidish (no {} file): this one speaks \
                     protocol {}",
                    dir.display(),
                    VERSION_FILE,
                    ours
                ));
            }
            write_atomic(&path, format!("{}\n", ours).as_bytes())
                .map_err(|e| format!("{}: {}", path.display(), e))
        }
        Err(e) => Err(format!("{}: {}", path.display(), e)),
    }
}

/// Make `dir` and the files in it this user's only (directories made, or
/// files written, before this was enforced included).
pub fn restrict(dir: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            std::fs::set_permissions(entry.path(), std::fs::Permissions::from_mode(0o600))?;
        }
    }
    Ok(())
}

fn read_json<T: DeserializeOwned>(path: &Path) -> Result<Option<T>, SErr> {
    match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|e| StorageIOError::read(&e).into()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(StorageIOError::read(&e).into()),
    }
}

fn write_json<T: Serialize>(path: &Path, value: &T) -> std::io::Result<()> {
    let bytes = serde_json::to_vec(value).map_err(std::io::Error::other)?;
    write_atomic(path, &bytes)
}

/// Replace `path` with `bytes` all at once and durably: a temp file,
/// fsynced, renamed over it, and the directory fsynced (else the rename
/// itself may not survive a crash). Any failure is an error: Raft must not
/// act on state it hasn't stored (audit R4a).
pub fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    raidish_util::fs::write_atomic(path, bytes, 0o600)
}

impl Store {
    /// Open (or create) the store in `dir`.
    pub fn open(
        dir: &Path,
        fence: Arc<dyn raidish_types::types::FenceObserver>,
    ) -> Result<Self, String> {
        std::fs::create_dir_all(dir).map_err(|e| format!("{}: {}", dir.display(), e))?;
        restrict(dir).map_err(|e| format!("{}: {}", dir.display(), e))?;
        check_version(dir)?;
        // What writes a crash cut short left (nothing else writes here
        // yet): never read, only in the way.
        for f in [
            "vote.json",
            VOTE_FLOOR_FILE,
            WAL_FILE,
            "state.json",
            "snapshot.json",
            VERSION_FILE,
        ] {
            raidish_util::fs::remove_tmps(&dir.join(f));
        }
        let err = |e: SErr| format!("{}: {}", dir.display(), e);
        let vote = read_json(&dir.join("vote.json")).map_err(err)?;
        let vote_floor = read_json(&dir.join(VOTE_FLOOR_FILE))
            .map_err(err)?
            .unwrap_or(0);
        let (log, files) = open_log(dir)?;
        let sm: StateMachine = read_json(&dir.join("state.json"))
            .map_err(err)?
            .unwrap_or_default();
        let snapshot: Option<StoredSnapshot> =
            read_json(&dir.join("snapshot.json")).map_err(err)?;
        // A snapshot installed is stored before the state it carries: a
        // crash in between leaves the snapshot newer, and it wins.
        let sm = match &snapshot {
            Some(snap) if snap.meta.last_log_id > sm.last_applied => StateMachine {
                last_applied: snap.meta.last_log_id,
                membership: snap.meta.last_membership.clone(),
                state: serde_json::from_slice(&snap.data)
                    .map_err(|e| format!("{}: snapshot: {}", dir.display(), e))?,
            },
            _ => sm,
        };
        observe(&*fence, &sm.state);
        Ok(Store {
            view: Arc::new(RwLock::new(sm.state.clone())),
            fence,
            pki_observers: Default::default(),
            files: Arc::new(tokio::sync::Mutex::new(files)),
            inner: Arc::new(Mutex::new(Inner {
                vote,
                vote_floor,
                committed: log.committed,
                last_purged: log.last_purged,
                log: log.log,
                sm,
                snapshot,
                snapshot_seq: 0,
            })),
        })
    }

    /// Run `f` on the files: off the async threads, after every write
    /// started before it. Not cut short by the caller giving up: a write
    /// that has begun finishes before the next one starts.
    async fn io<T, F>(&self, f: F) -> std::io::Result<T>
    where
        F: FnOnce(&mut Files) -> std::io::Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let mut files = self.files.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || f(&mut files))
            .await
            .map_err(std::io::Error::other)?
    }

    /// The vote floor as stored (see `save_vote_floor`); 0 if none.
    pub fn vote_floor(&self) -> u64 {
        self.inner.lock().vote_floor
    }

    /// Store the vote floor (the newest term peers reported when this node
    /// started without its Raft state: it may have voted in any of those),
    /// if it's higher than the one stored, so a restart after catching up
    /// still refuses votes in those terms (I-17).
    pub async fn save_vote_floor(&self, floor: u64) -> Result<(), String> {
        if floor <= self.vote_floor() {
            return Ok(());
        }
        // Compared again, written and adopted under the files' lock: two
        // calls can't store the lower floor last.
        let inner = self.inner.clone();
        self.io(move |f| {
            if floor <= inner.lock().vote_floor {
                return Ok(());
            }
            write_json(&f.path(VOTE_FLOOR_FILE), &floor)?;
            inner.lock().vote_floor = floor;
            Ok(())
        })
        .await
        .map_err(|e| format!("{}: {}", VOTE_FLOOR_FILE, e))
    }

    /// The NFSv4 client records of the applied state.
    pub fn nfs_clients(&self) -> Vec<String> {
        self.view.read().nfs_clients.keys().cloned().collect()
    }

    /// One lease of the applied state (cheaper than `state()`).
    pub fn lease(
        &self,
        resource: &raidish_types::types::LeaseResource,
    ) -> Option<super::state::Lease> {
        self.view.read().leases.get(resource).cloned()
    }

    /// The cluster CA of the applied state.
    pub fn pki(&self) -> Option<Arc<raidish_types::pki::PkiState>> {
        self.view.read().pki.clone()
    }

    /// The applied cluster state.
    pub fn state(&self) -> ClusterState {
        self.view.read().clone()
    }

    fn publish(&self, state: &ClusterState) {
        observe(&*self.fence, state);
        // What observers are told of: a change verifiers see (generation),
        // or to how the CA is unlocked (a `Seal` drops unsealed nodes' DEK).
        let generation = |p: &Option<Arc<PkiState>>| {
            p.as_ref()
                .map(|p| (p.anchor.fingerprint, p.generation, p.seal.clone()))
        };
        let changed = {
            let mut view = self.view.write();
            let changed = generation(&view.pki) != generation(&state.pki);
            *view = state.clone();
            changed
        };
        if changed {
            for o in self.pki_observers.read().iter() {
                o.observe_pki(state.pki.as_deref());
            }
        }
    }

    /// Store `sm` as the state machine (`state.json`), then adopt and
    /// publish it.
    async fn save_sm(&self, sm: StateMachine) -> Result<(), SErr> {
        let bytes = serde_json::to_vec(&sm).map_err(|e| StorageIOError::write_state_machine(&e))?;
        // Adopted with the files still locked: whoever takes them next
        // (a snapshot being built) finds memory and disk the same.
        let inner = self.inner.clone();
        self.io(move |f| {
            write_atomic(&f.path("state.json"), &bytes)?;
            inner.lock().sm = sm;
            Ok(())
        })
        .await
        .map_err(|e| StorageIOError::write_state_machine(&e))?;
        // Not under `inner`: observers run here.
        let state = self.inner.lock().sm.state.clone();
        self.publish(&state);
        Ok(())
    }

    /// Tell `o` of every change to the CA from now on, and of the CA as it
    /// is now.
    pub fn observe_pki(&self, o: Arc<dyn PkiObserver>) {
        let mut observers = self.pki_observers.write();
        o.observe_pki(self.view.read().pki.as_deref());
        observers.push(o);
    }
}

pub fn observe(fence: &dyn raidish_types::types::FenceObserver, state: &ClusterState) {
    fence.observe_grants(
        state.pool_epoch(),
        &mut state.metaslabs.iter().map(|(&i, g)| (i, g.fence())),
    );
}

impl RaftLogReader<TypeConfig> for Store {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + Send>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<TypeConfig>>, SErr> {
        let inner = self.inner.lock();
        Ok(inner.log.range(range).map(|(_, e)| e.clone()).collect())
    }
}

impl RaftSnapshotBuilder<TypeConfig> for Store {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, SErr> {
        // Under the files' lock throughout: the state it reads is the one on
        // disk, and no snapshot installed meanwhile can be overwritten by
        // this older one.
        let inner = self.inner.clone();
        let (meta, data) = self
            .io(move |f| {
                let (meta, data) = {
                    let mut inner = inner.lock();
                    let data =
                        serde_json::to_vec(&inner.sm.state).map_err(std::io::Error::other)?;
                    inner.snapshot_seq += 1;
                    let meta = SnapshotMeta {
                        last_log_id: inner.sm.last_applied,
                        last_membership: inner.sm.membership.clone(),
                        snapshot_id: format!(
                            "{}-{}",
                            inner.sm.last_applied.map_or(0, |l| l.index),
                            inner.snapshot_seq
                        ),
                    };
                    (meta, data)
                };
                let stored = StoredSnapshot {
                    meta: meta.clone(),
                    data: data.clone(),
                };
                write_json(&f.path("snapshot.json"), &stored)?;
                inner.lock().snapshot = Some(stored);
                Ok((meta, data))
            })
            .await
            .map_err(|e| StorageIOError::write_snapshot(None, &e))?;
        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(data)),
        })
    }
}

impl RaftStorage<TypeConfig> for Store {
    type LogReader = Store;
    type SnapshotBuilder = Store;

    async fn save_vote(&mut self, vote: &Vote<NodeId>) -> Result<(), SErr> {
        let vote = *vote;
        // Adopted under the files' lock, as it's written (see `save_sm`):
        // a caller giving up meanwhile can't leave memory behind the disk.
        let inner = self.inner.clone();
        self.io(move |f| {
            write_json(&f.path("vote.json"), &vote)?;
            inner.lock().vote = Some(vote);
            Ok(())
        })
        .await
        .map_err(|e| StorageIOError::write_vote(&e))?;
        Ok(())
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<NodeId>>, SErr> {
        Ok(self.inner.lock().vote)
    }

    async fn save_committed(&mut self, committed: Option<LogId<NodeId>>) -> Result<(), SErr> {
        let inner = self.inner.clone();
        self.io(move |f| {
            f.append(&WalRec::Committed(committed))?;
            inner.lock().committed = committed;
            Ok(())
        })
        .await
        .map_err(|e| StorageIOError::write(&e))?;
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<NodeId>>, SErr> {
        Ok(self.inner.lock().committed)
    }

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, SErr> {
        let inner = self.inner.lock();
        let last = inner.log.values().next_back().map(|e| e.log_id);
        Ok(LogState {
            last_purged_log_id: inner.last_purged,
            last_log_id: last.or(inner.last_purged),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn append_to_log<I>(&mut self, entries: I) -> Result<(), SErr>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + Send,
    {
        let entries: Vec<Entry<TypeConfig>> = entries.into_iter().collect();
        if entries.is_empty() {
            return Ok(());
        }
        let rec = WalRec::Append(entries);
        let inner = self.inner.clone();
        self.io(move |f| {
            f.append(&rec)?;
            let WalRec::Append(entries) = rec else {
                unreachable!()
            };
            let mut inner = inner.lock();
            for e in entries {
                inner.log.insert(e.log_id.index, e);
            }
            Ok(())
        })
        .await
        .map_err(|e| StorageIOError::write_logs(&e))?;
        Ok(())
    }

    async fn delete_conflict_logs_since(&mut self, log_id: LogId<NodeId>) -> Result<(), SErr> {
        let from = log_id.index;
        let inner = self.inner.clone();
        self.io(move |f| {
            f.append(&WalRec::Truncate(from))?;
            inner.lock().log.split_off(&from);
            Ok(())
        })
        .await
        .map_err(|e| StorageIOError::write_logs(&e))?;
        Ok(())
    }

    /// The log file is rewritten here, holding just what's left: purges
    /// follow snapshots, so this is what keeps it small.
    async fn purge_logs_upto(&mut self, log_id: LogId<NodeId>) -> Result<(), SErr> {
        let keep_from = log_id.index.saturating_add(1);
        // What's kept is read, written and adopted under the files' lock:
        // nothing appended or committed meanwhile is left out of the new
        // file, and a caller giving up can't leave memory behind it.
        let inner = self.inner.clone();
        self.io(move |f| {
            let rec = {
                let inner = inner.lock();
                WalRec::Reset {
                    last_purged: Some(log_id),
                    committed: inner.committed,
                    entries: inner
                        .log
                        .range(keep_from..)
                        .map(|(_, e)| e.clone())
                        .collect(),
                }
            };
            f.rewrite(&rec)?;
            let mut inner = inner.lock();
            inner.log = inner.log.split_off(&keep_from);
            inner.last_purged = Some(log_id);
            Ok(())
        })
        .await
        .map_err(|e| StorageIOError::write_logs(&e))?;
        Ok(())
    }

    async fn last_applied_state(
        &mut self,
    ) -> Result<(Option<LogId<NodeId>>, StoredMembership<NodeId, Node>), SErr> {
        let inner = self.inner.lock();
        Ok((inner.sm.last_applied, inner.sm.membership.clone()))
    }

    async fn apply_to_state_machine(
        &mut self,
        entries: &[Entry<TypeConfig>],
    ) -> Result<Vec<Response>, SErr> {
        let mut sm = self.inner.lock().sm.clone();
        let mut out = Vec::with_capacity(entries.len());
        for e in entries {
            sm.last_applied = Some(e.log_id);
            out.push(match &e.payload {
                EntryPayload::Blank => Response::None,
                EntryPayload::Normal(req) => {
                    sm.state.apply_with(req, &raidish_auth::ca::X509Checker)
                }
                EntryPayload::Membership(m) => {
                    sm.membership = StoredMembership::new(Some(e.log_id), m.clone());
                    Response::None
                }
            });
        }
        // Persist before anyone (a disk server's fence) acts on the result.
        self.save_sm(sm).await?;
        Ok(out)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn begin_receiving_snapshot(&mut self) -> Result<Box<Cursor<Vec<u8>>>, SErr> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<NodeId, Node>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), SErr> {
        let data = snapshot.into_inner();
        let state: ClusterState = serde_json::from_slice(&data)
            .map_err(|e| StorageIOError::read_snapshot(Some(meta.signature()), &e))?;
        // The snapshot first: if the state after it doesn't make it, `open`
        // takes the state from the snapshot.
        let stored = StoredSnapshot {
            meta: meta.clone(),
            data,
        };
        let sm = StateMachine {
            last_applied: meta.last_log_id,
            membership: meta.last_membership.clone(),
            state,
        };
        let snap_bytes = serde_json::to_vec(&stored)
            .map_err(|e| StorageIOError::write_snapshot(Some(meta.signature()), &e))?;
        let sm_bytes =
            serde_json::to_vec(&sm).map_err(|e| StorageIOError::write_state_machine(&e))?;
        // Both files and both in-memory copies in one go, under the files'
        // lock (see `save_sm`).
        let inner = self.inner.clone();
        self.io(move |f| {
            write_atomic(&f.path("snapshot.json"), &snap_bytes)?;
            write_atomic(&f.path("state.json"), &sm_bytes)?;
            let mut inner = inner.lock();
            inner.snapshot = Some(stored);
            inner.sm = sm;
            Ok(())
        })
        .await
        .map_err(|e| StorageIOError::write_snapshot(Some(meta.signature()), &e))?;
        // Not under `inner`: observers run here.
        let state = self.inner.lock().sm.state.clone();
        self.publish(&state);
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot<TypeConfig>>, SErr> {
        let inner = self.inner.lock();
        Ok(inner.snapshot.as_ref().map(|s| Snapshot {
            meta: s.meta.clone(),
            snapshot: Box::new(Cursor::new(s.data.clone())),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::CommittedLeaderId;
    use std::time::Duration;

    struct NoFence;
    impl raidish_types::types::FenceObserver for NoFence {
        fn observe_grants(
            &self,
            _: raidish_types::types::Epoch,
            _: &mut dyn Iterator<
                Item = (
                    raidish_types::types::MetaslabIdx,
                    raidish_types::types::Grant,
                ),
            >,
        ) {
        }
    }

    fn open(dir: &Path) -> Store {
        Store::open(dir, Arc::new(NoFence)).unwrap()
    }

    fn log_id(term: u64, index: u64) -> LogId<NodeId> {
        LogId::new(CommittedLeaderId::new(term, NodeId::from_raw(0)), index)
    }

    fn blank(term: u64, index: u64) -> Entry<TypeConfig> {
        Entry {
            log_id: log_id(term, index),
            payload: EntryPayload::Blank,
        }
    }

    async fn indexes(s: &mut Store) -> Vec<(u64, u64)> {
        s.try_get_log_entries(..)
            .await
            .unwrap()
            .iter()
            .map(|e| (e.log_id.leader_id.term, e.log_id.index))
            .collect()
    }

    /// Appends, a truncated conflict, the committed mark and a purge all
    /// come back after a reopen, from the append-only log file alone.
    #[tokio::test]
    async fn log_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut s = open(dir.path());
            s.append_to_log((1..=5).map(|i| blank(1, i))).await.unwrap();
            s.delete_conflict_logs_since(log_id(1, 4)).await.unwrap();
            s.append_to_log([blank(2, 4)]).await.unwrap();
            s.save_committed(Some(log_id(2, 4))).await.unwrap();
            s.purge_logs_upto(log_id(1, 1)).await.unwrap();
            s.append_to_log([blank(2, 5)]).await.unwrap();
        }
        let mut s = open(dir.path());
        assert_eq!(indexes(&mut s).await, vec![(1, 2), (1, 3), (2, 4), (2, 5)]);
        assert_eq!(s.read_committed().await.unwrap(), Some(log_id(2, 4)));
        let state = s.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id, Some(log_id(1, 1)));
        assert_eq!(state.last_log_id, Some(log_id(2, 5)));
        assert!(!dir.path().join(OLD_LOG_FILE).exists());
        assert!(!dir.path().join(OLD_COMMITTED_FILE).exists());
    }

    /// What a crash mid-write left (the log's rewrite's temp file among
    /// them) is gone once the store is opened again.
    #[tokio::test]
    async fn open_removes_what_a_crash_left() {
        let dir = tempfile::tempdir().unwrap();
        drop(open(dir.path()));
        let left: Vec<_> = [WAL_FILE, "state.json", VOTE_FLOOR_FILE]
            .iter()
            .map(|f| dir.path().join(format!("{}.1.0.tmp", f)))
            .collect();
        for p in &left {
            std::fs::write(p, b"half").unwrap();
        }
        drop(open(dir.path()));
        for p in &left {
            assert!(!p.exists(), "{} left", p.display());
        }
    }

    /// An append writes one record at the end of the log file; what's
    /// already there is never rewritten (H-21: not the whole log per append).
    #[tokio::test]
    async fn append_only_adds_a_record() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(WAL_FILE);
        let mut s = open(dir.path());
        s.append_to_log((1..=20).map(|i| blank(1, i)))
            .await
            .unwrap();
        let before = std::fs::read(&path).unwrap();
        s.append_to_log([blank(1, 21)]).await.unwrap();
        let after = std::fs::read(&path).unwrap();
        assert_eq!(&after[..before.len()], &before[..]);
        let (recs, used) = decode_wal(&after[before.len()..]).unwrap();
        assert_eq!(used, after.len() - before.len());
        assert!(matches!(recs.as_slice(), [WalRec::Append(e)] if e.len() == 1));
    }

    /// A record cut short by a crash ends the log and is cut off; a
    /// damaged record with more after it is corruption, refused.
    #[tokio::test]
    async fn torn_tail_is_dropped_but_corruption_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(WAL_FILE);
        {
            let mut s = open(dir.path());
            s.append_to_log((1..=3).map(|i| blank(1, i))).await.unwrap();
        }
        let good = std::fs::read(&path).unwrap();
        let torn = encode_rec(&WalRec::Append(vec![blank(1, 4)])).unwrap();
        let mut bytes = good.clone();
        bytes.extend_from_slice(&torn[..torn.len() - 3]);
        std::fs::write(&path, &bytes).unwrap();
        let mut s = open(dir.path());
        assert_eq!(indexes(&mut s).await, vec![(1, 1), (1, 2), (1, 3)]);
        assert_eq!(std::fs::read(&path).unwrap(), good);
        // Still appendable after the cut.
        s.append_to_log([blank(1, 4)]).await.unwrap();
        drop(s);
        let mut s = open(dir.path());
        assert_eq!(indexes(&mut s).await.len(), 4);
        drop(s);

        // Damage the first record: more follows it, so it isn't a tear.
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[REC_HEADER + 2] ^= 0xff;
        std::fs::write(&path, &bytes).unwrap();
        let e = Store::open(dir.path(), Arc::new(NoFence)).err().unwrap();
        assert!(e.contains("checksum"), "{}", e);
    }

    /// An older raidish's `log.json` and `committed.json` are imported into
    /// the log file, then removed.
    #[tokio::test]
    async fn old_log_json_is_imported() {
        let dir = tempfile::tempdir().unwrap();
        open(dir.path()); // stamps the version
        std::fs::remove_file(dir.path().join(WAL_FILE)).unwrap();
        let old = LogFile {
            last_purged: Some(log_id(1, 2)),
            entries: vec![blank(1, 3), blank(1, 4)],
        };
        write_json(&dir.path().join(OLD_LOG_FILE), &old).unwrap();
        write_json(&dir.path().join(OLD_COMMITTED_FILE), &Some(log_id(1, 3))).unwrap();
        let mut s = open(dir.path());
        assert_eq!(indexes(&mut s).await, vec![(1, 3), (1, 4)]);
        assert_eq!(s.read_committed().await.unwrap(), Some(log_id(1, 3)));
        assert_eq!(
            s.get_log_state().await.unwrap().last_purged_log_id,
            Some(log_id(1, 2))
        );
        assert!(!dir.path().join(OLD_LOG_FILE).exists());
        assert!(!dir.path().join(OLD_COMMITTED_FILE).exists());
    }

    /// The vote floor survives a restart, and never goes down (I-17).
    #[tokio::test]
    async fn vote_floor_is_stored() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path());
        assert_eq!(s.vote_floor(), 0);
        s.save_vote_floor(7).await.unwrap();
        s.save_vote_floor(3).await.unwrap();
        drop(s);
        assert_eq!(open(dir.path()).vote_floor(), 7);
    }

    /// The vote and a snapshot (built, then installed over) come back too.
    #[tokio::test]
    async fn vote_and_snapshot_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let vote = Vote::new(3, NodeId::from_raw(0));
        {
            let mut s = open(dir.path());
            s.save_vote(&vote).await.unwrap();
            s.append_to_log([blank(1, 1)]).await.unwrap();
            s.apply_to_state_machine(&[blank(1, 1)]).await.unwrap();
            let built = s.build_snapshot().await.unwrap();
            assert_eq!(built.meta.last_log_id, Some(log_id(1, 1)));
            let meta = SnapshotMeta {
                last_log_id: Some(log_id(2, 9)),
                ..built.meta.clone()
            };
            s.install_snapshot(&meta, built.snapshot).await.unwrap();
        }
        let mut s = open(dir.path());
        assert_eq!(s.read_vote().await.unwrap(), Some(vote));
        let snap = s.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(snap.meta.last_log_id, Some(log_id(2, 9)));
        assert_eq!(s.last_applied_state().await.unwrap().0, Some(log_id(2, 9)));
    }

    /// Store review: a damaged length is corruption, not a torn tail (it
    /// would cut off every record after it); zeros after a header, whole
    /// or landed in part, are a tear.
    #[tokio::test]
    async fn a_damaged_length_is_refused_but_a_zero_tail_is_torn() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(WAL_FILE);
        {
            let mut s = open(dir.path());
            s.append_to_log((1..=3).map(|i| blank(1, i))).await.unwrap();
        }
        let good = std::fs::read(&path).unwrap();

        // Zeros where the next record would be, and a header that landed
        // only in part (its length, then zeros).
        let next = encode_rec(&WalRec::Append(vec![blank(1, 4)])).unwrap();
        let mut partial = next[..6].to_vec();
        partial.resize(100, 0);
        for tail in [vec![0u8; 100], partial] {
            let mut bytes = good.clone();
            bytes.extend_from_slice(&tail);
            std::fs::write(&path, &bytes).unwrap();
            let mut s = open(dir.path());
            assert_eq!(indexes(&mut s).await.len(), 3);
            drop(s);
            assert_eq!(std::fs::read(&path).unwrap(), good);
        }

        // The first record's length, damaged: refused, not read as a
        // record running past the end.
        let mut bytes = good.clone();
        bytes[1] ^= 0x40;
        std::fs::write(&path, &bytes).unwrap();
        let e = Store::open(dir.path(), Arc::new(NoFence)).err().unwrap();
        assert!(e.contains("length is damaged"), "{}", e);
    }

    /// Store review: two vote floors saved at once leave the higher one,
    /// on disk too, whichever is written last.
    #[tokio::test]
    async fn the_higher_of_two_vote_floors_saved_at_once_stays() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path());
        let (a, b) = tokio::join!(s.save_vote_floor(10), s.save_vote_floor(5));
        a.unwrap();
        b.unwrap();
        assert_eq!(s.vote_floor(), 10);
        drop(s);
        assert_eq!(open(dir.path()).vote_floor(), 10);
    }

    /// Store review: a write the caller gives up on once it has started
    /// still lands in memory with the disk (the Raft core reads memory).
    #[tokio::test]
    async fn a_vote_given_up_on_mid_write_is_still_adopted() {
        let dir = tempfile::tempdir().unwrap();
        let mut s = open(dir.path());
        let vote = Vote::new(7, NodeId::from_raw(1));
        // Polled once (the write starts), then dropped.
        let _ = tokio::time::timeout(Duration::ZERO, s.save_vote(&vote)).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        let on_disk = open(dir.path()).inner.lock().vote;
        assert_eq!(on_disk, Some(vote));
        assert_eq!(s.read_vote().await.unwrap(), on_disk);
    }

    /// Store review: observers are told of a new state without the store's
    /// own lock held, so one may read the store.
    #[test]
    fn an_observer_may_read_the_store() {
        struct Reads(std::sync::OnceLock<Store>);
        impl raidish_types::types::FenceObserver for Reads {
            fn observe_grants(
                &self,
                _: raidish_types::types::Epoch,
                _: &mut dyn Iterator<
                    Item = (
                        raidish_types::types::MetaslabIdx,
                        raidish_types::types::Grant,
                    ),
                >,
            ) {
                if let Some(s) = self.0.get() {
                    let _ = s.vote_floor();
                }
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let reads = Arc::new(Reads(Default::default()));
        let s = Store::open(dir.path(), reads.clone()).unwrap();
        let _ = reads.0.set(s.clone());
        // On a thread of its own: deadlocked, it's left behind and the
        // test still ends.
        let (done, applied) = std::sync::mpsc::channel();
        let mut s2 = s.clone();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(s2.apply_to_state_machine(&[blank(1, 1)]))
                .unwrap();
            let _ = done.send(());
        });
        applied
            .recv_timeout(Duration::from_secs(5))
            .expect("an observer reading the store deadlocked");
    }
}
