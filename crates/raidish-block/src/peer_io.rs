//! Peer I/O: a node's export proxied to the node that writes the volume.
//!
//! A volume attached on several nodes has one writer, the holder of its
//! `ds/<name>` lease; the others export it too, but send each request to
//! the writer ([`PeerIo`]) instead of opening the dataset
//! (`docs/design/mig-1-volume-handoff.md`).
//!
//! The wire: mutual TLS with the cluster's CA, node certificates only. The
//! proxy sends one line, `RAIDISH-VOL/1 <volume> <epoch>`, naming the lease
//! epoch it believes the writer holds; the writer answers `OK <size>
//! <from>` if it does (and serves the volume), else `ERR <why>` and hangs
//! up. `<from>` is the epochs of the writers it descends from by clean
//! handoffs, newest first, comma-separated (0: none; see
//! [`DurabilityChain`] and below). Then it's
//! the NBD transmission phase, exactly as an NBD client speaks it (see
//! `crate::nbd::serve_requests`): concurrent requests matched by handle.
//!
//! Requests the proxy can't get answered (the connection dropped, the
//! writer moved or refused) are sent again, to wherever the writer is by
//! then: block writes are idempotent, so one that may have landed already
//! is safe to repeat.
//!
//! A write the writer acknowledged lives in its memory until a flush (or
//! its next commit). So the proxy remembers whether writes acknowledged
//! under the writer's epoch are still unflushed, and when it next reaches
//! a writer of another epoch, one that doesn't descend from that one by
//! clean handoffs (each commits everything first), the next
//! FLUSH fails: those writes may be gone, and the flush must not say
//! otherwise (audit A2).
//!
//! The preambles carry this protocol's version (`/2`); a node answers one
//! of another version with `ERR`, naming its own.
//!
//! Resending is only safe if the copy on the old connection can't land
//! after it: a request may still be unread on a socket the proxy gave up
//! on, or running on the writer. So the writer answers a node's new
//! connection to a volume only once that node's previous one to it has
//! stopped reading requests and finished running those it started (H-15,
//! see `Fences`): anything resent then runs after whatever the old one
//! got to.

use crate::api_types::Role;
use crate::fs::FileSystemError;
use crate::nbd::{
    EIO, ENOSPC, ExportSession, NBD_CMD_FLUSH, NBD_CMD_READ, NBD_CMD_WRITE, NBD_CMD_WRITE_ZEROES,
    NBD_REPLY_MAGIC, NBD_REQUEST_MAGIC,
};
use crate::types::DatasetName;
use crate::types::Epoch;
use crate::volume_io::{SwitchableIo, VolumeIo};
use async_trait::async_trait;
use parking_lot::Mutex as SyncMutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, Notify, mpsc, oneshot, watch};
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// The peer I/O port, unless configured otherwise.
pub const DEFAULT_PORT: u16 = 10810;

/// A proxy's preamble, with this protocol's version. Bump the version
/// (here and in `HANDOFF`) with any change to what follows it.
const PREAMBLE: &str = "RAIDISH-VOL/2";
/// What a writer handing a volume over starts with:
/// `RAIDISH-HANDOFF/1 <volume> <epoch> <transport>`.
pub const HANDOFF: &str = "RAIDISH-HANDOFF/1";
/// The longest preamble or answer line accepted.
const MAX_LINE: usize = 4096;
/// How long to wait for a connection, its TLS handshake and its answer.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// What the writer serves a proxy: the export's size, its backend, and a
/// hold on it (removing the export waits for the proxy's connection to
/// finish its requests, like any client's).
pub struct PeerExport {
    pub size: u64,
    pub io: Arc<SwitchableIo>,
    pub session: ExportSession,
    /// The writers this one took the volume over from in clean handoffs
    /// (empty: it didn't). Writes they acknowledged were all committed
    /// before each handed it on.
    pub from: DurabilityChain,
}

/// The writers a volume's writer descends from by clean handoffs (H-19):
/// the epoch of the one it took the volume over from, that one's, and so
/// on, newest first. Each clean handoff commits everything its writer
/// acknowledged, so a proxy's unflushed writes acknowledged by any of them
/// are durable. It keeps [`DurabilityChain::MAX`] hops: writes acknowledged
/// further back, and never flushed, count as lost (which fails safe).
///
/// On the wire: the epochs, comma-separated; `0` for none.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DurabilityChain(Vec<Epoch>);

impl DurabilityChain {
    /// Hops kept.
    pub const MAX: usize = 8;

    /// Taken over cleanly from the writer at `from`, itself descended
    /// from `prior`.
    pub fn after(from: Epoch, prior: &DurabilityChain) -> Self {
        let mut chain = vec![from];
        chain.extend(prior.0.iter().copied().filter(|e| *e != from));
        chain.truncate(Self::MAX);
        DurabilityChain(chain)
    }

    /// Whether writes the writer at `epoch` acknowledged were committed in
    /// a clean handoff on the way here.
    pub fn contains(&self, epoch: Epoch) -> bool {
        epoch != Epoch::NONE && self.0.contains(&epoch)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn epochs(&self) -> &[Epoch] {
        &self.0
    }
}

impl std::fmt::Display for DurabilityChain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.0.is_empty() {
            return f.write_str("0");
        }
        for (i, e) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(",")?;
            }
            write!(f, "{}", e)?;
        }
        Ok(())
    }
}

impl std::str::FromStr for DurabilityChain {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        let mut chain = Vec::new();
        for e in s.split(',') {
            let e: Epoch = e.parse().map_err(|_| format!("bad epoch in '{}'", s))?;
            if e != Epoch::NONE && !chain.contains(&e) {
                chain.push(e);
            }
        }
        chain.truncate(Self::MAX);
        Ok(DurabilityChain(chain))
    }
}

/// A peer session's stream: TLS, ended if the peer is revoked.
pub type PeerStream = crate::net::Revocable<tokio_rustls::server::TlsStream<TcpStream>>;
/// A peer connection's reading side, after its first line.
pub type PeerLines = BufReader<tokio::io::ReadHalf<PeerStream>>;
/// A peer connection's writing side.
pub type PeerOut = tokio::io::WriteHalf<PeerStream>;

/// What a node serves its peers.
#[async_trait]
pub trait PeerVolumes: Send + Sync + 'static {
    /// `volume`'s export, if this node writes it under its `ds/` lease at
    /// `epoch`; otherwise why not.
    fn export(&self, volume: &DatasetName, epoch: Epoch) -> Result<PeerExport, String>;

    /// The writer of `volume` (at lease `epoch`) wants to hand it to this
    /// node, exported over `transport`: the rest of the conversation is
    /// the handler's (see `crate::agent`'s handoff). Unsupported by default.
    async fn handoff(
        &self,
        _volume: &DatasetName,
        _epoch: Epoch,
        _transport: &str,
        _rd: PeerLines,
        mut wr: PeerOut,
    ) {
        let _ = wr.write_all(b"ERR handoffs aren't taken here\n").await;
        let _ = wr.flush().await;
    }
}

/// Serve peer I/O on `listener`: `tls` must require a client certificate
/// (`TlsConfig::server_config(true, ..)`), and only nodes are let in.
/// A session ends when its peer's certificate is revoked (`conns`, the
/// node's registry; see `raidish_auth::trust`).
pub async fn serve(
    listener: TcpListener,
    tls: TlsAcceptor,
    volumes: Arc<dyn PeerVolumes>,
    conns: Option<Arc<crate::http::Connections>>,
) {
    let fences = Arc::new(Fences::default());
    crate::net::accept_loop(listener, "peer-io", move |sock, peer| {
        let (tls, volumes, conns) = (tls.clone(), volumes.clone(), conns.clone());
        let fences = fences.clone();
        async move {
            if let Err(e) = serve_conn(sock, tls, volumes, conns.as_deref(), &fences).await {
                tracing::warn!("peer-io: {}: {}", peer, e);
            }
        }
    })
    .await
}

async fn serve_conn(
    sock: TcpStream,
    tls: TlsAcceptor,
    volumes: Arc<dyn PeerVolumes>,
    conns: Option<&crate::http::Connections>,
    fences: &Fences,
) -> std::io::Result<()> {
    let tls = crate::net::tls_accept(&tls, sock).await?;
    if crate::tls::peer_role(&tls) != Some(Role::Node) {
        return Ok(()); // only nodes proxy volumes
    }
    let peer = crate::tls::peer_name(&tls).unwrap_or_default();
    let tls = crate::net::revocable(tls, conns);
    let (rd, mut wr) = tokio::io::split(tls);
    let mut rd = BufReader::new(rd);
    let line = tokio::time::timeout(CONNECT_TIMEOUT, read_line(&mut rd))
        .await
        .map_err(|_| std::io::Error::from(std::io::ErrorKind::TimedOut))??;
    let first = line.split(' ').next().unwrap_or("");
    if first != PREAMBLE
        && first != HANDOFF
        && (first.starts_with("RAIDISH-VOL") || first.starts_with("RAIDISH-HANDOFF"))
    {
        let why = format!(
            "ERR {} isn't spoken here: this node speaks {} and {}\n",
            first, PREAMBLE, HANDOFF
        );
        wr.write_all(why.as_bytes()).await?;
        wr.flush().await?;
        return Ok(());
    }
    let mut words = line.split(' ');
    if let (Some(HANDOFF), Some(volume), Some(epoch), Some(transport), None) = (
        words.next(),
        words.next(),
        words.next(),
        words.next(),
        words.next(),
    ) {
        let Ok(volume) = DatasetName::try_from(volume) else {
            wr.write_all(b"ERR bad volume name\n").await?;
            wr.flush().await?;
            return Ok(());
        };
        let Ok(epoch) = epoch.parse::<Epoch>() else {
            wr.write_all(b"ERR bad epoch\n").await?;
            wr.flush().await?;
            return Ok(());
        };
        volumes.handoff(&volume, epoch, transport, rd, wr).await;
        return Ok(());
    }
    let mut words = line.split(' ');
    let (Some(PREAMBLE), Some(volume), Some(epoch), None) =
        (words.next(), words.next(), words.next(), words.next())
    else {
        wr.write_all(b"ERR bad request\n").await?;
        wr.flush().await?;
        return Ok(());
    };
    let Ok(epoch) = epoch.parse::<Epoch>() else {
        wr.write_all(b"ERR bad epoch\n").await?;
        return Ok(());
    };
    let Ok(volume) = DatasetName::try_from(volume) else {
        wr.write_all(b"ERR bad volume name\n").await?;
        wr.flush().await?;
        return Ok(());
    };
    // Before the export is looked at (whose hold would keep it from closing
    // meanwhile): the peer's earlier connection to the volume is done.
    let fenced = fences.admit(&peer, &volume).await;
    let export = match volumes.export(&volume, epoch) {
        Ok(e) => e,
        Err(why) => {
            let why = why.replace('\n', " ");
            wr.write_all(format!("ERR {}\n", why).as_bytes()).await?;
            wr.flush().await?;
            return Ok(());
        }
    };
    wr.write_all(format!("OK {} {}\n", export.size, export.from).as_bytes())
        .await?;
    wr.flush().await?;
    crate::nbd::serve_requests(rd, wr, &volume, export.io, export.session, Some(fenced)).await
}

/// Each peer node's latest connection to each volume (H-15, see the module
/// docs). A slot is held while a new connection waits for the one before it.
#[derive(Default)]
struct Fences(SyncMutex<HashMap<(String, DatasetName), Slot>>);

/// A peer's latest connection to a volume, if it has one.
type Slot = Arc<Mutex<Option<Fence>>>;

/// A connection's fence, as the next one sees it: told to `stop`, it has
/// stopped when every sender of `busy` is gone (see `nbd::Fenced`).
struct Fence {
    stop: watch::Sender<bool>,
    busy: mpsc::Receiver<()>,
}

impl Fences {
    /// Stop `peer`'s previous connection to `volume` and wait until nothing
    /// it started is still running; then this one is the latest.
    async fn admit(&self, peer: &str, volume: &DatasetName) -> crate::nbd::Fenced {
        let slot = self
            .0
            .lock()
            .entry((peer.to_string(), volume.clone()))
            .or_default()
            .clone();
        let mut slot = slot.lock().await;
        // Left in the slot until it's drained: an admit dropped while it
        // waits must leave the next one still waiting for it.
        if let Some(old) = slot.as_mut() {
            old.stop.send_replace(true);
            let started = Instant::now();
            loop {
                // Never given up on: answering before the old requests are
                // done is the very race this prevents.
                match tokio::time::timeout(CONNECT_TIMEOUT, old.busy.recv()).await {
                    Ok(_) => break, // nothing sends: every sender is gone
                    Err(_) => tracing::info!(
                        "peer-io: '{}': {}'s new connection still waiting ({:?}) for \
                         requests on its previous one to finish",
                        volume,
                        peer,
                        started.elapsed()
                    ),
                }
            }
        }
        let (stop, stopped) = watch::channel(false);
        let (busy, done) = mpsc::channel(1);
        *slot = Some(Fence { stop, busy: done });
        crate::nbd::Fenced {
            stop: stopped,
            busy,
        }
    }
}

pub async fn read_line<R: tokio::io::AsyncBufRead + Unpin>(rd: &mut R) -> std::io::Result<String> {
    let mut line = Vec::new();
    let n = (&mut *rd)
        .take(MAX_LINE as u64)
        .read_until(b'\n', &mut line)
        .await?;
    if n == 0 || line.last() != Some(&b'\n') {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "no line",
        ));
    }
    line.pop();
    String::from_utf8(line).map_err(|_| std::io::Error::from(std::io::ErrorKind::InvalidData))
}

/// A TLS connection to a peer's peer I/O port, as this node.
pub async fn dial(
    connector: &TlsConnector,
    addr: &str,
    port: u16,
) -> Result<tokio_rustls::client::TlsStream<TcpStream>, String> {
    let go = async {
        let sock = TcpStream::connect((addr, port))
            .await
            .map_err(|e| e.to_string())?;
        let _ = sock.set_nodelay(true);
        let name =
            rustls::pki_types::ServerName::try_from(addr.to_string()).map_err(|e| e.to_string())?;
        connector
            .connect(name, sock)
            .await
            .map_err(|e| e.to_string())
    };
    tokio::time::timeout(CONNECT_TIMEOUT, go)
        .await
        .map_err(|_| "timed out".to_string())?
        .map_err(|e| format!("{}:{}: {}", addr, port, e))
}

/// Where a volume's writer is now: its peer I/O address and port, and the
/// lease epoch it writes under. Read from the live lease every time.
pub trait Locate: Send + Sync + 'static {
    fn writer(&self) -> Option<(String, u16, Epoch)>;
}

impl<F: Fn() -> Option<(String, u16, Epoch)> + Send + Sync + 'static> Locate for F {
    fn writer(&self) -> Option<(String, u16, Epoch)> {
        self()
    }
}

type Reply = Result<Vec<u8>, u32>;

/// One connection to the writer, shared by every request.
struct Conn {
    /// The writer's lease epoch, and the ones it descends from by clean
    /// handoffs (see `PeerExport::from`).
    epoch: Epoch,
    from: DurabilityChain,
    writer: Mutex<tokio::io::WriteHalf<tokio_rustls::client::TlsStream<TcpStream>>>,
    /// Requests sent and not answered: handle → (read length, reply).
    pending: SyncMutex<HashMap<u64, (Option<u32>, oneshot::Sender<Reply>)>>,
    next: AtomicU64,
    dead: AtomicBool,
    /// The task reading replies: stopped on `kill`, so the stream's read
    /// half goes with it (the write half goes with the last `Arc`, and
    /// nothing is written once dead), not left open until a timeout.
    reader: SyncMutex<Option<tokio::task::AbortHandle>>,
}

impl Conn {
    /// Fail everything pending: the connection is gone.
    fn kill(&self) {
        self.dead.store(true, Ordering::SeqCst);
        self.pending.lock().clear(); // dropped senders: the waiters see it
        if let Some(r) = self.reader.lock().take() {
            r.abort();
        }
    }
}

/// Kills its connection when dropped while armed (see `PeerIo::send`).
struct KillOnDrop<'a>(Option<&'a Conn>);

impl Drop for KillOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(c) = self.0.take() {
            c.kill();
        }
    }
}

/// What a proxy's acknowledged writes are owed (see the module docs).
#[derive(Default)]
struct Durability {
    /// The epoch of the writer the writes below were acknowledged by.
    epoch: Epoch,
    /// Writes acknowledged, and how many of them a flush covered.
    acked: u64,
    flushed: u64,
    /// Some acknowledged writes may be lost: the next flush fails.
    lost: bool,
}

impl Durability {
    fn from_lost(&self, c: &Conn) -> bool {
        !c.from.contains(self.epoch)
    }
}

/// A volume's I/O, proxied to its writer on another node.
pub struct PeerIo {
    durability: SyncMutex<Durability>,
    volume: DatasetName,
    connector: TlsConnector,
    locate: Arc<dyn Locate>,
    conn: Mutex<Option<Arc<Conn>>>,
    /// How long one request keeps being retried before it fails.
    retry_for: Duration,
    retired: AtomicBool,
    retiring: Notify,
    /// When a failed attempt was last logged (ms): at most one a while.
    logged_ms: AtomicU64,
}

/// How often a proxy that keeps failing says so.
const LOG_EVERY_MS: u64 = 5000;

impl PeerIo {
    pub fn new(volume: &DatasetName, connector: TlsConnector, locate: Arc<dyn Locate>) -> Self {
        PeerIo {
            durability: Default::default(),
            volume: volume.clone(),
            connector,
            locate,
            conn: Mutex::new(None),
            retry_for: Duration::from_secs(60),
            retired: AtomicBool::new(false),
            retiring: Notify::new(),
            logged_ms: AtomicU64::new(0),
        }
    }

    /// Keep retrying a request this long (default 60 s) before failing it.
    pub fn retry_for(mut self, d: Duration) -> Self {
        self.retry_for = d;
        self
    }

    /// Stop: requests waiting or retrying give up at once with an error
    /// `retired()` explains, so a `SwitchableIo` sends them to its next
    /// backend instead (this node took the volume over, say).
    pub fn retire(&self) {
        self.retired.store(true, Ordering::SeqCst);
        self.retiring.notify_waiters();
        if let Ok(mut c) = self.conn.try_lock()
            && let Some(c) = c.take()
        {
            c.kill();
        }
    }

    fn gone() -> FileSystemError {
        FileSystemError::Unavailable("peer i/o retired".into())
    }

    /// The live connection, or a new one to wherever the writer is now.
    async fn conn(&self) -> Result<Arc<Conn>, String> {
        let mut slot = self.conn.lock().await;
        if let Some(c) = slot.as_ref()
            && !c.dead.load(Ordering::SeqCst)
        {
            return Ok(c.clone());
        }
        *slot = None;
        let (addr, port, epoch) = self
            .locate
            .writer()
            .ok_or_else(|| format!("volume '{}' has no writer", self.volume))?;
        let c = tokio::time::timeout(CONNECT_TIMEOUT, self.connect(&addr, port, epoch))
            .await
            .map_err(|_| format!("{}:{}: timed out", addr, port))?
            .map_err(|e| format!("{}:{}: {}", addr, port, e))?;
        *slot = Some(c.clone());
        self.reached(&c);
        tracing::info!(
            "peer-io: '{}' proxied to {}:{} (epoch {})",
            self.volume,
            addr,
            port,
            epoch
        );
        Ok(c)
    }

    /// A connection to writer `c` is up: writes some other writer
    /// acknowledged and nobody flushed are lost, unless `c` took the
    /// volume over from that writer cleanly.
    fn reached(&self, c: &Conn) {
        let mut d = self.durability.lock();
        if d.epoch == c.epoch {
            return;
        }
        if d.acked > d.flushed && d.from_lost(c) {
            tracing::warn!(
                "peer-io: '{}': writes acknowledged at epoch {} were never flushed, and the \
                 writer now (epoch {}) didn't take over from that one cleanly: the next \
                 flush fails",
                self.volume,
                d.epoch,
                c.epoch
            );
            d.lost = true;
        }
        d.epoch = c.epoch;
        d.flushed = d.acked;
    }

    /// Acknowledged writes not covered by a flush yet, or already known
    /// lost (an unclean writer change seen, not yet reported by a flush):
    /// if this proxy is retired for a writer that didn't take over cleanly,
    /// they're lost. Ask once nothing is in flight (after `pause_owned`).
    pub fn unflushed(&self) -> bool {
        let d = self.durability.lock();
        d.lost || d.acked > d.flushed
    }

    /// Acknowledged writes already known lost and not yet reported (see
    /// `unflushed`): what a clean takeover must still report.
    #[cfg(test)]
    pub fn lost(&self) -> bool {
        self.durability.lock().lost
    }

    /// Whether a clean takeover, by a writer descended by clean handoffs
    /// from the writers in `from`, still owes a failed flush (I-22):
    /// writes already known lost, or acknowledged by a writer outside that
    /// chain and never flushed. An idle proxy never reconnected after its
    /// writer went, so `reached` never judged them; the chain made durable
    /// only what its writers acknowledged (H-19: any number of clean hops
    /// back, up to `DurabilityChain::MAX`). Ask once nothing is in flight.
    pub fn owed_on_handoff(&self, from: &DurabilityChain) -> bool {
        let d = self.durability.lock();
        d.lost || (!from.contains(d.epoch) && d.acked > d.flushed)
    }

    async fn connect(&self, addr: &str, port: u16, epoch: Epoch) -> Result<Arc<Conn>, String> {
        let tls = dial(&self.connector, addr, port).await?;
        let (rd, mut wr) = tokio::io::split(tls);
        wr.write_all(format!("{} {} {}\n", PREAMBLE, self.volume, epoch).as_bytes())
            .await
            .map_err(|e| e.to_string())?;
        wr.flush().await.map_err(|e| e.to_string())?;
        let mut rd = BufReader::new(rd);
        let answer = read_line(&mut rd).await.map_err(|e| e.to_string())?;
        let Some(ok) = answer.strip_prefix("OK ") else {
            return Err(answer.strip_prefix("ERR ").unwrap_or(&answer).to_string());
        };
        let from = ok
            .split(' ')
            .nth(1)
            .and_then(|f| f.parse::<DurabilityChain>().ok())
            .ok_or_else(|| format!("bad answer: {}", answer))?;
        let conn = Arc::new(Conn {
            epoch,
            from,
            writer: Mutex::new(wr),
            pending: SyncMutex::new(HashMap::new()),
            next: AtomicU64::new(1),
            dead: AtomicBool::new(false),
            reader: SyncMutex::new(None),
        });
        let c = conn.clone();
        let reader = tokio::spawn(async move {
            if let Err(e) = read_replies(rd, &c).await
                && !c.dead.load(Ordering::SeqCst)
            {
                tracing::warn!("peer-io: connection lost: {}", e);
            }
            c.kill();
        });
        *conn.reader.lock() = Some(reader.abort_handle());
        if conn.dead.load(Ordering::SeqCst) {
            // Died before the handle was stored: stop it now.
            reader.abort();
        }
        Ok(conn)
    }

    /// Send one request on `conn` and wait for its reply. Err(None): the
    /// connection failed (worth retrying); Err(Some(errno)): the writer
    /// answered with an error.
    async fn send(
        &self,
        conn: &Conn,
        cmd: u16,
        offset: u64,
        len: u32,
        data: &[u8],
    ) -> Result<Vec<u8>, Option<u32>> {
        let handle = conn.next.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        let read_len = (cmd == NBD_CMD_READ).then_some(len);
        conn.pending.lock().insert(handle, (read_len, tx));
        if conn.dead.load(Ordering::SeqCst) {
            conn.pending.lock().remove(&handle);
            return Err(None);
        }
        let mut msg = Vec::with_capacity(28 + data.len());
        msg.extend_from_slice(&NBD_REQUEST_MAGIC.to_be_bytes());
        msg.extend_from_slice(&0u16.to_be_bytes());
        msg.extend_from_slice(&cmd.to_be_bytes());
        msg.extend_from_slice(&handle.to_be_bytes());
        msg.extend_from_slice(&offset.to_be_bytes());
        msg.extend_from_slice(&len.to_be_bytes());
        msg.extend_from_slice(data);
        let sent = {
            let mut w = conn.writer.lock().await;
            // Killed while this waited for the stream: a frame cut short
            // may be on it, so nothing more may follow.
            if conn.dead.load(Ordering::SeqCst) {
                conn.pending.lock().remove(&handle);
                return Err(None);
            }
            // Dropped mid-write (a caller giving up), the stream would hold
            // part of a frame, and the next request's bytes would be read
            // as the rest of it: as data, written to the volume. Kill the
            // connection instead, unless the whole frame went out.
            let mut torn = KillOnDrop(Some(conn));
            let r = match w.write_all(&msg).await {
                Ok(()) => w.flush().await,
                Err(e) => Err(e),
            };
            // A failed write may have left part of a frame too: stay armed,
            // so the connection is killed (by `torn`, dropped before `w`)
            // before any waiting request can take the stream (audit A4).
            if r.is_ok() {
                torn.0 = None;
            }
            r
        };
        if sent.is_err() {
            conn.kill();
            return Err(None);
        }
        match rx.await {
            Ok(Ok(data)) => Ok(data),
            Ok(Err(errno)) => Err(Some(errno)),
            Err(_) => Err(None),
        }
    }

    /// A request, retried on failed connections until it's answered, the
    /// time runs out, or this is retired.
    async fn call(
        &self,
        cmd: u16,
        offset: u64,
        len: u32,
        data: &[u8],
    ) -> Result<Vec<u8>, FileSystemError> {
        let deadline = Instant::now() + self.retry_for;
        let mut pause = Duration::from_millis(50);
        loop {
            // Armed before the flag is looked at: a retire in between wakes it.
            let retiring = self.retiring.notified();
            tokio::pin!(retiring);
            retiring.as_mut().enable();
            if self.retired.load(Ordering::SeqCst) {
                return Err(Self::gone());
            }
            let attempt = async {
                let conn = self.conn().await.map_err(|e| (None, e))?;
                // What a flush sent now covers (acknowledged before it).
                let covers = self.durability.lock().acked;
                let r = self
                    .send(&conn, cmd, offset, len, data)
                    .await
                    .map_err(|e| (e, String::from("connection lost")))?;
                let mut d = self.durability.lock();
                if cmd == NBD_CMD_FLUSH {
                    if d.epoch == conn.epoch {
                        d.flushed = d.flushed.max(covers);
                    }
                } else if cmd != NBD_CMD_READ {
                    if d.epoch != conn.epoch {
                        // Acknowledged by a writer since replaced: can't tell.
                        d.lost = true;
                    }
                    d.acked += 1;
                }
                Ok(r)
            };
            let why = tokio::select! {
                r = attempt => match r {
                    Ok(data) => return Ok(data),
                    Err((Some(errno), _)) => return Err(errno_error(errno)),
                    Err((None, why)) => why,
                },
                _ = &mut retiring => return Err(Self::gone()),
            };
            let now = crate::types::now_ms();
            let last = self.logged_ms.load(Ordering::Relaxed);
            if now.saturating_sub(last) >= LOG_EVERY_MS
                && self
                    .logged_ms
                    .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                    .is_ok()
            {
                tracing::warn!("peer-io: '{}': {}; retrying", self.volume, why);
            }
            if Instant::now() >= deadline {
                return Err(FileSystemError::Unavailable(format!(
                    "volume '{}': its writer didn't answer for {:?}: {}",
                    self.volume, self.retry_for, why
                )));
            }
            tokio::select! {
                _ = tokio::time::sleep(pause) => {}
                _ = &mut retiring => return Err(Self::gone()),
            }
            pause = (pause * 2).min(Duration::from_secs(1));
        }
    }
}

impl Drop for PeerIo {
    fn drop(&mut self) {
        if let Some(c) = self.conn.get_mut().take() {
            c.kill();
        }
    }
}

/// What a writer's NBD error means here.
fn errno_error(errno: u32) -> FileSystemError {
    match errno {
        ENOSPC => FileSystemError::NoSpace("on the writer".into()),
        EIO => FileSystemError::Unavailable("the writer failed the request (EIO)".into()),
        e => FileSystemError::InvalidArgument(format!("the writer refused the request ({})", e)),
    }
}

/// Hand each reply on the connection to its waiting request.
async fn read_replies<R: tokio::io::AsyncRead + Unpin>(
    mut rd: R,
    conn: &Conn,
) -> std::io::Result<()> {
    loop {
        let mut hdr = [0u8; 16];
        rd.read_exact(&mut hdr).await?;
        if u32::from_be_bytes(hdr[0..4].try_into().unwrap()) != NBD_REPLY_MAGIC {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "bad reply magic",
            ));
        }
        let error = u32::from_be_bytes(hdr[4..8].try_into().unwrap());
        let handle = u64::from_be_bytes(hdr[8..16].try_into().unwrap());
        let Some((read_len, tx)) = conn.pending.lock().remove(&handle) else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("reply for unknown handle {}", handle),
            ));
        };
        let reply = match (error, read_len) {
            (0, Some(len)) => {
                let mut buf = vec![0u8; len as usize];
                rd.read_exact(&mut buf).await?;
                Ok(buf)
            }
            (0, None) => Ok(Vec::new()),
            (e, _) => Err(e),
        };
        let _ = tx.send(reply);
    }
}

#[async_trait]
impl VolumeIo for PeerIo {
    async fn read(&self, offset: u64, buf: &mut [u8]) -> Result<usize, FileSystemError> {
        let data = self
            .call(NBD_CMD_READ, offset, buf.len() as u32, &[])
            .await?;
        buf.copy_from_slice(&data);
        Ok(buf.len())
    }
    async fn write(&self, offset: u64, data: &[u8]) -> Result<usize, FileSystemError> {
        self.call(NBD_CMD_WRITE, offset, data.len() as u32, data)
            .await?;
        Ok(data.len())
    }
    async fn zero(&self, offset: u64, len: usize) -> Result<(), FileSystemError> {
        // NBD lengths are 32 bits: a bigger range goes as several.
        let mut done = 0usize;
        while done < len {
            let n = (len - done).min(1 << 30);
            self.call(NBD_CMD_WRITE_ZEROES, offset + done as u64, n as u32, &[])
                .await?;
            done += n;
        }
        Ok(())
    }
    async fn flush(&self) -> Result<(), FileSystemError> {
        self.call(NBD_CMD_FLUSH, 0, 0, &[]).await?;
        let lost = std::mem::take(&mut self.durability.lock().lost);
        self.lost_result(lost)
    }
    /// What this node has to commit for the volume: nothing (the writer
    /// commits). A flush makes what was written here durable there. Like
    /// `SwitchableIo::sync`, it reports writes known lost but leaves that
    /// for a client's flush to take: a sync is a client hanging up or the
    /// export going away, whose error nobody relying on the writes sees
    /// (structural triage I-24 review).
    async fn sync(&self) -> Result<(), FileSystemError> {
        self.call(NBD_CMD_FLUSH, 0, 0, &[]).await?;
        let lost = self.durability.lock().lost;
        self.lost_result(lost)
    }
    fn retired(&self) -> bool {
        self.retired.load(Ordering::SeqCst)
    }
}

impl PeerIo {
    fn lost_result(&self, lost: bool) -> Result<(), FileSystemError> {
        if lost {
            return Err(FileSystemError::Unavailable(format!(
                "volume '{}': writes acknowledged by its previous writer were lost with it",
                self.volume
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests/peer_io_tests.rs"]
mod tests;
