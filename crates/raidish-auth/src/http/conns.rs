//! Open connections and streams by who opened them, so a revocation (or
//! an expiry) can end them.
//!
//! A TLS connection registers its client certificate when its handshake
//! completes, and every request on it carries the registration as a
//! [`Peer`]. A stream upgraded off a request by a token's holder (a
//! WebSocket with `?access_token=`) registers the token
//! (`crate::auth::Stream`). Either way the entry lives as long as any clone
//! of its [`Lifeline`] does — not just as long as the HTTP connection: a
//! WebSocket upgrade hands the socket out of hyper, which then considers
//! the connection finished, so the stream's task has to hold it and watch
//! [`Lifeline::closed`] itself.
//!
//! [`Lifeline::closed`] resolves when the holder is revoked
//! ([`Connections::close`], [`Connections::close_token`],
//! [`Connections::close_issued_by`]) or when its certificate or token
//! expires (H-23): the handshake checks a certificate's validity once, and
//! a connection may outlive it by any amount.

use crate::trust::Trust;
use parking_lot::Mutex;
use raidish_types::pki::{KeyId, Serial};
use rustls::pki_types::CertificateDer;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;

/// Whose a registration is.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Holder {
    Cert(Serial),
    /// A token's (or access key's) id.
    Token(String),
}

/// Per holder: each registration's id, its certificate's issuer key id,
/// and its close signal.
type Entries = HashMap<Holder, HashMap<u64, (Option<KeyId>, watch::Sender<bool>)>>;

#[derive(Default)]
pub struct Connections {
    next: AtomicU64,
    open: Arc<Mutex<Entries>>,
    /// The node's revocations, checked once a registration is in (a
    /// revocation applied between the handshake and the registration
    /// would otherwise find nothing to close). Unset: nothing revoked.
    trust: OnceLock<Weak<Trust>>,
}

/// One registration: its close signal, and when it expires.
#[derive(Clone)]
pub struct Lifeline(Arc<Registration>);

struct Registration {
    holder: Holder,
    id: u64,
    closed: watch::Receiver<bool>,
    /// The certificate's `not_after`, the token's `exp`; None: never.
    until: Option<SystemTime>,
    open: Arc<Mutex<Entries>>,
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut open = self.open.lock();
        if let Some(m) = open.get_mut(&self.holder) {
            m.remove(&self.id);
            if m.is_empty() {
                open.remove(&self.holder);
            }
        }
    }
}

impl Lifeline {
    /// Resolves once the connection or stream is to end: its holder
    /// revoked, or its certificate or token expired.
    pub async fn closed(&self) {
        let mut rx = self.0.closed.clone();
        // The expiry is wall-clock time, a sleep monotonic: slept in short
        // steps, a clock stepped forward past it (NTP) is noticed within
        // one.
        let expired = async {
            let Some(t) = self.0.until else {
                return std::future::pending().await;
            };
            while let Ok(left) = t.duration_since(SystemTime::now()) {
                if left.is_zero() {
                    break;
                }
                tokio::time::sleep(left.min(EXPIRY_STEP)).await;
            }
        };
        tokio::select! {
            _ = rx.wait_for(|c| *c) => {}
            _ = expired => {}
        }
    }

    /// Whether its holder has been revoked (closed by a revocation, not
    /// its expiry).
    fn revoked(&self) -> bool {
        *self.0.closed.borrow()
    }

    /// Whether [`Lifeline::closed`] has resolved (or would at once).
    pub fn is_closed(&self) -> bool {
        *self.0.closed.borrow() || self.0.until.is_some_and(|t| SystemTime::now() >= t)
    }
}

/// One connection's client certificate, and its registration.
#[derive(Clone)]
pub struct Peer {
    der: CertificateDer<'static>,
    serial: Serial,
    life: Lifeline,
}

impl Peer {
    /// The leaf the client presented.
    pub fn cert(&self) -> &CertificateDer<'static> {
        &self.der
    }

    pub fn serial(&self) -> &Serial {
        &self.serial
    }

    /// Its registration.
    pub fn lifeline(&self) -> &Lifeline {
        &self.life
    }

    /// Resolves once the connection is to end ([`Lifeline::closed`]).
    pub async fn closed(&self) {
        self.life.closed().await
    }
}

/// How often a wait for an expiry looks at the wall clock again.
const EXPIRY_STEP: Duration = Duration::from_secs(60);

/// Unix ms as a time; None: past what a `SystemTime` can hold (never).
fn when(unix_ms: u64) -> Option<SystemTime> {
    UNIX_EPOCH.checked_add(Duration::from_millis(unix_ms))
}

/// When a certificate expiring at `not_after_ms` ends its connections;
/// None: never (the RFC 5280 "never" date, or anything from year 9000 on,
/// as `pki::CertInfo::never_expires`).
pub(crate) fn cert_until(not_after_ms: u64) -> Option<SystemTime> {
    let never_ms = ::time::Date::from_calendar_date(9000, ::time::Month::January, 1)
        .expect("a date")
        .midnight()
        .assume_utc()
        .unix_timestamp()
        * 1000;
    match not_after_ms >= never_ms as u64 {
        true => None,
        false => when(not_after_ms),
    }
}

impl Connections {
    pub fn new() -> Arc<Connections> {
        Arc::new(Connections::default())
    }

    /// Check registrations against `trust` (once; `Trust::new` does).
    pub(crate) fn checked_by(&self, trust: Weak<Trust>) {
        let _ = self.trust.set(trust);
    }

    fn trust(&self) -> Option<Arc<Trust>> {
        self.trust.get()?.upgrade()
    }

    fn insert(&self, holder: Holder, aki: Option<KeyId>, until: Option<SystemTime>) -> Lifeline {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = watch::channel(false);
        self.open
            .lock()
            .entry(holder.clone())
            .or_default()
            .insert(id, (aki, tx));
        Lifeline(Arc::new(Registration {
            holder,
            id,
            closed: rx,
            until,
            open: self.open.clone(),
        }))
    }

    /// Register a connection whose client presented `der`. Err: not a
    /// certificate we can read, or revoked since its handshake — the
    /// connection is to be refused.
    pub fn register(&self, der: CertificateDer<'static>) -> Result<Peer, String> {
        let facts = crate::ca::facts(&der)?;
        let aki = crate::ca::authority_key_id(&der);
        let life = self.insert(
            Holder::Cert(facts.serial.clone()),
            aki,
            cert_until(facts.not_after_ms),
        );
        // In first, then checked: a revocation applied before this check
        // is seen here, one applied after it finds the entry to close.
        if let Some(t) = self.trust() {
            t.check_leaf(&der)?;
        }
        if life.revoked() {
            return Err(format!("certificate {} revoked", facts.serial));
        }
        if life.is_closed() {
            return Err(format!("certificate {} has expired", facts.serial));
        }
        Ok(Peer {
            der,
            serial: facts.serial,
            life,
        })
    }

    /// Register a stream opened by the holder of token `id`, expiring at
    /// `exp` (unix seconds). Err: revoked or expired by now.
    pub fn register_token(&self, id: &str, exp: Option<i64>) -> Result<Lifeline, String> {
        // Before the epoch: long expired.
        let until = exp.and_then(|e| when(u64::try_from(e).unwrap_or(0).saturating_mul(1000)));
        let life = self.insert(Holder::Token(id.to_string()), None, until);
        if life.revoked() || self.trust().is_some_and(|t| t.token_revoked(id)) {
            return Err("token revoked".into());
        }
        if life.is_closed() {
            return Err("token expired".into());
        }
        Ok(life)
    }

    fn close_holder(&self, h: &Holder) -> usize {
        let open = self.open.lock();
        let Some(m) = open.get(h) else {
            return 0;
        };
        for (_, tx) in m.values() {
            let _ = tx.send(true);
        }
        m.len()
    }

    /// End every connection and stream of `serial`. How many there were.
    pub fn close(&self, serial: &Serial) -> usize {
        self.close_holder(&Holder::Cert(serial.clone()))
    }

    /// End every stream opened with token `id`. How many there were.
    pub fn close_token(&self, id: &str) -> usize {
        self.close_holder(&Holder::Token(id.to_string()))
    }

    /// End every connection and stream whose certificate the issuer with
    /// key id `ski` signed. How many there were.
    pub fn close_issued_by(&self, ski: &KeyId) -> usize {
        let open = self.open.lock();
        let mut n = 0;
        for (aki, tx) in open.values().flat_map(|m| m.values()) {
            if aki.as_ref() == Some(ski) {
                let _ = tx.send(true);
                n += 1;
            }
        }
        n
    }

    /// How many are open for `serial`.
    pub fn count(&self, serial: &Serial) -> usize {
        self.open
            .lock()
            .get(&Holder::Cert(serial.clone()))
            .map_or(0, |m| m.len())
    }

    /// How many are open for token `id`.
    pub fn count_token(&self, id: &str) -> usize {
        self.open
            .lock()
            .get(&Holder::Token(id.to_string()))
            .map_or(0, |m| m.len())
    }
}
