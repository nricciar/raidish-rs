//! What this node refuses, live (CA-2a, `docs/ca-service-plan.md` §3.7):
//! revoked certificates, certificates of revoked issuers, revoked tokens.
//!
//! One [`Trust`] per node, fed by the cluster as revocations are applied
//! (`PkiObserver`), and read by every check of a peer: the TLS verifiers
//! (`crate::tls`, `crate::http::LiveTrust`), each request's caller
//! (`crate::auth`) and the S3/SQS keys. A revocation also ends the peer's
//! open connections and streams ([`Connections`]).

use crate::http::Connections;
use parking_lot::RwLock;
use raidish_types::pki::{IssuerStatus, KeyId, PkiObserver, PkiState, Serial};
use std::collections::HashSet;
use std::sync::Arc;

/// The refused, as of the last state applied.
#[derive(Default, Debug)]
struct Revoked {
    serials: HashSet<Serial>,
    /// Revoked issuers' subject key ids: every leaf whose authority key id
    /// is one of these is refused, recorded or not.
    issuers: HashSet<KeyId>,
    /// Token (and access key) ids: the cluster's and the config's.
    tokens: HashSet<String>,
    /// [`cert_key_id`]s of the revoked certificates, and of the recorded
    /// ones whose issuer is revoked: S3/SQS keys made with a certificate.
    cert_keys: HashSet<String>,
}

/// The id an S3/SQS access key made with certificate `serial` carries
/// (8 bytes, hex: what fits an access key id), so revoking the
/// certificate revokes its keys (H-24).
pub fn cert_key_id(serial: &Serial) -> String {
    let mut h = blake3::Hasher::new();
    h.update(b"raidish-cert-key-v1\n");
    h.update(serial.as_str().as_bytes());
    h.finalize().to_hex()[..16].to_string()
}

pub struct Trust {
    revoked: RwLock<Arc<Revoked>>,
    /// `auth.revoked` from the config: always refused.
    configured: Vec<String>,
    conns: Arc<Connections>,
}

impl std::fmt::Debug for Trust {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Trust").finish_non_exhaustive()
    }
}

impl Trust {
    /// Refusing only the token ids `configured` (`auth.revoked`) until the
    /// cluster's CA is observed.
    pub fn new(configured: Vec<String>) -> Arc<Trust> {
        let revoked = Revoked {
            tokens: configured.iter().cloned().collect(),
            ..Default::default()
        };
        Arc::new_cyclic(|me| {
            let conns = Connections::new();
            conns.checked_by(me.clone());
            Trust {
                revoked: RwLock::new(Arc::new(revoked)),
                configured,
                conns,
            }
        })
    }

    /// This node's open connections and streams, by peer serial.
    pub fn connections(&self) -> &Arc<Connections> {
        &self.conns
    }

    fn current(&self) -> Arc<Revoked> {
        self.revoked.read().clone()
    }

    /// Whether the certificate `der` (a leaf that has passed its chain
    /// check) is still good: not revoked, nor signed by a revoked issuer.
    pub fn check_leaf(&self, der: &[u8]) -> Result<(), String> {
        let r = self.current();
        if r.serials.is_empty() && r.issuers.is_empty() {
            return Ok(());
        }
        let serial = crate::ca::facts(der)?.serial;
        if r.serials.contains(&serial) {
            return Err(format!("certificate {} is revoked", serial));
        }
        if let Some(aki) = crate::ca::authority_key_id(der)
            && r.issuers.contains(&aki)
        {
            return Err(format!(
                "certificate {} was issued by a revoked issuer",
                serial
            ));
        }
        Ok(())
    }

    /// Whether token (or access key) `id` is revoked.
    pub fn token_revoked(&self, id: &str) -> bool {
        self.current().tokens.contains(id)
    }

    /// Whether the certificate an access key's [`cert_key_id`] names is
    /// revoked.
    pub fn cert_key_revoked(&self, id: &str) -> bool {
        self.current().cert_keys.contains(id)
    }
}

impl PkiObserver for Trust {
    fn observe_pki(&self, pki: Option<&PkiState>) {
        let mut next = Revoked {
            tokens: self.configured.iter().cloned().collect(),
            ..Default::default()
        };
        if let Some(pki) = pki {
            next.serials.extend(pki.revoked_certs.keys().cloned());
            next.tokens
                .extend(pki.revoked_tokens.keys().map(|t| t.as_str().to_string()));
            let mut gone_issuers = HashSet::new();
            for (id, issuer) in &pki.issuers {
                if matches!(issuer.status, IssuerStatus::Revoked { .. }) {
                    next.issuers.insert(issuer.ski.clone());
                    // Its own certificate too (a client never presents
                    // it, but a chain check might see it).
                    next.serials.insert(issuer.serial.clone());
                    gone_issuers.insert(*id);
                }
            }
            // A key carries its certificate's serial only (hashed), not
            // its issuer: what a revoked issuer signed, as recorded.
            let issued_by_gone = pki
                .certs
                .iter()
                .filter(|(_, c)| gone_issuers.contains(&c.issuer))
                .map(|(s, _)| s);
            next.cert_keys = next
                .serials
                .iter()
                .chain(issued_by_gone)
                .map(cert_key_id)
                .collect();
        }
        let next = Arc::new(next);
        let prev = std::mem::replace(&mut *self.revoked.write(), next.clone());
        // What's newly refused can't keep what it has open.
        for s in next.serials.difference(&prev.serials) {
            self.conns.close(s);
        }
        for ski in next.issuers.difference(&prev.issuers) {
            self.conns.close_issued_by(ski);
        }
        for t in next.tokens.difference(&prev.tokens) {
            self.conns.close_token(t);
        }
    }
}

#[cfg(test)]
#[path = "tests/trust_tests.rs"]
mod tests;
