use super::*;
use crate::ca::{LeafSpec, Signer, create_issuer, create_root, facts, first_der, generate_csr};
use crate::net::Revocable;
use raidish_types::pki::{
    CertFingerprint, IssuerId, IssuerRecord, KdfParams, KeySlot, ProfileKind, Revocation,
    RevocationReason, SealConfig, SealedBlob, SlotKind, TokenId, TrustAnchor,
};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn blob() -> SealedBlob {
    SealedBlob {
        v: 1,
        nonce: [0; 12],
        ct: vec![],
    }
}

struct Ca {
    root_pem: String,
    root_key: zeroize::Zeroizing<String>,
    issuer: Signer,
}

fn ca() -> Ca {
    crate::tls::install_provider();
    let (root_pem, root_key) = create_root("test root", 7300).unwrap();
    let (issuer_pem, issuer_key) = create_issuer("issuer", &root_pem, &root_key, 730).unwrap();
    Ca {
        issuer: Signer::new(IssuerId(1), &issuer_pem, &issuer_key).unwrap(),
        root_pem,
        root_key,
    }
}

fn leaf(signer: &Signer, cn: &str) -> Vec<u8> {
    let (_key, csr) = generate_csr("ignored").unwrap();
    let issued = signer
        .sign(
            &csr,
            &LeafSpec {
                profile: ProfileKind::Admin,
                cn: cn.into(),
                sans: vec![],
                days: 30,
                life_s: None,
            },
        )
        .unwrap();
    first_der(&issued.cert_pem).unwrap().to_vec()
}

fn record(pem: &str, status: IssuerStatus) -> IssuerRecord {
    let f = facts(&first_der(pem).unwrap()).unwrap();
    IssuerRecord {
        cert_pem: pem.into(),
        serial: f.serial,
        ski: f.ski,
        not_after_ms: f.not_after_ms,
        sealed_key: blob(),
        status,
    }
}

fn state(ca: &Ca) -> PkiState {
    PkiState {
        anchor: TrustAnchor {
            cert_pem: ca.root_pem.clone(),
            fingerprint: CertFingerprint([1; 32]),
            sealed_key: None,
        },
        issuers: BTreeMap::from([(
            IssuerId(1),
            record(&ca.issuer.cert_pem, IssuerStatus::Active),
        )]),
        token_signer: None,
        seal: SealConfig {
            cluster_id: [7; 16],
            slots: vec![KeySlot {
                id: "recovery".into(),
                label: "recovery key".into(),
                kind: SlotKind::RecoveryKey(KdfParams {
                    salt: [0; 16],
                    m_kib: 8,
                    t: 1,
                    p: 1,
                }),
                wrapped_dek: blob(),
            }],
            epoch: 0,
        },
        certs: BTreeMap::new(),
        revoked_certs: BTreeMap::new(),
        revoked_tokens: BTreeMap::new(),
        enrollments: BTreeMap::new(),
        profiles: BTreeMap::new(),
        crl: None,
        root_crl: None,
        generation: 1,
    }
}

fn revocation() -> Revocation {
    Revocation {
        reason: RevocationReason::KeyCompromise,
        at_ms: 1,
        expires_ms: None,
        issuer: None,
    }
}

#[test]
fn a_revoked_serial_is_refused_once_observed() {
    let ca = ca();
    let (a, b) = (leaf(&ca.issuer, "a"), leaf(&ca.issuer, "b"));
    let trust = Trust::new(vec![]);
    let mut pki = state(&ca);
    trust.observe_pki(Some(&pki));
    assert!(trust.check_leaf(&a).is_ok() && trust.check_leaf(&b).is_ok());
    pki.revoked_certs
        .insert(facts(&a).unwrap().serial, revocation());
    trust.observe_pki(Some(&pki));
    assert!(trust.check_leaf(&a).unwrap_err().contains("revoked"));
    assert!(trust.check_leaf(&b).is_ok());
    // Gone from the state (pruned, or another CA): good again.
    trust.observe_pki(None);
    assert!(trust.check_leaf(&a).is_ok());
}

#[test]
fn a_revoked_issuers_leaves_are_refused_by_key_id() {
    let ca = ca();
    // A second issuer, revoked: its key mints a leaf the registry never saw.
    let (pem2, key2) = create_issuer("issuer 2", &ca.root_pem, &ca.root_key, 730).unwrap();
    let issuer2 = Signer::new(IssuerId(2), &pem2, &key2).unwrap();
    let off_the_books = leaf(&issuer2, "mallory");
    let good = leaf(&ca.issuer, "alice");
    let trust = Trust::new(vec![]);
    let mut pki = state(&ca);
    pki.issuers.insert(
        IssuerId(2),
        record(&pem2, IssuerStatus::Revoked { at_ms: 1 }),
    );
    trust.observe_pki(Some(&pki));
    assert!(
        trust
            .check_leaf(&off_the_books)
            .unwrap_err()
            .contains("revoked issuer")
    );
    assert!(trust.check_leaf(&good).is_ok());
}

#[test]
fn configured_token_ids_stay_with_the_clusters() {
    let ca = ca();
    let trust = Trust::new(vec!["00000000000000aa".into()]);
    assert!(trust.token_revoked("00000000000000aa"));
    let mut pki = state(&ca);
    let id = TokenId::parse("00000000000000bb").unwrap();
    pki.revoked_tokens.insert(id, revocation());
    trust.observe_pki(Some(&pki));
    assert!(trust.token_revoked("00000000000000aa"));
    assert!(trust.token_revoked("00000000000000bb"));
    assert!(!trust.token_revoked("00000000000000cc"));
    trust.observe_pki(None);
    assert!(trust.token_revoked("00000000000000aa"));
    assert!(!trust.token_revoked("00000000000000bb"));
}

#[test]
fn a_verifier_refuses_what_its_trust_does() {
    let ca = ca();
    let trust = Trust::new(vec![]);
    let v = crate::auth::Verifier::new(crate::ca::pem_certs(&ca.root_pem).unwrap(), vec![])
        .unwrap()
        .with_trust(trust.clone());
    assert!(!v.is_revoked("00000000000000bb"));
    let mut pki = state(&ca);
    pki.revoked_tokens
        .insert(TokenId::parse("00000000000000bb").unwrap(), revocation());
    trust.observe_pki(Some(&pki));
    assert!(v.is_revoked("00000000000000bb"), "S3/SQS keys read it live");
}

#[tokio::test]
async fn revoking_closes_what_is_open_and_only_that() {
    let ca = ca();
    let (a, b) = (leaf(&ca.issuer, "a"), leaf(&ca.issuer, "b"));
    let trust = Trust::new(vec![]);
    let conns = trust.connections();
    let pa = conns.register(a.clone().into()).unwrap();
    let pb = conns.register(b.clone().into()).unwrap();
    let mut pki = state(&ca);
    trust.observe_pki(Some(&pki));
    pki.revoked_certs
        .insert(facts(&a).unwrap().serial, revocation());
    trust.observe_pki(Some(&pki));
    tokio::time::timeout(Duration::from_secs(1), pa.closed())
        .await
        .expect("a's connection is closed");
    assert!(
        tokio::time::timeout(Duration::from_millis(100), pb.closed())
            .await
            .is_err(),
        "b's stays open"
    );
}

#[tokio::test]
async fn revoking_an_issuer_closes_its_leaves_connections() {
    let ca = ca();
    let (pem2, key2) = create_issuer("issuer 2", &ca.root_pem, &ca.root_key, 730).unwrap();
    let issuer2 = Signer::new(IssuerId(2), &pem2, &key2).unwrap();
    let trust = Trust::new(vec![]);
    let p = trust
        .connections()
        .register(leaf(&issuer2, "x").into())
        .unwrap();
    let mut pki = state(&ca);
    pki.issuers
        .insert(IssuerId(2), record(&pem2, IssuerStatus::Retired));
    trust.observe_pki(Some(&pki));
    pki.issuers.get_mut(&IssuerId(2)).unwrap().status = IssuerStatus::Revoked { at_ms: 2 };
    trust.observe_pki(Some(&pki));
    tokio::time::timeout(Duration::from_secs(1), p.closed())
        .await
        .expect("closed with its issuer");
}

#[tokio::test]
async fn a_revocable_stream_fails_once_its_peer_is_closed() {
    let ca = ca();
    let der = leaf(&ca.issuer, "a");
    let trust = Trust::new(vec![]);
    let peer = trust.connections().register(der.clone().into()).unwrap();
    let serial = peer.serial().clone();
    let (mine, mut theirs) = tokio::io::duplex(64);
    let mut s = Revocable::new(mine, Some(peer));
    theirs.write_all(b"hi").await.unwrap();
    let mut buf = [0u8; 2];
    s.read_exact(&mut buf).await.unwrap();
    assert_eq!(&buf, b"hi");
    // A read waiting when the revocation comes ends with it.
    let reading = tokio::spawn(async move {
        let mut buf = [0u8; 1];
        let r = s.read(&mut buf).await;
        (r, s)
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    trust.connections().close(&serial);
    let (r, mut s) = tokio::time::timeout(Duration::from_secs(1), reading)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(r.unwrap_err().kind(), std::io::ErrorKind::ConnectionAborted);
    assert!(s.write_all(b"x").await.is_err(), "writes fail too");
    // Without a registration: a plain stream.
    let (mine, mut theirs) = tokio::io::duplex(64);
    let mut s = Revocable::new(mine, None);
    theirs.write_all(b"ok").await.unwrap();
    s.read_exact(&mut buf).await.unwrap();
    assert_eq!(&buf, b"ok");
}

#[tokio::test]
async fn a_split_stream_wakes_its_parked_reader_after_another_task_wrote() {
    // As NBD over peer_io: the read half parked in one task, a reply
    // written from another that then ends. The revocation must reach the
    // reader.
    let ca = ca();
    let trust = Trust::new(vec![]);
    let peer = trust
        .connections()
        .register(leaf(&ca.issuer, "a").into())
        .unwrap();
    let serial = peer.serial().clone();
    let (mine, mut theirs) = tokio::io::duplex(64);
    let (mut rd, mut wr) = tokio::io::split(Revocable::new(mine, Some(peer)));
    let reading = tokio::spawn(async move {
        let mut buf = [0u8; 1];
        rd.read(&mut buf).await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    tokio::spawn(async move {
        wr.write_all(b"reply").await.unwrap();
        wr.flush().await.unwrap();
    })
    .await
    .unwrap();
    let mut got = [0u8; 5];
    theirs.read_exact(&mut got).await.unwrap();
    trust.connections().close(&serial);
    let r = tokio::time::timeout(Duration::from_secs(1), reading)
        .await
        .expect("the parked reader is woken")
        .unwrap();
    assert_eq!(r.unwrap_err().kind(), std::io::ErrorKind::ConnectionAborted);
}

fn short_leaf(signer: &Signer, cn: &str, life_s: u64) -> Vec<u8> {
    let (_key, csr) = generate_csr("ignored").unwrap();
    let issued = signer
        .sign(
            &csr,
            &LeafSpec {
                profile: ProfileKind::Admin,
                cn: cn.into(),
                sans: vec![],
                days: 30,
                life_s: Some(life_s),
            },
        )
        .unwrap();
    first_der(&issued.cert_pem).unwrap().to_vec()
}

/// H-23: a connection outliving its certificate is ended when it expires,
/// and an expired one can't register at all.
#[tokio::test]
async fn h23_a_connection_ends_when_its_certificate_expires() {
    let ca = ca();
    let der = short_leaf(&ca.issuer, "brief", 2);
    let trust = Trust::new(vec![]);
    let p = trust.connections().register(der.clone().into()).unwrap();
    let long = trust
        .connections()
        .register(leaf(&ca.issuer, "lasting").into())
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), p.closed())
        .await
        .expect("closed at its not_after");
    assert!(!long.lifeline().is_closed());
    let Err(e) = trust.connections().register(der.into()) else {
        panic!("expired: refused");
    };
    assert!(e.contains("expired"), "{}", e);
}

/// H-23: a revocation applied between the handshake (which checked the
/// certificate) and the registration found nothing to close; the
/// registration checks again once it is in.
#[test]
fn h23_a_certificate_revoked_before_it_registers_is_refused() {
    let ca = ca();
    let der = leaf(&ca.issuer, "late");
    let trust = Trust::new(vec![]);
    let mut pki = state(&ca);
    pki.revoked_certs
        .insert(facts(&der).unwrap().serial, revocation());
    trust.observe_pki(Some(&pki));
    let serial = facts(&der).unwrap().serial;
    let Err(e) = trust.connections().register(der.into()) else {
        panic!("revoked: refused");
    };
    assert!(e.contains("revoked"), "{}", e);
    assert_eq!(
        trust.connections().count(&serial),
        0,
        "and not left registered"
    );
}

/// H-23: a stream opened with a token is ended when the token is revoked
/// or expires, and a revoked or expired one can't open one.
#[tokio::test]
async fn h23_a_tokens_streams_end_when_it_is_revoked_or_expires() {
    let ca = ca();
    let trust = Trust::new(vec![]);
    let conns = trust.connections();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let a = conns.register_token("00000000000000aa", None).unwrap();
    let b = conns.register_token("00000000000000bb", None).unwrap();
    let brief = conns
        .register_token("00000000000000cc", Some(now + 2))
        .unwrap();
    assert_eq!(conns.count_token("00000000000000aa"), 1);
    let mut pki = state(&ca);
    pki.revoked_tokens
        .insert(TokenId::parse("00000000000000aa").unwrap(), revocation());
    trust.observe_pki(Some(&pki));
    tokio::time::timeout(Duration::from_secs(1), a.closed())
        .await
        .expect("a's stream is closed");
    assert!(!b.is_closed(), "b's stays open");
    tokio::time::timeout(Duration::from_secs(5), brief.closed())
        .await
        .expect("closed at its exp");
    assert!(conns.register_token("00000000000000aa", None).is_err());
    assert!(
        conns
            .register_token("00000000000000dd", Some(now - 1))
            .is_err()
    );
    drop(a);
    assert_eq!(conns.count_token("00000000000000aa"), 0);
}

/// H-23: each request on a connection checks its certificate's dates, not
/// just the handshake; the caller's expiry is the certificate's.
#[tokio::test]
async fn h23_a_request_after_the_certificate_expired_is_refused() {
    use axum::extract::FromRequestParts;
    let ca = ca();
    let trust = Trust::new(vec![]);
    let v = crate::auth::Verifier::new(crate::ca::pem_certs(&ca.root_pem).unwrap(), vec![])
        .unwrap()
        .with_trust(trust.clone());
    let state = Arc::new(crate::auth::AuthState(Some(v)));
    let der = short_leaf(&ca.issuer, "brief", 2);
    let peer = trust.connections().register(der.into()).unwrap();
    let ask = || {
        let (mut parts, ()) = axum::http::Request::new(()).into_parts();
        parts.extensions.insert(state.clone());
        parts.extensions.insert(peer.clone());
        parts
    };
    let who = crate::auth::Authed::from_request_parts(&mut ask(), &())
        .await
        .unwrap();
    assert!(
        who.exp.is_some(),
        "a certificate caller's expiry is its not_after"
    );
    tokio::time::sleep(Duration::from_millis(3100)).await;
    let Err((code, why)) = crate::auth::Authed::from_request_parts(&mut ask(), &()).await else {
        panic!("expired: refused");
    };
    assert_eq!(code, axum::http::StatusCode::UNAUTHORIZED);
    assert!(why.contains("expired"), "{}", why);
}

/// H-24: an S3/SQS key made with a certificate names it by
/// `cert_key_id`; revoking the certificate, or the issuer of a recorded
/// one, revokes the key.
#[test]
fn h24_a_certificates_keys_are_revoked_with_it_or_its_issuer() {
    let ca = ca();
    let (pem2, key2) = create_issuer("issuer 2", &ca.root_pem, &ca.root_key, 730).unwrap();
    let issuer2 = Signer::new(IssuerId(2), &pem2, &key2).unwrap();
    let (a, b, c) = (
        leaf(&ca.issuer, "a"),
        leaf(&ca.issuer, "b"),
        leaf(&issuer2, "c"),
    );
    let key = |d: &[u8]| cert_key_id(&facts(d).unwrap().serial);
    assert_ne!(key(&a), key(&b));
    let trust = Trust::new(vec![]);
    let mut pki = state(&ca);
    pki.issuers
        .insert(IssuerId(2), record(&pem2, IssuerStatus::Active));
    let f = facts(&c).unwrap();
    pki.certs.insert(
        f.serial.clone(),
        raidish_types::pki::IssuedCert {
            identity: raidish_types::pki::Identity {
                cn: "c".into(),
                profile: ProfileKind::Admin,
                sans: vec![],
                member: None,
            },
            issuer: IssuerId(2),
            not_before_ms: f.not_before_ms,
            not_after_ms: f.not_after_ms,
            renews: None,
        },
    );
    trust.observe_pki(Some(&pki));
    assert!(![&a, &b, &c].iter().any(|d| trust.cert_key_revoked(&key(d))));
    pki.revoked_certs
        .insert(facts(&a).unwrap().serial, revocation());
    pki.issuers.get_mut(&IssuerId(2)).unwrap().status = IssuerStatus::Revoked { at_ms: 2 };
    trust.observe_pki(Some(&pki));
    assert!(trust.cert_key_revoked(&key(&a)), "its certificate revoked");
    assert!(trust.cert_key_revoked(&key(&c)), "its issuer revoked");
    assert!(!trust.cert_key_revoked(&key(&b)));
    assert!(!trust.token_revoked(&key(&a)), "not a token id");
}

/// H-23 (review): a certificate that never expires (RFC 5280's 9999-12-31,
/// or anything from year 9000) gives its connections no expiry at all,
/// like `auth::resolve`'s; a date past what the clock holds is no panic.
#[test]
fn h23_a_certificate_that_never_expires_gives_no_expiry() {
    use crate::http::cert_until;
    assert_eq!(cert_until(253_402_300_799_000), None, "9999-12-31");
    assert_eq!(cert_until(u64::MAX), None);
    let soon = 4_000_000_000_000;
    assert_eq!(
        cert_until(soon),
        Some(std::time::UNIX_EPOCH + Duration::from_millis(soon))
    );
}
