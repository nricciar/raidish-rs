//! Access keys made from tokens: what they say, who may make which,
//! expiry and revocation.

use super::*;
use crate::frontend::keys::{AccessKey, ServiceAuth};
use crate::frontend::testing::Fixture;
use crate::sigv4::{AuthError, Keys};
use raidish_types::pki::Serial;

fn caller(role: Role, via: Via, exp: Option<i64>) -> Principal {
    Principal {
        name: "alice".into(),
        role,
        via,
        exp,
    }
}

fn req(role: Option<&str>, expires: Option<&str>) -> KeyRequest {
    KeyRequest {
        token: None,
        role: role.map(str::to_string),
        expires: expires.map(str::to_string),
    }
}

#[test]
fn keys_from_tokens_and_certs() {
    let sk = [9u8; 32];
    let tok = caller(
        Role::Admin,
        Via::Token("00112233aabbccdd".into()),
        Some(4_000_000_000),
    );
    let k = make_key(&tok, None, &req(None, None), &sk).unwrap();
    // The token's id, role and expiry.
    assert_eq!(k.id, "00112233aabbccdd");
    let a = AccessKey::parse(&k.access_key_id).unwrap();
    assert_eq!((a.role, a.exp), (Role::Admin, Some(4_000_000_000)));
    assert_eq!(k.secret_access_key, keys::secret(&sk, &k.access_key_id));
    // Narrower: readonly, shorter.
    let k = make_key(&tok, None, &req(Some("readonly"), Some("1h")), &sk).unwrap();
    let a = AccessKey::parse(&k.access_key_id).unwrap();
    assert_eq!(a.role, Role::Readonly);
    assert!(a.exp.unwrap() < 4_000_000_000);
    // Not wider than the caller.
    let ro = caller(Role::Readonly, Via::Token("0011223344556677".into()), None);
    assert_eq!(
        make_key(&ro, None, &req(Some("admin"), None), &sk)
            .unwrap_err()
            .0,
        axum::http::StatusCode::FORBIDDEN
    );
    assert!(make_key(&ro, None, &req(Some("node"), None), &sk).is_err());
    // A node (certificate) makes admin keys of its certificate's id.
    let node = caller(Role::Node, Via::Cert, None);
    let serial = Serial::parse("0a0b0c").unwrap();
    let k = make_key(&node, Some(&serial), &req(None, None), &sk).unwrap();
    assert_eq!((k.role.as_str(), k.expires), ("admin", None));
    assert_eq!(k.id, raidish_auth::trust::cert_key_id(&serial));
}

#[test]
fn checking_keys() {
    let fx = Fixture::new(vec!["00112233aabbccdd".into()]);
    let k = fx.service_key.clone();
    let auth = ServiceAuth::new(
        "us-east-1".into(),
        fx.verifier.clone(),
        Arc::new(move || Some(k.clone())),
    );
    let (id, secret) = fx.key(Role::Admin);
    assert_eq!(auth.secret(&id).unwrap(), secret);
    assert_eq!(auth.role(&id), Role::Admin);
    // Revoked (its token's id).
    let (revoked, _) = keys::mint(
        &fx.service_key,
        &AccessKey {
            id: "00112233aabbccdd".into(),
            role: Role::Admin,
            exp: None,
            internal: false,
            cert: false,
        },
    )
    .unwrap();
    assert_eq!(auth.secret(&revoked), Err(AuthError::UnknownKey));
    // Expired.
    let (old, _) = keys::mint(
        &fx.service_key,
        &AccessKey {
            id: keys::random_id(),
            role: Role::Admin,
            exp: Some(1000),
            internal: false,
            cert: false,
        },
    )
    .unwrap();
    assert_eq!(auth.secret(&old), Err(AuthError::KeyExpired));
    assert_eq!(
        auth.secret("AKIAIOSFODNN7EXAMPLE"),
        Err(AuthError::UnknownKey)
    );
    // No service key yet: nothing is accepted.
    let none = ServiceAuth::new("us-east-1".into(), fx.verifier.clone(), Arc::new(|| None));
    assert_eq!(none.secret(&id), Err(AuthError::UnknownKey));
}

/// A node's own keys say so, and the flag is covered by the secret: a
/// client's key with the flag set is another key, unknown to its secret.
#[test]
fn internal_keys_are_marked_and_the_mark_is_signed() {
    let fx = Fixture::new(vec![]);
    let k = fx.service_key.clone();
    let auth = ServiceAuth::new(
        "us-east-1".into(),
        fx.verifier.clone(),
        Arc::new(move || Some(k.clone())),
    );
    let (id, secret) = auth.internal().unwrap();
    assert!(auth.is_internal(&id));
    assert_eq!(auth.role(&id), crate::pki::Role::Admin);
    assert_eq!(auth.secret(&id).unwrap(), secret);

    let (user, user_secret) = fx.key(crate::pki::Role::Admin);
    assert!(!auth.is_internal(&user));
    let mut parsed = AccessKey::parse(&user).unwrap();
    parsed.internal = true;
    let flagged = parsed.encode().unwrap();
    assert_ne!(flagged, user);
    assert!(auth.is_internal(&flagged));
    assert_ne!(auth.secret(&flagged).unwrap(), user_secret);
}

/// H-24: a key made with a certificate expires with it (or sooner, as
/// asked), carries its serial (hashed), and is refused once the
/// certificate is revoked; a token's key with the same id is not.
#[test]
fn h24_a_certificates_key_expires_and_is_revoked_with_it() {
    let sk = [9u8; 32];
    let serial = Serial::parse("0a0b0c").unwrap();
    let admin = caller(Role::Admin, Via::Cert, Some(4_000_000_000));
    let k = make_key(&admin, Some(&serial), &req(None, Some("36500d")), &sk).unwrap();
    let a = AccessKey::parse(&k.access_key_id).unwrap();
    assert_eq!(a.exp, Some(4_000_000_000), "no longer than the certificate");
    assert!(a.cert);
    assert_eq!(a.id, raidish_auth::trust::cert_key_id(&serial));
    assert!(
        make_key(&admin, None, &req(None, None), &sk).is_err(),
        "a certificate caller's key needs its certificate"
    );
    // The flag is covered by the secret.
    let mut flipped = a.clone();
    flipped.cert = false;
    assert_ne!(
        keys::secret(&sk, &flipped.encode().unwrap()),
        k.secret_access_key
    );

    let trust = raidish_auth::trust::Trust::new(vec![]);
    let verifier = Arc::new(
        raidish_auth::auth::Verifier::new(vec![], vec![])
            .unwrap()
            .with_trust(trust.clone()),
    );
    let auth = ServiceAuth::new(
        "us-east-1".into(),
        verifier,
        Arc::new(move || Some(sk.to_vec())),
    );
    assert_eq!(auth.secret(&k.access_key_id).unwrap(), k.secret_access_key);
    use raidish_types::pki::PkiObserver;
    trust.observe_pki(Some(&raidish_auth::testing::pki_revoking(&[serial])));
    assert_eq!(auth.secret(&k.access_key_id), Err(AuthError::UnknownKey));
    assert!(
        auth.secret(&flipped.encode().unwrap()).is_ok(),
        "only certificate keys"
    );
}

/// H-24 (review): an `expires` too large to add to now is refused (400),
/// not a panic; one past what a key can say (u32 seconds, 2106) is
/// answered as the key has it.
#[test]
fn h24_an_oversized_expiry_is_refused_or_clamped() {
    let sk = [9u8; 32];
    let tok = caller(Role::Admin, Via::Token("00112233aabbccdd".into()), None);
    let (status, _) = make_key(&tok, None, &req(None, Some("9223372036854775000s")), &sk)
        .map(|_| ())
        .unwrap_err();
    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST);
    let k = make_key(&tok, None, &req(None, Some("36500000d")), &sk).unwrap();
    let a = AccessKey::parse(&k.access_key_id).unwrap();
    assert_eq!(k.expires, a.exp, "answered as the key says");
    assert_eq!(k.expires, Some(i64::from(u32::MAX)));
}
