//! Who a request is from, as axum extractors over what `crate::http`
//! puts in each request (the [`crate::http::Peer`], the [`AuthState`] layer). Re-exported
//! as `crate::auth::*`. Only with the `http` feature.

use crate::auth::{AuthState, Principal, Via, now};
use crate::http::Refusal;
use crate::pki::{self, Role};
use axum::extract::FromRequestParts;
use axum::http::StatusCode;
use axum::http::request::Parts;
use std::sync::Arc;

/// A request's token: `Authorization: Bearer …`, or `?access_token=…`.
pub fn bearer(parts: &Parts) -> Option<String> {
    if let Some(h) = parts.headers.get(axum::http::header::AUTHORIZATION) {
        return h
            .to_str()
            .ok()?
            .strip_prefix("Bearer ")
            .map(|t| t.trim().to_string());
    }
    let q: Vec<(String, String)> = serde_urlencoded::from_str(parts.uri.query()?).ok()?;
    q.into_iter()
        .find(|(k, _)| k == "access_token")
        .map(|(_, v)| v)
}

/// One request's caller, worked out once.
#[derive(Clone)]
struct Resolved(Result<Principal, Refusal>);

fn resolve(parts: &Parts) -> Result<Principal, Refusal> {
    let Some(state) = parts.extensions.get::<Arc<AuthState>>() else {
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            "no authentication configured for this route".into(),
        ));
    };
    let Some(verifier) = &state.0 else {
        // No TLS: no authentication, everyone may do anything.
        return Ok(Principal {
            name: "anonymous".into(),
            role: Role::Node,
            via: Via::Open,
            exp: None,
        });
    };
    let unauthorized = |e: String| (StatusCode::UNAUTHORIZED, e);
    // The handshake has already checked a presented certificate's chain.
    if let Some(peer) = parts.extensions.get::<crate::http::Peer>() {
        // Revoked since the handshake: its connection is being closed.
        verifier
            .trust()
            .check_leaf(peer.cert())
            .map_err(unauthorized)?;
        let info = pki::inspect_der(peer.cert()).map_err(unauthorized)?;
        // H-23: the handshake checked its dates once; the connection may
        // have outlived them since.
        let exp = info.not_after.unix_timestamp();
        let forever = info.never_expires();
        if now() >= exp {
            return Err(unauthorized(format!(
                "client certificate expired {}",
                info.expiry()
            )));
        }
        let role = info
            .role
            .ok_or_else(|| unauthorized("client certificate has no raidish role (OU)".into()))?;
        return Ok(Principal {
            name: info.name,
            role,
            via: Via::Cert,
            exp: (!forever).then_some(exp),
        });
    }
    match bearer(parts) {
        Some(t) => verifier.verify_token(&t).map_err(unauthorized),
        None => Err(unauthorized(
            "authentication required: present a client certificate or a token \
             (raidish token create)"
                .into(),
        )),
    }
}

fn caller(parts: &mut Parts) -> Result<Principal, Refusal> {
    if let Some(Resolved(r)) = parts.extensions.get::<Resolved>() {
        return r.clone();
    }
    let r = resolve(parts);
    parts.extensions.insert(Resolved(r.clone()));
    r
}

/// Any authenticated caller. A newtype because `Principal` is plain data
/// (`crate::api_types`, shared with the web dashboard).
#[derive(Clone, Debug)]
pub struct Authed(pub Principal);

impl std::ops::Deref for Authed {
    type Target = Principal;
    fn deref(&self) -> &Principal {
        &self.0
    }
}

impl<S: Send + Sync> FromRequestParts<S> for Authed {
    type Rejection = Refusal;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Refusal> {
        caller(parts).map(Authed)
    }
}

/// What ends a stream (a WebSocket) upgraded off this request: its
/// caller's certificate or token revoked, or expired (H-23). None without
/// TLS. The handler holds it for the stream's life and stops when
/// [`Lifeline::closed`](crate::http::Lifeline::closed) resolves.
pub struct Stream(pub Option<crate::http::Lifeline>);

impl<S: Send + Sync> FromRequestParts<S> for Stream {
    type Rejection = Refusal;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Refusal> {
        let who = caller(parts)?;
        match &who.via {
            Via::Open => Ok(Stream(None)),
            Via::Cert => {
                let peer = parts.extensions.get::<crate::http::Peer>().ok_or((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "a certificate caller without its connection".to_string(),
                ))?;
                Ok(Stream(Some(peer.lifeline().clone())))
            }
            Via::Token(id) => {
                let state = parts.extensions.get::<Arc<AuthState>>();
                let Some(verifier) = state.and_then(|s| s.0.as_ref()) else {
                    return Err((
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "a token caller without authentication configured".into(),
                    ));
                };
                verifier
                    .trust()
                    .connections()
                    .register_token(id, who.exp)
                    .map(|l| Stream(Some(l)))
                    .map_err(|e| (StatusCode::UNAUTHORIZED, e))
            }
        }
    }
}

/// The caller, or why there is none (for routes that take either).
impl<S: Send + Sync> axum::extract::OptionalFromRequestParts<S> for Authed {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(
        parts: &mut Parts,
        _: &S,
    ) -> Result<Option<Self>, std::convert::Infallible> {
        Ok(caller(parts).ok().map(Authed))
    }
}

fn forbidden(p: &Principal, why: &str) -> Refusal {
    (
        StatusCode::FORBIDDEN,
        format!("{} '{}' may not do this{}", p.role, p.name, why),
    )
}

macro_rules! role_guard {
    ($name:ident, $doc:literal, |$p:ident| $ok:expr) => {
        #[doc = $doc]
        pub struct $name(pub Principal);

        impl<S: Send + Sync> FromRequestParts<S> for $name {
            type Rejection = Refusal;

            async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Refusal> {
                let $p = caller(parts)?;
                if $ok {
                    Ok($name($p))
                } else {
                    Err(forbidden(&$p, ""))
                }
            }
        }
    };
}

/// The header a node passes on an admin's request with: whose it is (for
/// the activity log, see `crate::events`). Believed only from nodes.
pub const ON_BEHALF: &str = "X-Raidish-On-Behalf-Of";

/// Who asked for a change: the caller, or the admin a node passes on a
/// request for (None: a node acting on its own).
pub struct Actor(pub Option<String>);

impl<S: Send + Sync> FromRequestParts<S> for Actor {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(
        parts: &mut Parts,
        _: &S,
    ) -> Result<Self, std::convert::Infallible> {
        let Ok(p) = caller(parts) else {
            return Ok(Actor(None));
        };
        if p.role == Role::Node {
            let on_behalf = parts
                .headers
                .get(ON_BEHALF)
                .and_then(|v| v.to_str().ok())
                .map(|n| n.chars().filter(|c| !c.is_control()).take(128).collect());
            return Ok(Actor(on_behalf));
        }
        Ok(Actor(Some(p.name)))
    }
}

role_guard!(CanRead, "Any authenticated caller.", |_p| true);
role_guard!(CanWrite, "Admins and nodes.", |p| p.role >= Role::Admin);
role_guard!(IsNode, "Nodes only (Raft between peers).", |p| p.role
    == Role::Node);
role_guard!(
    IsAdmin,
    "Admins only, by certificate or token (not nodes): for what only takes \
     authority away (revoking, sealing).",
    |p| p.role == Role::Admin
);

/// An admin, by its own certificate on this very connection: no token, no
/// node passing a request on. For everything that grants authority or
/// changes how the CA is unlocked (signing, enrollments, key slots), so a
/// leaked dashboard token can't, and a compromised node can't claim to
/// speak for an admin (see `docs/ca-service-plan.md` D8).
pub struct IsAdminCert(pub Principal);

impl<S: Send + Sync> FromRequestParts<S> for IsAdminCert {
    type Rejection = Refusal;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Refusal> {
        let p = caller(parts)?;
        if p.role == Role::Admin && p.via == Via::Cert && !parts.headers.contains_key(ON_BEHALF) {
            Ok(IsAdminCert(p))
        } else {
            Err(forbidden(
                &p,
                ": it takes an admin certificate, presented directly",
            ))
        }
    }
}

/// GET /api/v1/auth/whoami: who the server thinks you are (401 if nobody).
pub async fn whoami(p: Authed) -> crate::http::Json<Principal> {
    crate::http::Json(p.0)
}

/// The routes of this module.
pub fn router() -> axum::Router {
    axum::Router::new().route("/api/v1/auth/whoami", axum::routing::get(whoami))
}
