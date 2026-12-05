//! `POST /api/v1/services/keys`: trade a token (or an admin certificate)
//! for an S3/SQS access key (see [`super::keys`]).

use super::keys::{self, AccessKey};
use crate::auth::{AuthState, Authed, Principal, Via};
use crate::cluster::Cluster;
use crate::pki::Role;
use axum::extract::{Extension, State};
use axum::http::StatusCode as Status;
use raidish_auth::http::{Json, Peer, Refusal};
use raidish_auth::trust::cert_key_id;
use raidish_types::pki::Serial;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Deserialize, Default, Debug)]
pub struct KeyRequest {
    /// The token to make it from (instead of whoever is asking: lets the
    /// command line, which has a certificate, make a key for a token).
    #[serde(default)]
    pub token: Option<String>,
    /// readonly or admin (default: the caller's role, at most admin).
    #[serde(default)]
    pub role: Option<String>,
    /// Lifetime (`90d`, `12h`...), at most the token's.
    #[serde(default)]
    pub expires: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct KeyResponse {
    pub access_key_id: String,
    pub secret_access_key: String,
    /// What revokes it (`auth.revoked`): the token's id, for a token's key.
    pub id: String,
    pub role: String,
    /// Unix seconds; None: never.
    pub expires: Option<i64>,
}

type Res<T> = Result<T, (Status, String)>;

/// Make the key `req` asks for, as `caller` (`cert`: the serial of the
/// certificate it presented, if it came with one).
pub fn make_key(
    caller: &Principal,
    cert: Option<&Serial>,
    req: &KeyRequest,
    service_key: &[u8],
) -> Res<KeyResponse> {
    let bad = |m: String| (Status::BAD_REQUEST, m);
    let top = caller.role.min(Role::Admin);
    let role = match &req.role {
        Some(r) => r.parse::<Role>().map_err(bad)?,
        None => top,
    };
    if role == Role::Node {
        return Err(bad("access keys are readonly or admin".into()));
    }
    if role > top {
        return Err((
            Status::FORBIDDEN,
            format!("{} '{}' can't make {} keys", caller.role, caller.name, role),
        ));
    }
    let now = chrono::Utc::now().timestamp();
    let asked = match &req.expires {
        Some(e) => Some(
            now.checked_add(crate::pki::parse_duration(e).map_err(bad)?)
                .ok_or_else(|| bad(format!("expires '{}' is too far off", e)))?,
        ),
        None => None,
    };
    // A key's expiry is u32 seconds (`keys`): one later than that is
    // clamped to it here, so what's answered is what the key says.
    let exp = match (asked, caller.exp) {
        (Some(a), Some(t)) => Some(a.min(t)),
        (a, t) => a.or(t),
    }
    .map(|e| e.min(i64::from(u32::MAX)));
    // A token's keys carry its id, a certificate's its serial (hashed):
    // revoking either revokes them (H-24). Both expire with it (`exp`).
    let (id, by_cert) = match &caller.via {
        Via::Token(id) => (id.clone(), false),
        Via::Cert => {
            let serial = cert.ok_or_else(|| {
                (
                    Status::INTERNAL_SERVER_ERROR,
                    "a certificate caller without its certificate".to_string(),
                )
            })?;
            (cert_key_id(serial), true)
        }
        Via::Open => (keys::random_id(), false),
    };
    let key = AccessKey {
        id,
        role,
        exp,
        internal: false,
        cert: by_cert,
    };
    let (access_key_id, secret_access_key) = keys::mint(service_key, &key).map_err(bad)?;
    Ok(KeyResponse {
        access_key_id,
        secret_access_key,
        id: key.id,
        role: role.to_string(),
        expires: exp,
    })
}

pub async fn create_key(
    caller: Result<Authed, Refusal>,
    Extension(auth): Extension<Arc<AuthState>>,
    State(cluster): State<Arc<Cluster>>,
    peer: Option<Extension<Peer>>,
    req: Json<KeyRequest>,
) -> Res<Json<KeyResponse>> {
    let Some(verifier) = &auth.0 else {
        return Err((
            Status::BAD_REQUEST,
            "S3 and SQS need TLS (`tls:` in the config)".into(),
        ));
    };
    let caller = match &req.token {
        Some(t) => verifier
            .verify_token(t)
            .map_err(|e| (Status::UNAUTHORIZED, e))?,
        None => caller?.0,
    };
    let service_key = cluster
        .ensure_service_key()
        .await
        .map_err(|e| (Status::SERVICE_UNAVAILABLE, e.to_string()))?;
    let serial = peer.as_ref().map(|Extension(p)| p.serial());
    make_key(&caller, serial, &req, &service_key).map(Json)
}

/// The routes, on this node's member.
pub fn router(cluster: Arc<Cluster>) -> axum::Router {
    axum::Router::new()
        .route("/api/v1/services/keys", axum::routing::post(create_key))
        .with_state(cluster)
}

#[cfg(test)]
#[path = "../tests/service_keys_tests.rs"]
mod tests;
