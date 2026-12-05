//! A throwaway cluster PKI for tests: a CA, a node certificate (`n1`) and
//! an admin one, the node's TLS config and a token verifier.

use crate::api_types::Role;
use std::sync::Arc;

pub struct Pki {
    _dir: tempfile::TempDir,
    /// The CA's directory (each certificate in a subdirectory by name).
    pub dir: std::path::PathBuf,
    /// Node `n1`'s TLS config.
    pub tls: crate::tls::TlsConfig,
    pub verifier: Arc<crate::auth::Verifier>,
}

impl Pki {
    /// The PKI, with the token ids in `revoked` refused by the verifier.
    pub fn new(revoked: Vec<String>) -> Self {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().to_path_buf();
        crate::pki::Ca::init(&dir, "ca", None, false).unwrap();
        let ca = crate::pki::Ca::load(&dir).unwrap();
        ca.issue("n1", Role::Node, &[], None, false).unwrap();
        ca.issue("admin", Role::Admin, &[], None, false).unwrap();
        let tls = crate::tls::TlsConfig {
            dir: Some(dir.join("n1").to_string_lossy().into()),
            ..Default::default()
        };
        let verifier = Arc::new(crate::auth::Verifier::new(tls.roots().unwrap(), revoked).unwrap());
        Pki {
            _dir: d,
            dir,
            tls,
            verifier,
        }
    }

    /// An HTTPS client trusting the CA.
    #[cfg(feature = "http")]
    pub fn http(&self) -> reqwest::Client {
        let pem = std::fs::read(self.dir.join("n1").join("ca.pem")).unwrap();
        reqwest::Client::builder()
            .use_rustls_tls()
            .add_root_certificate(reqwest::Certificate::from_pem(&pem).unwrap())
            .build()
            .unwrap()
    }
}

#[cfg(feature = "http")]
/// Requests to an axum app in process (no socket), for route tests.
#[derive(Clone)]
pub struct Client {
    app: axum::Router,
}

/// One request being built (see [`Client`]).
#[cfg(feature = "http")]
pub struct Req {
    app: axum::Router,
    req: axum::http::request::Builder,
    body: axum::body::Body,
}

/// What came back.
#[cfg(feature = "http")]
pub struct Resp {
    pub status: axum::http::StatusCode,
    pub headers: axum::http::HeaderMap,
    pub body: axum::body::Bytes,
}

#[cfg(feature = "http")]
impl Client {
    /// `app` as served, minus TLS: `auth` as the server would have it.
    pub fn new(app: axum::Router, auth: crate::auth::AuthState) -> Client {
        Client {
            app: crate::http::finish(app, auth),
        }
    }

    pub fn req(&self, method: &str, uri: impl AsRef<str>) -> Req {
        Req {
            app: self.app.clone(),
            req: axum::http::Request::builder()
                .method(method)
                .uri(uri.as_ref()),
            body: axum::body::Body::empty(),
        }
    }
    pub fn get(&self, uri: impl AsRef<str>) -> Req {
        self.req("GET", uri)
    }
    pub fn post(&self, uri: impl AsRef<str>) -> Req {
        self.req("POST", uri)
    }
    pub fn put(&self, uri: impl AsRef<str>) -> Req {
        self.req("PUT", uri)
    }
    pub fn patch(&self, uri: impl AsRef<str>) -> Req {
        self.req("PATCH", uri)
    }
    pub fn delete(&self, uri: impl AsRef<str>) -> Req {
        self.req("DELETE", uri)
    }
}

#[cfg(feature = "http")]
impl Req {
    pub fn header(mut self, k: &str, v: impl AsRef<str>) -> Req {
        self.req = self.req.header(k, v.as_ref());
        self
    }
    pub fn body(mut self, b: impl AsRef<[u8]>) -> Req {
        self.body = axum::body::Body::from(b.as_ref().to_vec());
        self
    }
    pub fn json<T: serde::Serialize>(self, v: &T) -> Req {
        self.header("Content-Type", "application/json")
            .body(serde_json::to_vec(v).unwrap())
    }
    /// As [`Req::send`].
    pub async fn dispatch(self) -> Resp {
        self.send().await
    }

    pub async fn send(self) -> Resp {
        use tower::ServiceExt;
        let r = self
            .app
            .oneshot(self.req.body(self.body).unwrap())
            .await
            .unwrap();
        let status = r.status();
        let headers = r.headers().clone();
        let body = axum::body::to_bytes(r.into_body(), usize::MAX)
            .await
            .unwrap_or_default();
        Resp {
            status,
            headers,
            body,
        }
    }
}

#[cfg(feature = "http")]
impl Resp {
    pub fn status(&self) -> axum::http::StatusCode {
        self.status
    }
    pub async fn into_bytes(self) -> Option<Vec<u8>> {
        Some(self.body.to_vec())
    }
    pub async fn into_string(self) -> Option<String> {
        String::from_utf8(self.body.to_vec()).ok()
    }
    pub async fn into_json<T: serde::de::DeserializeOwned>(self) -> Option<T> {
        serde_json::from_slice(&self.body).ok()
    }
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
    pub fn json<T: serde::de::DeserializeOwned>(&self) -> T {
        serde_json::from_slice(&self.body)
            .unwrap_or_else(|e| panic!("{}: not JSON ({}): {}", self.status, e, self.text()))
    }
    pub fn header(&self, k: &str) -> Option<&str> {
        self.headers.get(k).and_then(|v| v.to_str().ok())
    }
}

/// Listeners [`free_port`] reserved, until a test server takes them.
static RESERVED: parking_lot::Mutex<Vec<std::net::TcpListener>> =
    parking_lot::Mutex::new(Vec::new());

/// A port for a test server, bound now and held until [`spawn_on`] takes
/// it: binding and dropping one (to learn a free port) leaves it for any
/// test running alongside to take first (`AddrInUse`).
pub fn free_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    RESERVED.lock().push(l);
    port
}

#[cfg(feature = "http")]
/// Serve `app` on 127.0.0.1:`port` (as [`crate::http::spawn`]): with the
/// listener [`free_port`] holds for it, or bound again (a server
/// restarted on its port).
pub async fn spawn_on(
    port: u16,
    tls: Option<crate::http::Server>,
    app: axum::Router,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    let held = {
        let mut r = RESERVED.lock();
        r.iter()
            .position(|l| l.local_addr().is_ok_and(|a| a.port() == port))
            .map(|i| r.swap_remove(i))
    };
    let listener = match held {
        Some(l) => {
            l.set_nonblocking(true)?;
            tokio::net::TcpListener::from_std(l)?
        }
        None => tokio::net::TcpListener::bind(("127.0.0.1", port)).await?,
    };
    tokio::spawn(crate::http::serve(listener, tls, app, shutdown));
    Ok(())
}

/// A cluster PKI state that revokes the certificates `serials` (and
/// nothing else; its anchor and seal are placeholders): for feeding a
/// `crate::trust::Trust`.
pub fn pki_revoking(serials: &[raidish_types::pki::Serial]) -> raidish_types::pki::PkiState {
    use raidish_types::pki::*;
    use std::collections::BTreeMap;
    let blob = || SealedBlob {
        v: 1,
        nonce: [0; 12],
        ct: vec![],
    };
    PkiState {
        anchor: TrustAnchor {
            cert_pem: "ROOT".into(),
            fingerprint: CertFingerprint([1; 32]),
            sealed_key: None,
        },
        issuers: BTreeMap::new(),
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
        revoked_certs: serials
            .iter()
            .map(|s| {
                (
                    s.clone(),
                    Revocation {
                        reason: RevocationReason::KeyCompromise,
                        at_ms: 1,
                        expires_ms: None,
                        issuer: None,
                    },
                )
            })
            .collect(),
        revoked_tokens: BTreeMap::new(),
        enrollments: BTreeMap::new(),
        profiles: BTreeMap::new(),
        crl: None,
        root_crl: None,
        generation: 1,
    }
}
