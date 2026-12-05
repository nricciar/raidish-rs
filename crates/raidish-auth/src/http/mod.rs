//! Serving HTTP(S) with axum (HTTP-1, `docs/ca-service-plan.md` §5, D1).
//! The certificates and connections live here whatever the features; the
//! axum serving and extractors (`serve`, `Json`, `Query`, ...) only with
//! the `http` feature (H-30: a crate that only needs TLS, like the block
//! exports, doesn't pull axum in).
//!
//! * [`LiveIdentity`] / [`LiveTrust`]: the server certificate and the client
//!   verifier, swappable while serving (renewal, trust changes). A swap
//!   applies from the next handshake; open connections keep theirs.
//! * [`Peer`]: the client's certificate, in every request's extensions,
//!   taken from the connection it came on.
//! * [`Connections`]: every connection, and every stream upgraded off one
//!   (WebSockets), under its peer's serial or its token's id, so revoking
//!   either can end them all; each also ends when its certificate or
//!   token expires. A WebSocket handler holds its [`Lifeline`]
//!   (`crate::auth::Stream`) and watches [`Lifeline::closed`] (an upgrade
//!   takes the socket out of hyper).
//! * [`serve`]: one listener, TLS or plain, an axum `Router` behind it.
//! * [`Json`]: JSON in (whatever the `Content-Type`) and out.
//!
//! The guards in `crate::auth` are extractors over what this puts in each
//! request: the [`Peer`], and the [`crate::auth::AuthState`] layer.

mod conns;
#[cfg(feature = "http")]
pub(crate) mod extract;
mod live;
#[cfg(feature = "http")]
mod serve;
#[cfg(feature = "http")]
mod web;

#[cfg(test)]
pub(crate) use conns::cert_until;
pub use conns::{Connections, Lifeline, Peer};
pub use live::{LiveIdentity, LiveTrust};
#[cfg(feature = "http")]
pub use serve::{Server, serve};
#[cfg(feature = "http")]
pub use web::*;

#[cfg(all(test, feature = "http"))]
#[path = "../tests/http_tests.rs"]
mod tests;
