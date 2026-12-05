use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// One TLS connection from `client` to `server` over an in-memory pipe:
/// the handshake, then one byte from the server (which also carries its
/// session tickets to the client).
async fn connect(
    server: &tokio_rustls::TlsAcceptor,
    client: &tokio_rustls::TlsConnector,
) -> Result<(), String> {
    connect_both(server, client).await.0
}

/// [`connect`], with the server's side too (its handshake's error).
async fn connect_both(
    server: &tokio_rustls::TlsAcceptor,
    client: &tokio_rustls::TlsConnector,
) -> (Result<(), String>, Result<(), String>) {
    let (c, s) = tokio::io::duplex(64 << 10);
    let acceptor = server.clone();
    let serving = tokio::spawn(async move {
        let mut s = acceptor.accept(s).await.map_err(|e| e.to_string())?;
        let _ = s.write_all(b"x").await;
        let _ = s.flush().await;
        let mut b = [0u8; 1];
        let _ = s.read(&mut b).await;
        Ok(())
    });
    let name = rustls::pki_types::ServerName::try_from("n1").unwrap();
    let r = async {
        let mut c = client.connect(name, c).await.map_err(|e| e.to_string())?;
        let mut b = [0u8; 1];
        c.read_exact(&mut b).await.map_err(|e| e.to_string())?;
        c.shutdown().await.map_err(|e| e.to_string())?;
        Ok(())
    }
    .await;
    (r, serving.await.unwrap())
}

/// S11 (audit H-15): a node's server certificate revoked after a first
/// connection must be refused on the next one. A resumed TLS session skips
/// the certificate check, so internal clients don't resume.
#[tokio::test]
async fn a_revoked_server_is_refused_on_the_next_connection() {
    let pki = crate::testing::Pki::new(vec![]);
    let server =
        tokio_rustls::TlsAcceptor::from(Arc::new(pki.tls.server_config(false, &[]).unwrap()));
    let trust = crate::trust::Trust::new(vec![]);
    let client_tls = TlsConfig {
        trust: Some(trust.clone()),
        ..pki.tls.clone()
    };
    let client = tokio_rustls::TlsConnector::from(Arc::new(client_tls.client_config().unwrap()));

    connect(&server, &client).await.expect("first connection");

    let (chain, _) = pki.tls.identity().unwrap().unwrap();
    let serial = crate::ca::facts(&chain[0]).unwrap().serial;
    use raidish_types::pki::PkiObserver;
    trust.observe_pki(Some(&crate::testing::pki_revoking(&[serial])));

    let e = connect(&server, &client)
        .await
        .expect_err("a revoked server was accepted (a resumed session?)");
    assert!(e.contains("Revoked"), "{e}");
}

/// S11, the other way: a client certificate revoked after a first
/// connection is refused on the next one, even from a client that offers
/// to resume (any client: etcdctl, a peer's own TLS stack). The server
/// issues no tickets and keeps no sessions, so every connection's
/// certificate is checked.
#[tokio::test]
async fn a_revoked_client_is_refused_on_the_next_connection() {
    let pki = crate::testing::Pki::new(vec![]);
    let trust = crate::trust::Trust::new(vec![]);
    let server_tls = TlsConfig {
        trust: Some(trust.clone()),
        ..pki.tls.clone()
    };
    let (chain, _) = pki.tls.identity().unwrap().unwrap();
    let serial = crate::ca::facts(&chain[0]).unwrap().serial;
    use raidish_types::pki::PkiObserver;
    // The client doesn't check revocation itself (no trust of its own).
    let client =
        tokio_rustls::TlsConnector::from(Arc::new(pki.tls.client_config_resuming().unwrap()));

    let configs = [
        (
            "server_config",
            Arc::new(server_tls.server_config(true, &[]).unwrap()),
        ),
        (
            "http Server",
            crate::http::Server::from_config(&server_tls)
                .unwrap()
                .tls_config(),
        ),
    ];
    for (what, config) in configs {
        trust.observe_pki(Some(&crate::testing::pki_revoking(&[])));
        let server = tokio_rustls::TlsAcceptor::from(config);
        let (c, s) = connect_both(&server, &client).await;
        c.expect("first connection");
        s.expect("first connection");
        trust.observe_pki(Some(&crate::testing::pki_revoking(&[serial.clone()])));
        let (_, s) = connect_both(&server, &client).await;
        let e = s.expect_err(&format!("{what}: a revoked client was accepted (resumed?)"));
        assert!(e.contains("Revoked"), "{what}: {e}");
    }
}
