//! The frontend's plumbing: forwarding etcd connections, proxying S3/SQS.

use super::*;
use http_body_util::BodyExt;

fn route(format: DatasetFormat, port: Option<u16>) -> Route {
    Route {
        format,
        port,
        created_ms: 1,
        owner: None,
    }
}

/// H-24: a forwarded etcd connection is for the dataset its forwarding
/// line names, not whichever this node's routes put on the port (they may
/// lag the forwarder's).
#[test]
fn h24_a_forwarded_etcd_connection_goes_to_the_dataset_it_names() {
    let routes = BTreeMap::from([
        ("old".to_string(), route(DatasetFormat::Etcd, Some(2379))),
        ("new".to_string(), route(DatasetFormat::Etcd, Some(2380))),
        ("bucket".to_string(), route(DatasetFormat::S3, None)),
    ]);
    assert_eq!(etcd_dataset(&routes, 2379, None).as_deref(), Some("old"));
    assert_eq!(
        etcd_dataset(&routes, 2379, Some("new")).as_deref(),
        Some("new")
    );
    assert_eq!(etcd_dataset(&routes, 2379, Some("bucket")), None);
    assert_eq!(etcd_dataset(&routes, 2379, Some("gone")), None);
}

#[tokio::test]
async fn h24_the_forwarding_line_names_the_dataset_and_role() {
    let (mut a, b) = tokio::io::duplex(256);
    a.write_all(b"RAIDISH-FWD/1 cfg readonly\nhello")
        .await
        .unwrap();
    let (mut io, fwd) = read_preamble(b).await.unwrap();
    assert_eq!(fwd, Some(("cfg".to_string(), Role::Readonly)));
    let mut rest = [0u8; 5];
    io.read_exact(&mut rest).await.unwrap();
    assert_eq!(&rest, b"hello");
    for bad in [
        &b"RAIDISH-FWD/1 readonly\n"[..],
        b"RAIDISH-FWD/1 a b readonly\n",
    ] {
        let (mut a, b) = tokio::io::duplex(256);
        a.write_all(bad).await.unwrap();
        assert!(read_preamble(b).await.is_err(), "{:?}", bad);
    }
}

/// H-24: an HTTP/2 request has an `:authority` and no `Host`. Proxied on
/// over HTTP/1, its authority is the `Host` its SigV4 signature covers,
/// not the owner node's address.
#[tokio::test]
async fn h24_a_proxied_http2_request_keeps_its_authority_as_host() {
    let fx = testing::Fixture::new(vec![]);
    let fe: Arc<Frontend> = fx.frontend();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let acceptor = fe.tls().https.clone();
    tokio::spawn(async move {
        let (sock, _) = l.accept().await.unwrap();
        let tls = acceptor.accept(sock).await.unwrap();
        let svc =
            hyper::service::service_fn(|req: hyper::Request<hyper::body::Incoming>| async move {
                let host = req
                    .headers()
                    .get_all("host")
                    .iter()
                    .map(|v| v.to_str().unwrap().to_string())
                    .collect::<Vec<_>>()
                    .join(",");
                Ok::<_, std::convert::Infallible>(hyper::Response::new(http_body_util::Full::new(
                    bytes::Bytes::from(host),
                )))
            });
        let _ = hyper::server::conn::http1::Builder::new()
            .serve_connection(hyper_util::rt::TokioIo::new(tls), svc)
            .await;
    });
    let req = hyper::Request::builder()
        .version(hyper::Version::HTTP_2)
        .uri("https://s3.example.test:9000/b/k?x=1")
        .body(http_body_util::Empty::<bytes::Bytes>::new())
        .unwrap();
    let resp = http::proxy(fe.tls(), req, "127.0.0.1", port)
        .await
        .expect("reached");
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"s3.example.test:9000");
}
