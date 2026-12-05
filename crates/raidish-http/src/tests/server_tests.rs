use super::check_api_bind;

/// S3: without TLS every caller is a node, so the API stays on loopback
/// unless the operator passes --insecure.
#[test]
fn without_tls_the_api_only_binds_loopback() {
    for a in ["127.0.0.1", "127.0.0.2", "::1", "[::1]", "localhost"] {
        assert!(check_api_bind(a, false, false).is_ok(), "{a} is loopback");
    }
    for a in ["0.0.0.0", "::", "10.0.0.5", "node0"] {
        let e = check_api_bind(a, false, false).expect_err(a);
        assert!(e.contains("--insecure"), "{e}");
        assert!(
            check_api_bind(a, false, true).is_ok(),
            "{a} with --insecure"
        );
        assert!(check_api_bind(a, true, false).is_ok(), "{a} with TLS");
    }
}
