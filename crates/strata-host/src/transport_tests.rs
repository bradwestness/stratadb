use super::*;

#[test]
fn normalizes_valid_peer_uris_and_rejects_malformed_ones() {
    assert_eq!(
        normalize_peer_uri("127.0.0.1:7000").expect("ipv4"),
        "http://127.0.0.1:7000"
    );
    assert_eq!(
        normalize_peer_uri("[::1]:7000").expect("ipv6"),
        "http://[::1]:7000"
    );
    assert_eq!(
        normalize_peer_uri("http://node-2.internal:7443").expect("http"),
        "http://node-2.internal:7443"
    );

    assert!(normalize_peer_uri("").is_err());
    assert!(normalize_peer_uri("ftp://127.0.0.1:7000").is_err());
    assert!(normalize_peer_uri("http://127.0.0.1:7000/extra").is_err());
    assert!(normalize_peer_uri("http://user:pass@127.0.0.1:7000").is_err());
    assert!(normalize_peer_uri("127.0.0.1:7000\n").is_err());
}

#[test]
fn rejects_https_peer_endpoints_fail_closed() {
    for raw in [
        "https://node-2.internal:7443",
        "HTTPS://node-2.internal:7443",
        "https://127.0.0.1:7000",
    ] {
        let err = normalize_peer_uri(raw).expect_err("https must be rejected fail-closed");
        assert!(
            matches!(err, TransportError::Protocol(_)),
            "expected Protocol error for {raw:?}, got {err:?}"
        );
    }
    let transport = TonicPeerTransport::new(TonicTransportConfig::default());
    let err = transport
        .set_peer_addr("node-2".to_owned(), "https://node-2.internal:7443")
        .expect_err("set_peer_addr rejects https");
    assert!(matches!(err, TransportError::Protocol(_)));
    let err = TonicPeerTransport::with_peers(
        TonicTransportConfig::default(),
        [("node-2", "https://node-2.internal:7443")],
    )
    .expect_err("with_peers rejects https");
    assert!(matches!(err, TransportError::Protocol(_)));
    let err = transport
        .build_lazy_channel("https://node-2.internal:7443")
        .expect_err("build_lazy_channel rejects https defensively");
    assert!(matches!(err, TransportError::Protocol(_)));
}

#[tokio::test]
async fn unknown_peer_returns_unreachable_and_unknown_method_returns_protocol_error() {
    let transport = TonicPeerTransport::new(TonicTransportConfig::default());
    let err = transport
        .call("ghost", "unknown/method", Bytes::new())
        .await
        .expect_err("unknown method fails");
    assert!(matches!(err, TransportError::Protocol(_)));

    let req = ReadIndexRequest {
        partition_id: "p0".to_owned(),
        epoch: strata_substrate::Epoch(1),
        read_index: strata_substrate::LogPosition(0),
    };
    let payload = encode_rpc(&req).expect("encode");
    let err = transport
        .call("ghost", METHOD_READ_INDEX, payload)
        .await
        .expect_err("unknown peer fails");
    assert!(matches!(err, TransportError::Unreachable(_)));
}
