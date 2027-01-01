use tokio::sync::watch;

use super::response::{resolve_cors_origin, run_timed_write_with_timeout};
use super::*;

#[tokio::test]
async fn run_timed_write_returns_err_on_timeout_and_shutdown() {
    let (_tx, mut rx) = watch::channel(false);
    let err = run_timed_write_with_timeout(&mut rx, Duration::from_millis(10), async {
        std::future::pending::<std::io::Result<()>>().await
    })
    .await
    .unwrap_err();
    assert!(err.to_string().contains("timed out"));

    let (tx2, mut rx2) = watch::channel(true);
    let err2 = run_timed_write_with_timeout(&mut rx2, Duration::from_secs(1), async {
        std::future::pending::<std::io::Result<()>>().await
    })
    .await
    .unwrap_err();
    drop(tx2);
    assert!(err2.to_string().contains("shutting down"));
}

#[tokio::test]
async fn chunked_request_decodes_and_rejects_smuggling_and_unknown_te() {
    let raw = b"POST /test HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json; charset=utf-8\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n";
    let mut reader = BufReader::new(&raw[..]);
    let req = read_http_request(&mut reader)
        .await
        .unwrap()
        .expect("request");
    assert_eq!(req.body, b"hello world");
    assert!(req.has_json_content_type());

    let plain = b"POST /test HTTP/1.1\r\nHost: localhost\r\nContent-Type: text/plain\r\nContent-Length: 2\r\n\r\n{}";
    let mut r_plain = BufReader::new(&plain[..]);
    let req_plain = read_http_request(&mut r_plain)
        .await
        .unwrap()
        .expect("plain req");
    assert!(!req_plain.has_json_content_type());

    let both =
        b"POST /test HTTP/1.1\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n";
    let mut r2 = BufReader::new(&both[..]);
    let err2 = read_http_request(&mut r2).await.err().unwrap();
    assert_eq!(err2.status, 400);

    let gzip = b"POST /test HTTP/1.1\r\nTransfer-Encoding: gzip\r\n\r\n";
    let mut r3 = BufReader::new(&gzip[..]);
    let err3 = read_http_request(&mut r3).await.err().unwrap();
    assert_eq!(err3.status, 501);

    let dup_host = b"GET /healthz HTTP/1.1\r\nHost: a.example\r\nHost: b.example\r\n\r\n";
    let mut r4 = BufReader::new(&dup_host[..]);
    let err4 = read_http_request(&mut r4).await.err().unwrap();
    assert_eq!(err4.status, 400);
    assert!(err4.message.contains("duplicate Host"));
}

#[test]
fn resolve_cors_origin_enforces_allowlist_and_denies_by_default() {
    assert_eq!(resolve_cors_origin(&[], Some("https://a.example")), None);
    let wildcard = vec!["*".to_owned()];
    assert_eq!(
        resolve_cors_origin(&wildcard, Some("https://a.example")),
        Some("*")
    );
    let allow = vec!["https://app.example".to_owned()];
    assert_eq!(
        resolve_cors_origin(&allow, Some("https://app.example")),
        Some("https://app.example")
    );
    assert_eq!(
        resolve_cors_origin(&allow, Some("https://evil.example")),
        None
    );
    assert_eq!(resolve_cors_origin(&allow, None), None);
}

#[tokio::test]
async fn read_http_request_rejects_signed_content_length_premature_eof_duplicate_origin_and_bad_line()
 {
    for raw in [
        b"POST /healthz HTTP/1.1\r\nContent-Length: +5\r\n\r\nhello".as_slice(),
        b"GET /healthz HTTP/1.1\r\nHost: 127.0.0.1".as_slice(),
        b"GET /healthz HTTP/1.1\r\nOrigin: https://a.example\r\nOrigin: https://b.example\r\n\r\n"
            .as_slice(),
        b"get /healthz HTTP/1.1\r\n\r\n".as_slice(),
        b"GET relative-path HTTP/1.1\r\n\r\n".as_slice(),
        b"GET /healthz HTTP/2.0\r\n\r\n".as_slice(),
    ] {
        let mut reader = BufReader::new(raw);
        let err = read_http_request(&mut reader)
            .await
            .expect_err("malformed HTTP request must be rejected");
        assert_eq!(err.status, 400);
    }
}
