//! Offline regression tests for HTTP/1.1 fault-proxy framing invariants.

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::super::{EmulatorFaultProxy, FaultRule, ProxyFault};

async fn spawn_one_shot_upstream(raw_response: Vec<u8>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock upstream");
    let addr = listener.local_addr().expect("upstream addr").to_string();
    tokio::spawn(async move {
        if let Ok((mut sock, _)) = listener.accept().await {
            let mut buf = [0_u8; 4096];
            let _ = sock.read(&mut buf).await;
            let _ = sock.write_all(&raw_response).await;
            let _ = sock.shutdown().await;
        }
    });
    addr
}

async fn send_raw_request(port: u16, raw_request: &[u8]) -> (String, Vec<u8>) {
    let mut sock = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect proxy");
    sock.write_all(raw_request).await.expect("write request");
    let mut out = Vec::new();
    sock.read_to_end(&mut out).await.expect("read response");
    let split = out
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("response must contain header/body delimiter");
    let head = std::str::from_utf8(&out[..split])
        .expect("UTF-8 response headers")
        .to_owned();
    let body = out[split + 4..].to_vec();
    (head, body)
}

fn build_chunked_206_response(body_len: usize) -> Vec<u8> {
    let mut resp = format!(
        "HTTP/1.1 206 Partial Content\r\n\
         Transfer-Encoding: chunked\r\n\
         Content-Range: bytes 0-{}/4096\r\n\r\n\
         {:x}\r\n",
        body_len - 1,
        body_len
    )
    .into_bytes();
    resp.extend(std::iter::repeat_n(0x5A_u8, body_len));
    resp.extend_from_slice(b"\r\n0\r\n\r\n");
    resp
}

#[tokio::test]
async fn proxy_truncate_body_on_chunked_response_advertises_full_content_length() {
    let upstream = spawn_one_shot_upstream(build_chunked_206_response(1024)).await;
    let proxy = EmulatorFaultProxy::start(upstream).await;
    proxy.set_rules(vec![FaultRule {
        method: "GET".to_owned(),
        path_contains: "chunked-obj".to_owned(),
        fault: ProxyFault::TruncateBody(128),
        remaining: 1,
    }]);

    let (head, body) = send_raw_request(
        proxy.port(),
        b"GET /chunked-obj HTTP/1.1\r\nHost: localhost\r\nRange: bytes=0-1023\r\n\r\n",
    )
    .await;

    assert!(
        head.contains("Content-Length: 1024"),
        "TruncateBody must advertise full upstream length on chunked response; headers:\n{head}"
    );
    assert!(
        !head.to_ascii_lowercase().contains("transfer-encoding:"),
        "proxy must strip Transfer-Encoding; headers:\n{head}"
    );
    assert_eq!(body.len(), 128);
    assert!(body.iter().all(|&b| b == 0x5A));
}

#[tokio::test]
async fn proxy_short_range_body_on_chunked_response_rewrites_content_length() {
    let upstream = spawn_one_shot_upstream(build_chunked_206_response(1024)).await;
    let proxy = EmulatorFaultProxy::start(upstream).await;
    proxy.set_rules(vec![FaultRule {
        method: "GET".to_owned(),
        path_contains: "chunked-obj".to_owned(),
        fault: ProxyFault::ShortRangeBody(128),
        remaining: 1,
    }]);

    let (head, body) = send_raw_request(
        proxy.port(),
        b"GET /chunked-obj HTTP/1.1\r\nHost: localhost\r\nRange: bytes=0-1023\r\n\r\n",
    )
    .await;

    assert!(
        head.contains("Content-Length: 128"),
        "ShortRangeBody must rewrite Content-Length to truncated size; headers:\n{head}"
    );
    assert!(
        head.contains("Content-Range: bytes 0-1023/4096"),
        "ShortRangeBody must preserve Content-Range; headers:\n{head}"
    );
    assert_eq!(body.len(), 128);
}

#[tokio::test]
async fn proxy_204_and_304_do_not_inject_content_length() {
    let upstream_204 =
        spawn_one_shot_upstream(b"HTTP/1.1 204 No Content\r\nX-Op: delete\r\n\r\n".to_vec()).await;
    let proxy_204 = EmulatorFaultProxy::start(upstream_204).await;
    let (head_204, body_204) = send_raw_request(
        proxy_204.port(),
        b"DELETE /obj HTTP/1.1\r\nHost: localhost\r\n\r\n",
    )
    .await;
    assert!(head_204.starts_with("HTTP/1.1 204 No Content"));
    assert!(
        !head_204.to_ascii_lowercase().contains("content-length:"),
        "204 No Content must not include Content-Length; headers:\n{head_204}"
    );
    assert_eq!(body_204.as_slice(), b"");

    let upstream_304 =
        spawn_one_shot_upstream(b"HTTP/1.1 304 Not Modified\r\nETag: \"v1\"\r\n\r\n".to_vec())
            .await;
    let proxy_304 = EmulatorFaultProxy::start(upstream_304).await;
    let (head_304, body_304) = send_raw_request(
        proxy_304.port(),
        b"GET /obj HTTP/1.1\r\nHost: localhost\r\n\r\n",
    )
    .await;
    assert!(head_304.starts_with("HTTP/1.1 304 Not Modified"));
    assert!(
        !head_304.to_ascii_lowercase().contains("content-length:"),
        "304 Not Modified without upstream Content-Length must not inject Content-Length; headers:\n{head_304}"
    );
    assert_eq!(body_304.as_slice(), b"");
}

#[tokio::test]
async fn proxy_head_preserves_or_omits_content_length_without_injecting_zero() {
    let upstream_no_cl =
        spawn_one_shot_upstream(b"HTTP/1.1 200 OK\r\nETag: \"abc\"\r\n\r\n".to_vec()).await;
    let proxy_no_cl = EmulatorFaultProxy::start(upstream_no_cl).await;
    let (head_no_cl, body_no_cl) = send_raw_request(
        proxy_no_cl.port(),
        b"HEAD /no-cl HTTP/1.1\r\nHost: localhost\r\n\r\n",
    )
    .await;
    assert!(head_no_cl.starts_with("HTTP/1.1 200 OK"));
    assert!(
        !head_no_cl.to_ascii_lowercase().contains("content-length:"),
        "HEAD without upstream Content-Length must not inject Content-Length: 0; headers:\n{head_no_cl}"
    );
    assert_eq!(body_no_cl.as_slice(), b"");

    let upstream_with_cl = spawn_one_shot_upstream(
        b"HTTP/1.1 200 OK\r\nContent-Length: 4096\r\nETag: \"abc\"\r\n\r\n".to_vec(),
    )
    .await;
    let proxy_with_cl = EmulatorFaultProxy::start(upstream_with_cl).await;
    let (head_with_cl, body_with_cl) = send_raw_request(
        proxy_with_cl.port(),
        b"HEAD /with-cl HTTP/1.1\r\nHost: localhost\r\n\r\n",
    )
    .await;
    assert!(
        head_with_cl.contains("Content-Length: 4096"),
        "HEAD must preserve upstream Content-Length; headers:\n{head_with_cl}"
    );
    assert_eq!(body_with_cl.as_slice(), b"");
}
