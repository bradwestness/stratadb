//! Live HTTP/2 gRPC [`Transport`] adapter backed by `strata.peer.v1.PeerReplication`.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use bytes::Bytes;
use strata_node::repl::{
    AppendRequest, METHOD_APPEND, METHOD_PROBE, METHOD_READ_INDEX, ProbeRequest, ReadIndexRequest,
    decode_rpc, encode_rpc,
};
use strata_proto::peer::v1;
use strata_proto::peer::v1::peer_replication_client::PeerReplicationClient;
use strata_proto::peer_codec::{MAX_PEER_MESSAGE_BYTES, validate_identifier};
use strata_substrate::{Transport, TransportError};
use tonic::Code;
use tonic::transport::{Channel, Endpoint};

use crate::peer_bridge::{
    append_request_to_proto, append_response_from_proto, probe_request_to_proto,
    probe_response_from_proto, read_index_request_to_proto, read_index_response_from_proto,
};
use crate::transport_tls::PeerClientTlsConfig;

/// Maximum accepted byte length for a peer endpoint URI string.
const MAX_PEER_URI_BYTES: usize = 256;

/// Tuning knobs for [`TonicPeerTransport`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TonicTransportConfig {
    /// TCP/HTTP2 connection establishment timeout.
    pub connect_timeout: Duration,
    /// End-to-end per-RPC deadline enforced both in `tonic` and via `tokio::time::timeout`.
    pub request_timeout: Duration,
    /// Maximum protobuf wire frame size accepted or sent per peer RPC.
    pub max_message_bytes: usize,
    /// Sets `TCP_NODELAY` on peer replication sockets to minimize quorum-commit latency.
    pub tcp_nodelay: bool,
    /// Optional HTTP/2 keep-alive ping interval.
    pub http2_keep_alive_interval: Option<Duration>,
    /// Optional HTTP/2 keep-alive pong timeout.
    pub keep_alive_timeout: Option<Duration>,
    /// Optional client TLS / mTLS configuration enabling `https://` peer connections.
    pub tls: Option<PeerClientTlsConfig>,
}

impl Default for TonicTransportConfig {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(3),
            request_timeout: Duration::from_secs(5),
            max_message_bytes: MAX_PEER_MESSAGE_BYTES,
            tcp_nodelay: true,
            http2_keep_alive_interval: Some(Duration::from_secs(10)),
            keep_alive_timeout: Some(Duration::from_secs(5)),
            tls: None,
        }
    }
}

#[derive(Clone, Debug)]
struct PeerChannel {
    uri: String,
    channel: Option<Channel>,
}

/// Live HTTP/2 gRPC [`Transport`] dispatching `strata-node::repl` RPCs over
/// `strata.peer.v1.PeerReplication` using pooled, lazily connected `tonic` channels.
#[derive(Clone, Debug)]
pub struct TonicPeerTransport {
    config: TonicTransportConfig,
    peers: Arc<RwLock<BTreeMap<String, PeerChannel>>>,
}

impl TonicPeerTransport {
    /// Creates an empty peer transport with `config`.
    #[must_use]
    pub fn new(config: TonicTransportConfig) -> Self {
        Self {
            config,
            peers: Arc::new(RwLock::new(BTreeMap::new())),
        }
    }

    /// Creates a peer transport pre-populated with validated `(peer_id -> addr)` endpoints.
    pub fn with_peers<I, K, V>(
        config: TonicTransportConfig,
        peers: I,
    ) -> Result<Self, TransportError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: AsRef<str>,
    {
        let transport = Self::new(config);
        for (peer_id, addr) in peers {
            transport.set_peer_addr(peer_id.into(), addr.as_ref())?;
        }
        Ok(transport)
    }

    /// Registers or updates the gRPC endpoint address for `peer_id`.
    ///
    /// Accepts `host:port`, `[ipv6]:port`, or `http://...` addresses.
    /// Rejects `https://` until TLS transport configuration is wired end-to-end.
    pub fn set_peer_addr(&self, peer_id: String, addr: &str) -> Result<String, TransportError> {
        validate_identifier("peer_id", &peer_id)
            .map_err(|e| TransportError::Protocol(format!("invalid peer_id: {e}")))?;
        let uri = normalize_peer_uri_with_tls(addr, self.config.tls.is_some())?;
        let mut guard = self
            .peers
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.insert(
            peer_id,
            PeerChannel {
                uri: uri.clone(),
                channel: None,
            },
        );
        Ok(uri)
    }

    /// Removes `peer_id` from the peer endpoint directory.
    pub fn remove_peer(&self, peer_id: &str) -> bool {
        let mut guard = self
            .peers
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.remove(peer_id).is_some()
    }

    /// Returns the normalized URI currently registered for `peer_id`, if any.
    #[must_use]
    pub fn peer_addr(&self, peer_id: &str) -> Option<String> {
        let guard = self
            .peers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.get(peer_id).map(|entry| entry.uri.clone())
    }

    /// Returns a deterministic snapshot of all registered `(peer_id -> normalized_uri)` entries.
    #[must_use]
    pub fn peer_addrs(&self) -> BTreeMap<String, String> {
        let guard = self
            .peers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .iter()
            .map(|(k, v)| (k.clone(), v.uri.clone()))
            .collect()
    }

    /// Sends a typed `strata.peer.v1.Heartbeat` RPC to `peer_id`.
    pub async fn heartbeat(
        &self,
        peer_id: &str,
        req: v1::HeartbeatRequest,
    ) -> Result<v1::HeartbeatResponse, TransportError> {
        let mut client = self.client_for(peer_id)?;
        let mut tonic_req = tonic::Request::new(req);
        tonic_req.set_timeout(self.config.request_timeout);
        let resp = tokio::time::timeout(self.config.request_timeout, client.heartbeat(tonic_req))
            .await
            .map_err(|_| TransportError::Timeout)?
            .map_err(|status| map_tonic_status(peer_id, &status))?
            .into_inner();
        strata_proto::peer_codec::validate_heartbeat_response(&resp)
            .map_err(|e| TransportError::Protocol(format!("invalid heartbeat response: {e}")))?;
        Ok(resp)
    }

    fn client_for(&self, peer_id: &str) -> Result<PeerReplicationClient<Channel>, TransportError> {
        let maybe_existing = {
            let guard = self
                .peers
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .get(peer_id)
                .map(|entry| (entry.uri.clone(), entry.channel.clone()))
        };
        let (uri, existing_channel) = maybe_existing.ok_or_else(|| {
            TransportError::Unreachable(format!("unknown peer address for {peer_id:?}"))
        })?;
        let channel = if let Some(ch) = existing_channel {
            ch
        } else {
            let built = self.build_lazy_channel(&uri)?;
            let mut guard = self
                .peers
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(entry) = guard.get_mut(peer_id)
                && entry.uri == uri
            {
                entry.channel.get_or_insert(built).clone()
            } else {
                built
            }
        };
        Ok(PeerReplicationClient::new(channel)
            .max_decoding_message_size(self.config.max_message_bytes)
            .max_encoding_message_size(self.config.max_message_bytes))
    }

    fn build_lazy_channel(&self, uri: &str) -> Result<Channel, TransportError> {
        let endpoint = Endpoint::from_shared(uri.to_owned())
            .map_err(|e| TransportError::Protocol(format!("invalid peer endpoint {uri:?}: {e}")))?;
        let expected_scheme = if self.config.tls.is_some() {
            "https"
        } else {
            "http"
        };
        if endpoint.uri().scheme_str() != Some(expected_scheme) {
            return Err(TransportError::Protocol(format!(
                "peer endpoint {uri:?} scheme does not match expected {expected_scheme}://"
            )));
        }
        let mut endpoint = endpoint
            .connect_timeout(self.config.connect_timeout)
            .timeout(self.config.request_timeout)
            .tcp_nodelay(self.config.tcp_nodelay);
        if let Some(interval) = self.config.http2_keep_alive_interval {
            endpoint = endpoint.http2_keep_alive_interval(interval);
        }
        if let Some(timeout) = self.config.keep_alive_timeout {
            endpoint = endpoint.keep_alive_timeout(timeout);
        }
        if let Some(tls) = &self.config.tls {
            endpoint = tls.apply(endpoint)?;
        }
        Ok(endpoint.connect_lazy())
    }

    async fn call_append(&self, peer_id: &str, payload: &[u8]) -> Result<Bytes, TransportError> {
        let domain_req: AppendRequest =
            decode_rpc(payload).map_err(|e| TransportError::Protocol(e.to_string()))?;
        let proto_req = append_request_to_proto(&domain_req)
            .map_err(|e| TransportError::Protocol(e.to_string()))?;
        let mut client = self.client_for(peer_id)?;
        let mut tonic_req = tonic::Request::new(proto_req);
        tonic_req.set_timeout(self.config.request_timeout);
        let proto_resp =
            tokio::time::timeout(self.config.request_timeout, client.append(tonic_req))
                .await
                .map_err(|_| TransportError::Timeout)?
                .map_err(|status| map_tonic_status(peer_id, &status))?
                .into_inner();
        let domain_resp = append_response_from_proto(proto_resp)
            .map_err(|e| TransportError::Protocol(e.to_string()))?;
        encode_rpc(&domain_resp).map_err(|e| TransportError::Protocol(e.to_string()))
    }

    async fn call_probe(&self, peer_id: &str, payload: &[u8]) -> Result<Bytes, TransportError> {
        let domain_req: ProbeRequest =
            decode_rpc(payload).map_err(|e| TransportError::Protocol(e.to_string()))?;
        let proto_req = probe_request_to_proto(&domain_req)
            .map_err(|e| TransportError::Protocol(e.to_string()))?;
        let mut client = self.client_for(peer_id)?;
        let mut tonic_req = tonic::Request::new(proto_req);
        tonic_req.set_timeout(self.config.request_timeout);
        let proto_resp = tokio::time::timeout(self.config.request_timeout, client.probe(tonic_req))
            .await
            .map_err(|_| TransportError::Timeout)?
            .map_err(|status| map_tonic_status(peer_id, &status))?
            .into_inner();
        let domain_resp = probe_response_from_proto(proto_resp)
            .map_err(|e| TransportError::Protocol(e.to_string()))?;
        encode_rpc(&domain_resp).map_err(|e| TransportError::Protocol(e.to_string()))
    }

    async fn call_read_index(
        &self,
        peer_id: &str,
        payload: &[u8],
    ) -> Result<Bytes, TransportError> {
        let domain_req: ReadIndexRequest =
            decode_rpc(payload).map_err(|e| TransportError::Protocol(e.to_string()))?;
        let proto_req = read_index_request_to_proto(&domain_req)
            .map_err(|e| TransportError::Protocol(e.to_string()))?;
        let mut client = self.client_for(peer_id)?;
        let mut tonic_req = tonic::Request::new(proto_req);
        tonic_req.set_timeout(self.config.request_timeout);
        let proto_resp =
            tokio::time::timeout(self.config.request_timeout, client.read_index(tonic_req))
                .await
                .map_err(|_| TransportError::Timeout)?
                .map_err(|status| map_tonic_status(peer_id, &status))?
                .into_inner();
        let domain_resp = read_index_response_from_proto(proto_resp)
            .map_err(|e| TransportError::Protocol(e.to_string()))?;
        encode_rpc(&domain_resp).map_err(|e| TransportError::Protocol(e.to_string()))
    }
}

impl Transport for TonicPeerTransport {
    async fn call(
        &self,
        peer_id: &str,
        method: &str,
        payload: Bytes,
    ) -> Result<Bytes, TransportError> {
        match method {
            METHOD_APPEND => self.call_append(peer_id, &payload).await,
            METHOD_PROBE => self.call_probe(peer_id, &payload).await,
            METHOD_READ_INDEX => self.call_read_index(peer_id, &payload).await,
            other => Err(TransportError::Protocol(format!(
                "unsupported peer transport method {other:?}"
            ))),
        }
    }
}

/// Validates and normalizes a peer gRPC endpoint address (`host:port`, `[ipv6]:port`, or `http://...`).
///
/// Fails closed on `https://` endpoints until TLS transport is compiled and configured so peer
/// replication traffic is never silently downgraded to unencrypted plaintext HTTP/2 (h2c).
pub fn normalize_peer_uri(raw: &str) -> Result<String, TransportError> {
    normalize_peer_uri_with_tls(raw, false)
}

fn validate_peer_uri_raw(raw: &str) -> Result<(), TransportError> {
    if raw.is_empty() {
        return Err(TransportError::Protocol(
            "peer endpoint address must not be empty".to_owned(),
        ));
    }
    if raw.len() > MAX_PEER_URI_BYTES {
        return Err(TransportError::Protocol(format!(
            "peer endpoint exceeds {MAX_PEER_URI_BYTES} bytes"
        )));
    }
    if raw.chars().any(|ch| ch.is_control() || ch.is_whitespace()) {
        return Err(TransportError::Protocol(
            "peer endpoint must not contain whitespace or control characters".to_owned(),
        ));
    }
    Ok(())
}

/// Validates and normalizes a peer gRPC endpoint URI for plaintext (`http://`) or TLS (`https://`).
pub fn normalize_peer_uri_with_tls(raw: &str, use_tls: bool) -> Result<String, TransportError> {
    validate_peer_uri_raw(raw)?;
    let scheme = if use_tls { "https" } else { "http" };
    let normalized = if raw.starts_with("http://") || raw.starts_with("https://") {
        raw.to_owned()
    } else if raw.contains("://") {
        return Err(TransportError::Protocol(format!(
            "unsupported peer URI scheme in {raw:?}; expected {scheme}://"
        )));
    } else {
        format!("{scheme}://{raw}")
    };

    let endpoint = Endpoint::from_shared(normalized.clone()).map_err(|e| {
        TransportError::Protocol(format!("invalid peer endpoint {normalized:?}: {e}"))
    })?;
    let uri = endpoint.uri();
    if uri.scheme_str() != Some(scheme) {
        return Err(TransportError::Protocol(format!(
            "peer endpoint {normalized:?} must use {scheme}://"
        )));
    }
    if uri.host().is_none() {
        return Err(TransportError::Protocol(format!(
            "peer endpoint {normalized:?} is missing a host"
        )));
    }
    if let Some(authority) = uri.authority()
        && authority.as_str().contains('@')
    {
        return Err(TransportError::Protocol(
            "peer endpoint must not contain userinfo".to_owned(),
        ));
    }
    if let Some(pq) = uri.path_and_query()
        && pq.as_str() != "/"
    {
        return Err(TransportError::Protocol(format!(
            "peer endpoint {normalized:?} must not contain a path or query"
        )));
    }
    Ok(normalized)
}

fn map_tonic_status(peer_id: &str, status: &tonic::Status) -> TransportError {
    match status.code() {
        Code::DeadlineExceeded => TransportError::Timeout,
        Code::Unavailable | Code::Cancelled | Code::Aborted | Code::Unknown => {
            TransportError::Unreachable(format!("peer {peer_id} unreachable: {}", status.message()))
        }
        other => TransportError::Protocol(format!(
            "peer {peer_id} returned gRPC status {other:?}: {}",
            status.message()
        )),
    }
}

#[cfg(test)]
mod tests {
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
}
