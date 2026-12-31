//! End-to-end Rust SDK spec-parity tests covering `specs/client-behavior.md`:
//! - `5 min` (`300 s`) default proactive refresh skew
//! - Client-side sub-second TTL rejection (`TT-05`)
//! - Multi-endpoint seed fallback (`additional_endpoints`)
//! - Live `Subscribe` transparent reopen on mid-stream JWT expiry (`AC-06`)
//! - Gap-free `Snapshot -> Subscribe` handoff with portable `"v1.<base64url>"` `CursorSet`
//! - Live server-backed `LiveFeedProcessor` (`EnsureConsumer`, `poll_and_process`, `Checkpoint`)

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use strata_node::security::jwt::AudienceClaim;
use strata_node::security::{
    AuthMode, JwtClaims, JwtVerifier, NamespaceAccess, OidcVerifierConfig, RbacPolicy,
    sign_hs256_token,
};
use strata_server::RunningNode;
use strata_server::config::dev_config;
use strata_server::grpc::auth::ServerAuth;
use stratadb_client::{
    AccessToken, ClientConfig, ClientError, FeedItemEvent, FeedStartMode, FnTokenProvider,
    KeyElement, KeyspaceRef, LiveFeedProcessor, OnPositionExpired, PutOptions, StrataClient,
    validate_ttl_duration,
};
use tempfile::TempDir;

const TEST_ISSUER: &str = "https://idp.stratadb.test";
const TEST_AUDIENCE: &str = "stratadb";
const TEST_KID: &str = "kid-parity-1";
const TEST_SECRET: &[u8] = b"stratadb-rust-sdk-parity-secret!";

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("unix clock")
        .as_secs()
}

fn sign_test_jwt(sub: &str, roles: &[&str], exp: u64) -> String {
    sign_hs256_token(
        TEST_KID,
        TEST_SECRET,
        &JwtClaims {
            sub: sub.to_owned(),
            iss: TEST_ISSUER.to_owned(),
            aud: AudienceClaim::Single(TEST_AUDIENCE.to_owned()),
            exp,
            roles: roles.iter().map(|r| (*r).to_owned()).collect(),
            ..JwtClaims::default()
        },
    )
    .expect("sign jwt")
}

fn build_auth() -> ServerAuth {
    let mut cfg = OidcVerifierConfig::new(TEST_ISSUER, TEST_AUDIENCE);
    cfg.clock_skew_secs = 0;
    cfg.add_hs256_key(TEST_KID, TEST_SECRET.to_vec());
    let verifier = JwtVerifier::new(cfg).expect("verifier");
    let mut policy = RbacPolicy {
        mode: AuthMode::Oidc,
        ..RbacPolicy::default()
    };
    policy.namespaces.insert(
        "default".to_owned(),
        NamespaceAccess {
            read: BTreeSet::from(["ns.reader".to_owned()]),
            write: BTreeSet::from(["ns.writer".to_owned()]),
            admin: BTreeSet::from(["ns.admin".to_owned()]),
        },
    );
    ServerAuth::oidc(verifier, policy)
}

#[test]
fn default_refresh_skew_is_five_minutes_and_subsecond_ttl_rejected() {
    let cfg = ClientConfig::new("http://127.0.0.1:7000");
    assert_eq!(cfg.token_refresh_ahead, Duration::from_secs(300));

    assert!(matches!(
        validate_ttl_duration(Duration::from_millis(500)),
        Err(ClientError::InvalidRequest { .. })
    ));
    assert!(matches!(
        validate_ttl_duration(Duration::from_millis(1_500)),
        Err(ClientError::InvalidRequest { .. })
    ));
    assert!(matches!(
        validate_ttl_duration(Duration::ZERO),
        Err(ClientError::InvalidRequest { .. })
    ));
    assert_eq!(validate_ttl_duration(Duration::from_secs(5)).unwrap(), 5);
}

#[tokio::test]
async fn connect_falls_back_to_additional_endpoints_and_snapshot_handoff_is_gap_free() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("parity-1".to_owned(), "zone-a".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let mut client_cfg = ClientConfig::new("http://127.0.0.1:1");
    client_cfg.additional_endpoints = vec![node.endpoint_uri()];
    client_cfg.attempt_timeout = Duration::from_secs(2);
    let client = StrataClient::connect(client_cfg)
        .await
        .expect("must fall back to live additional endpoint");

    let ks = KeyspaceRef::new("default", "default");
    client
        .put(
            &ks,
            &[KeyElement::String("item-1".to_owned())],
            Bytes::from_static(br#"{"v":1}"#),
            PutOptions::default(),
        )
        .await
        .expect("put item-1");

    // Snapshot with handoff cursor.
    let snap = client
        .snapshot_with_handoff(&ks, 16)
        .await
        .expect("snapshot with handoff");
    assert_eq!(snap.documents.len(), 1);
    assert!(snap.cursor_token.starts_with("v1."));

    // Mutate after snapshot, then subscribe from cursor token: item-1 must NOT duplicate, item-2 MUST arrive.
    client
        .put(
            &ks,
            &[KeyElement::String("item-2".to_owned())],
            Bytes::from_static(br#"{"v":2}"#),
            PutOptions::default(),
        )
        .await
        .expect("put item-2");

    let mut sub = client
        .subscribe(
            &ks,
            "cg_handoff",
            FeedStartMode::FromCursor(snap.cursor_token),
            OnPositionExpired::Stop,
            16,
        )
        .await
        .expect("subscribe from cursor");
    let ev = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match sub.next_event().await.expect("next event") {
                Some(FeedItemEvent::Change(ch)) => return ch,
                Some(_) => {}
                None => panic!("feed ended before item-2"),
            }
        }
    })
    .await
    .expect("must deliver item-2");
    assert_eq!(ev.key, vec![KeyElement::String("item-2".to_owned())]);

    // LiveFeedProcessor ensures consumer, processes, and persists checkpoints.
    let mut proc = LiveFeedProcessor::new(client.clone(), ks.clone(), "cg_live", "inst-1");
    let reg = proc.start("svc-test").await.expect("ensure consumer");
    assert_eq!(reg.consumer_group, "cg_live");
    let outcome = proc
        .poll_and_process(FeedStartMode::Beginning, OnPositionExpired::Stop, 2, |_| {
            Ok(())
        })
        .await
        .expect("poll_and_process");
    assert_eq!(outcome.processed, 2);
    let cps = client
        .get_checkpoints(&ks, "cg_live")
        .await
        .expect("get checkpoints");
    assert_ne!(cps.len(), 0);

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn subscribe_transparently_reopens_after_mid_stream_jwt_expiry() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("ac06-1".to_owned(), "zone-a".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");
    node.context().set_auth(build_auth()).await;

    let refresh_calls = Arc::new(AtomicUsize::new(0));
    let (refreshed_tx, mut refreshed_rx) = tokio::sync::watch::channel(false);
    let calls_ref = Arc::clone(&refresh_calls);
    let mut client_cfg = ClientConfig::new(node.endpoint_uri());
    client_cfg.token_refresh_ahead = Duration::ZERO;
    client_cfg.token_provider = Some(FnTokenProvider::new(move |force_refresh| {
        let calls = Arc::clone(&calls_ref);
        let tx = refreshed_tx.clone();
        async move {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            let ttl = if n == 0 && !force_refresh { 1 } else { 600 };
            if force_refresh {
                let _ = tx.send(true);
            }
            let tok = sign_test_jwt("svc-feed", &["ns.writer"], now_secs() + ttl);
            Ok(AccessToken::permanent(tok))
        }
    }));
    let client = StrataClient::connect(client_cfg).await.expect("connect");
    let ks = KeyspaceRef::new("default", "default");

    let mut sub = client
        .subscribe(
            &ks,
            "cg_ac06",
            FeedStartMode::Beginning,
            OnPositionExpired::Stop,
            16,
        )
        .await
        .expect("subscribe");

    // Wait until the short-lived 1s JWT expires and triggers a forced refresh on Subscribe,
    // then issue the post-reopen write.
    let writer = client.clone();
    let ks_w = ks.clone();
    let writer_task = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(10), refreshed_rx.wait_for(|&done| done))
            .await
            .expect("Subscribe must trigger forced token refresh after 1s JWT expires")
            .expect("refreshed watch channel open");
        writer
            .put(
                &ks_w,
                &[KeyElement::String("after-expiry".to_owned())],
                Bytes::from_static(br#"{"ok":true}"#),
                PutOptions::default(),
            )
            .await
            .expect("put after expiry");
    });

    let ch = tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            match sub.next_event().await.expect("transparent reopen") {
                Some(FeedItemEvent::Change(c)) => return c,
                Some(_) => {}
                None => panic!("stream unexpectedly ended"),
            }
        }
    })
    .await
    .expect("must deliver post-reopen event");
    writer_task.await.expect("writer joined");

    assert_eq!(ch.key, vec![KeyElement::String("after-expiry".to_owned())]);
    assert!(
        refresh_calls.load(Ordering::SeqCst) >= 2,
        "provider must have been invoked to refresh expired JWT"
    );

    node.shutdown().await.expect("shutdown");
}
