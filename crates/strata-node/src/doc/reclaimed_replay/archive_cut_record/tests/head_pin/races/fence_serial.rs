use super::*;

pub(super) enum FenceReadFault {
    ChangeSerial,
    DropSerialAndChecksum,
}

impl FenceReadFault {
    pub(super) fn apply(self, bytes: &[u8]) -> Bytes {
        let mut fields: serde_json::Map<String, serde_json::Value> =
            serde_json::from_slice(bytes).unwrap();
        assert_eq!(fields["journal_cut_fence_serial"], 2);
        match self {
            Self::ChangeSerial => {
                fields.insert("journal_cut_fence_serial".into(), 1.into());
            }
            Self::DropSerialAndChecksum => {
                fields.remove("journal_cut_fence_serial").unwrap();
                fields.remove("journal_cut_fence_crc32c").unwrap();
            }
        }
        Bytes::from(serde_json::to_vec(&fields).unwrap())
    }
}

#[tokio::test]
async fn corrupt_fence_serial_cannot_restore_a_pending_pins_content_token() {
    assert_corrupt_fence_blocks_successor(FenceReadFault::ChangeSerial).await;
}

#[tokio::test]
async fn missing_fence_serial_and_checksum_cannot_restore_a_pending_pins_content_token() {
    assert_corrupt_fence_blocks_successor(FenceReadFault::DropSerialAndChecksum).await;
}

async fn assert_corrupt_fence_blocks_successor(fault: FenceReadFault) {
    use crate::sst::manifest::boot_fence::{fence_retirement, register_cut_pin};

    let env = PinRaceEnv {
        store: PausedPinStore {
            content_tokens: true,
            intercepted: AtomicBool::new(true),
            ..PausedPinStore::default()
        },
        ..PinRaceEnv::default()
    };
    let store = &env.store;
    let mut incumbent = renewer(7);
    let heartbeat_token = incumbent.renew(&env).await.unwrap();
    let (head, _) = create_cut_head(&store.inner).await;
    register_cut_pin(store, &head).await.unwrap();
    assert!(
        fence_retirement(store, "node-a", Some(&heartbeat_token), |boot| boot == 7)
            .await
            .unwrap()
    );
    let heartbeat_token = incumbent.renew(&env).await.unwrap();
    let (_, token) = load_head(store, "p0").await.unwrap();
    assert!(token.as_str().contains("\"journal_cut_fence_serial\":1"));
    store.intercepted.store(false, Ordering::Relaxed);

    let outcome = race_pin(store, &head, &token, async || {
        assert!(
            fence_retirement(store, "node-a", Some(&heartbeat_token), |boot| boot == 7)
                .await
                .unwrap()
        );
        let heartbeat_token = incumbent.renew(&env).await.unwrap();
        let (_, fenced_token) = load_head(store, "p0").await.unwrap();
        assert!(
            fenced_token
                .as_str()
                .contains("\"journal_cut_fence_serial\":2")
        );

        *store.fence_read_fault.lock().unwrap() = Some(fault);
        let mut successor = renewer(8);
        let result = successor.renew(&env).await;
        assert!(matches!(result, Err(CoordError::Codec(_))), "{result:?}");
        assert_eq!(
            store
                .head(&liveness_path("node-a").unwrap())
                .await
                .unwrap()
                .token,
            heartbeat_token
        );
        assert_eq!(
            load_head(store, "p0").await.unwrap(),
            (head.clone(), fenced_token)
        );

        successor.renew(&env).await.unwrap();
    })
    .await;
    assert!(
        matches!(outcome, HeadCasOutcome::Conflict { current, token: current_token }
        if current == head && current_token != token)
    );
}
