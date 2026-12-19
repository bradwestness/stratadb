use super::*;
use crate::sst::manifest::FoldedReplay;

fn point(position: u64, epoch: u64) -> LogPoint {
    LogPoint {
        position: LogPosition(position),
        epoch: Epoch(epoch),
    }
}

fn context() -> DocumentReplayContext {
    DocumentReplayContext::from_cut(
        ManifestScope::new(NonZeroU64::MIN, "p0").unwrap(),
        point(3, 2),
        LogPosition(2),
        10,
        point(8, 4),
        FoldCheckpoint {
            version: NonZeroU64::MIN,
            checksum: 42,
        },
    )
    .unwrap()
}

#[test]
fn rejects_malformed_or_inconsistent_replay_context() {
    let expected = context();
    let bytes = expected.encode();
    assert_eq!(DocumentReplayContext::decode(&bytes).unwrap(), expected);
    for (offset, value) in [
        (0, b'X'),
        (8, 0),
        (16, 0),
        (24, 0),
        (32, 4),
        (48, 3),
        (56, 1),
        (64, 0),
        (HEADER_BYTES, b'/'),
    ] {
        let mut corrupt = bytes.to_vec();
        corrupt[offset] = value;
        assert!(matches!(
            DocumentReplayContext::decode(&corrupt),
            Err(ReclaimedReplayError::Invalid(_))
        ));
    }
    for len in 0..=HEADER_BYTES {
        assert!(DocumentReplayContext::decode(&bytes[..len]).is_err());
    }
}

#[test]
fn sealed_prefix_digest_round_trips_in_a_versioned_context() {
    let legacy = context();
    let legacy_bytes = legacy.encode();
    assert!(legacy_bytes.starts_with(b"STNJDOC1"));
    let legacy = DocumentReplayContext::decode(&legacy_bytes).unwrap();
    assert!(legacy.sealed_recovery_anchor().is_none());
    let mut sealed = legacy;
    sealed.sealed_prefix_digest = Some([0xa5; SEALED_DIGEST_BYTES]);
    let encoded = sealed.encode();
    assert!(encoded.starts_with(b"STNJDOC2"));
    assert_eq!(&encoded[8..HEADER_BYTES], &legacy_bytes[8..HEADER_BYTES]);
    assert_eq!(
        &encoded[context_header_bytes(true)..],
        &legacy_bytes[HEADER_BYTES..]
    );
    assert_eq!(DocumentReplayContext::decode(&encoded).unwrap(), sealed);
    let anchor = sealed.sealed_recovery_anchor().unwrap();
    assert_eq!(anchor.point, sealed.base);
    assert_eq!(anchor.digest, [0xa5; SEALED_DIGEST_BYTES]);
    for len in 0..=context_header_bytes(true) {
        assert!(DocumentReplayContext::decode(&encoded[..len]).is_err());
    }
    let mut wrong_point = LogReplayBase {
        point: point(4, 2),
        context: Some(encoded),
    };
    assert!(DocumentReplayContext::from_base(&wrong_point, &sealed.scope).is_err());
    wrong_point.point = sealed.base;
    let other_generation = ManifestScope::new(NonZeroU64::new(2).unwrap(), "p0").unwrap();
    assert!(DocumentReplayContext::from_base(&wrong_point, &other_generation).is_err());
}

#[test]
fn requires_folded_replay_metadata_covering_the_cut() {
    let context = context();
    let valid = ManifestPrefix {
        applied_position: LogPosition(5),
        applied_hlc_us: 11,
        folded_replay: Some(FoldedReplay {
            applied_epoch: Epoch(2),
            last_mutation_position: LogPosition(4),
        }),
    };
    assert!(context.verify_folded_coverage(valid).is_ok());
    for bad in [
        ManifestPrefix {
            applied_position: LogPosition(2),
            ..valid
        },
        ManifestPrefix {
            applied_hlc_us: 9,
            ..valid
        },
        ManifestPrefix {
            folded_replay: None,
            ..valid
        },
        ManifestPrefix {
            folded_replay: Some(FoldedReplay {
                applied_epoch: Epoch(1),
                last_mutation_position: LogPosition(4),
            }),
            ..valid
        },
        ManifestPrefix {
            folded_replay: Some(FoldedReplay {
                applied_epoch: Epoch(2),
                last_mutation_position: LogPosition(1),
            }),
            ..valid
        },
    ] {
        assert!(
            matches!(context.verify_folded_coverage(bad), Err(ReclaimedReplayError::BaseCoverage(base)) if base == context.base)
        );
    }
}
