use bytes::Bytes;

use super::*;

#[test]
fn context_format_preserves_exact_rows_and_legacy_tables_decode_without_context() {
    let mut covered = CoveredBases {
        table: JournalBases::new(
            FIRST,
            BTreeMap::from([(7, base(1, 1)), (9, base(2, 1)), (10, base(0, 0))]),
        )
        .unwrap(),
        coverage: Coverage::Committed {
            suffix_through: SECOND,
        },
    };
    let legacy = codec::encode(&covered);
    assert_eq!(&legacy[..8], b"STNJTRM2");
    assert_eq!(codec::decode(&legacy).unwrap(), covered);
    let first = Bytes::from_static(b"seed");
    let second = Bytes::from(vec![0x55; 256]);
    covered
        .table
        .set_replay_context(7, base(1, 1).point, &first)
        .unwrap();
    covered
        .table
        .set_replay_context(9, base(2, 1).point, &second)
        .unwrap();
    let encoded = codec::encode(&covered);
    assert_eq!(&encoded[..8], b"STNJTRM3");
    let restored = codec::decode(&encoded).unwrap();
    assert_eq!(restored, covered);
    assert_eq!(restored.table.replay_context(7), Some(&first));
    assert_eq!(restored.table.replay_context(9), Some(&second));
    assert_eq!(restored.table.replay_context(10), None);

    let first_context = legacy.len() - 4;
    for (offset, byte) in [
        (first_context, 8),                    // unknown partition
        (first_context + 8, 0),                // empty context
        (first_context + 8, u8::MAX),          // invalid length shifts the next record
        (first_context + 16 + first.len(), 7), // duplicate context partition
    ] {
        let mut broken = encoded.clone();
        broken[offset] = byte;
        rewrite_checksum(&mut broken);
        assert!(matches!(codec::decode(&broken), Err(LogError::Corrupt(_))));
    }
    let mut partial = encoded.clone();
    partial.drain(first_context..first_context + 16 + first.len());
    rewrite_checksum(&mut partial);
    assert!(matches!(codec::decode(&partial), Err(LogError::Corrupt(_))));

    let mut missing = legacy;
    missing[..8].copy_from_slice(b"STNJTRM3");
    rewrite_checksum(&mut missing);
    assert!(matches!(codec::decode(&missing), Err(LogError::Corrupt(_))));

    let mut truncated = encoded;
    truncated.remove(truncated.len() - 5);
    rewrite_checksum(&mut truncated);
    assert!(matches!(
        codec::decode(&truncated),
        Err(LogError::Corrupt(_))
    ));
}

#[test]
fn zero_base_context_format_survives_suffix_advancement() {
    let dir = TempDir::new().unwrap();
    let journal = LockedDirectory::open(dir.path()).unwrap();
    let mut store = BaseStore::open(&journal).unwrap();
    let mut table = JournalBases::new(FIRST, BTreeMap::from([(7, base(0, 0))])).unwrap();
    table.require_replay_context();
    let committed = CoveredBases {
        table,
        coverage: Coverage::Committed {
            suffix_through: SECOND,
        },
    };
    let encoded = codec::encode(&committed);
    assert_eq!(&encoded[..8], b"STNJTRM3");
    assert_eq!(codec::decode(&encoded).unwrap(), committed);
    store.save(&journal, committed).unwrap();

    let third = SECOND.saturating_add(1);
    store.advance_suffix(&journal, third).unwrap();
    let reopened = BaseStore::open(&journal).unwrap();
    let committed = reopened.load(&journal).unwrap().unwrap();
    assert_eq!(
        committed.coverage,
        Coverage::Committed {
            suffix_through: third
        }
    );
    assert!(committed.table.requires_replay_context());
    assert_eq!(committed.table.replay_context(7), None);
}

#[test]
fn incomplete_context_table_is_rejected_before_publication() {
    let dir = TempDir::new().unwrap();
    let journal = LockedDirectory::open(dir.path()).unwrap();
    let mut store = BaseStore::open(&journal).unwrap();
    let mut table =
        JournalBases::new(FIRST, BTreeMap::from([(7, base(1, 1)), (9, base(2, 1))])).unwrap();
    table
        .set_replay_context(7, base(1, 1).point, b"seed")
        .unwrap();
    let partial = CoveredBases {
        table,
        coverage: Coverage::Committed {
            suffix_through: SECOND,
        },
    };
    assert!(matches!(
        store.save(&journal, partial),
        Err(LogError::Corrupt(_))
    ));
    assert!(store.load(&journal).unwrap().is_none());
}

fn rewrite_checksum(encoded: &mut [u8]) {
    let (data, checksum) = encoded.split_at_mut(encoded.len() - 4);
    checksum.copy_from_slice(&crc32c(data).to_le_bytes());
}
