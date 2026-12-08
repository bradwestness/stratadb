//! Regression tests for Round 1 protobuf wire-contract and boundary-validation findings.

use bytes::Bytes;
use strata_proto::ProtoError;
use strata_proto::peer::v1 as peer_v1;
use strata_proto::peer_codec::{
    MAX_ENTRIES_PER_PEER_RPC, validate_append_request, validate_append_response,
    validate_fetch_log_chunk, validate_heartbeat_request, validate_heartbeat_response,
    validate_probe_request, validate_probe_response,
};
use strata_proto::v1;
use strata_proto::validate::{
    MAX_BATCH_BYTES, MAX_DOCUMENT_BYTES, MAX_PAGE_TOKEN_BYTES, MAX_PATCH_PAYLOAD_BYTES,
    MAX_SCHEMA_KEYSPACES, MAX_SUBSCRIBE_BATCH_SIZE, validate_apply_schema_request,
    validate_batch_request, validate_checkpoint_request, validate_get_request,
    validate_keyspace_spec, validate_patch_request, validate_scan_request,
    validate_subscribe_request,
};

fn keyspace() -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: "storefront".to_owned(),
        keyspace: "products".to_owned(),
    }
}

fn simple_key() -> v1::TupleKey {
    v1::TupleKey {
        components: vec![v1::KeyValue {
            value: Some(v1::key_value::Value::StringValue("item-1".to_owned())),
        }],
    }
}

fn simple_pattern() -> v1::KeyPattern {
    v1::KeyPattern {
        components: vec![v1::KeyComponentMatcher {
            matcher: Some(v1::key_component_matcher::Matcher::Any(true)),
        }],
    }
}

fn valid_spec(name: &str) -> v1::KeyspaceSpec {
    v1::KeyspaceSpec {
        keyspace: Some(v1::KeyspaceRef {
            namespace: "storefront".to_owned(),
            keyspace: name.to_owned(),
        }),
        tier_profile: v1::TierProfile::Full as i32,
        key_levels: vec![v1::KeyLevelSpec {
            name: "id".to_owned(),
            level_type: v1::KeyLevelType::String as i32,
        }],
        group_depth: 1,
        feed_images: v1::FeedImageMode::NewAndOld as i32,
        default_ttl_seconds: None,
        indexes: vec![v1::IndexSpec {
            name: "by_id".to_owned(),
            scope: v1::IndexScope::Global as i32,
            key_levels: vec![v1::IndexKeyLevelSpec {
                name: "id".to_owned(),
                level_type: v1::KeyLevelType::String as i32,
                source_expr: "$key.id".to_owned(),
            }],
            state: v1::IndexState::Active as i32,
        }],
    }
}

#[test]
fn probe_request_allows_zero_max_entries_for_fencing_probe() {
    validate_probe_request(&peer_v1::ProbeRequest {
        partition_id: "p0".to_owned(),
        epoch: 3,
        entries_after: 0,
        max_entries: 0,
    })
    .expect("max_entries == 0 must be accepted for metadata/fencing probe");

    assert!(matches!(
        validate_probe_request(&peer_v1::ProbeRequest {
            partition_id: "p0".to_owned(),
            epoch: 3,
            entries_after: 0,
            max_entries: u32::try_from(MAX_ENTRIES_PER_PEER_RPC + 1).expect("u32"),
        }),
        Err(ProtoError::CountOutOfBounds {
            field: "max_entries",
            ..
        })
    ));
}

#[test]
fn heartbeat_request_and_response_require_valid_commit_point() {
    validate_heartbeat_request(&peer_v1::HeartbeatRequest {
        partition_id: "p0".to_owned(),
        epoch: 2,
        owner_node_id: "node-a".to_owned(),
        commit_point: Some(peer_v1::LogPoint {
            position: 0,
            epoch: 0,
        }),
        wall_clock_us: 0,
    })
    .expect("zero commit_point valid before first commit");

    assert!(matches!(
        validate_heartbeat_request(&peer_v1::HeartbeatRequest {
            partition_id: "p0".to_owned(),
            epoch: 2,
            owner_node_id: "node-a".to_owned(),
            commit_point: None,
            wall_clock_us: 0,
        }),
        Err(ProtoError::MissingField {
            field: "commit_point"
        })
    ));
    assert!(matches!(
        validate_heartbeat_request(&peer_v1::HeartbeatRequest {
            partition_id: "p0".to_owned(),
            epoch: 2,
            owner_node_id: "node-a".to_owned(),
            commit_point: Some(peer_v1::LogPoint {
                position: 5,
                epoch: 0,
            }),
            wall_clock_us: 0,
        }),
        Err(ProtoError::InvalidField {
            field: "commit_point",
            ..
        })
    ));
    assert!(matches!(
        validate_heartbeat_request(&peer_v1::HeartbeatRequest {
            partition_id: "p0".to_owned(),
            epoch: 2,
            owner_node_id: "node-a".to_owned(),
            commit_point: Some(peer_v1::LogPoint {
                position: 5,
                epoch: 3,
            }),
            wall_clock_us: 0,
        }),
        Err(ProtoError::InvalidField {
            field: "commit_point.epoch",
            ..
        })
    ));

    validate_heartbeat_response(&peer_v1::HeartbeatResponse {
        result: Some(peer_v1::heartbeat_response::Result::Ack(
            peer_v1::HeartbeatAck {
                promised_epoch: 2,
                durable_position: 5,
                wall_clock_us: 0,
            },
        )),
    })
    .expect("valid heartbeat ack");
    assert!(matches!(
        validate_heartbeat_response(&peer_v1::HeartbeatResponse { result: None }),
        Err(ProtoError::MissingField { field: "result" })
    ));
    assert!(matches!(
        validate_heartbeat_response(&peer_v1::HeartbeatResponse {
            result: Some(peer_v1::heartbeat_response::Result::Fenced(
                peer_v1::PeerFenced { promised_epoch: 0 }
            )),
        }),
        Err(ProtoError::InvalidField {
            field: "fenced.promised_epoch",
            ..
        })
    ));
}

fn peer_entry(position: u64, epoch: u64, payload: &'static [u8]) -> peer_v1::LogEntry {
    peer_v1::LogEntry {
        position,
        epoch,
        payload: Bytes::from_static(payload),
        stle_frame: Bytes::new(),
    }
}

#[test]
fn probe_response_enforces_commit_witness_contiguity_and_tail_invariants() {
    let valid_ok = peer_v1::ProbeOk {
        promised_epoch: 4,
        last_point: Some(peer_v1::LogPoint {
            position: 3,
            epoch: 3,
        }),
        commit_index: 2,
        // Partial catch-up witness may have position > last_point.position while epoch <= promised_epoch.
        min_witness_point: Some(peer_v1::LogPoint {
            position: 10,
            epoch: 4,
        }),
        entries: vec![peer_entry(2, 2, b"\x02a"), peer_entry(3, 3, b"\x02b")],
    };
    validate_probe_response(&peer_v1::ProbeResponse {
        result: Some(peer_v1::probe_response::Result::Ok(valid_ok.clone())),
    })
    .expect("valid probe response");

    // commit_index > last_point.position
    let mut bad_commit = valid_ok.clone();
    bad_commit.commit_index = 4;
    assert!(matches!(
        validate_probe_response(&peer_v1::ProbeResponse {
            result: Some(peer_v1::probe_response::Result::Ok(bad_commit)),
        }),
        Err(ProtoError::InvalidField {
            field: "ok.commit_index",
            ..
        })
    ));

    // Missing min_witness_point
    let mut missing_witness = valid_ok.clone();
    missing_witness.min_witness_point = None;
    assert!(matches!(
        validate_probe_response(&peer_v1::ProbeResponse {
            result: Some(peer_v1::probe_response::Result::Ok(missing_witness)),
        }),
        Err(ProtoError::MissingField {
            field: "ok.min_witness_point"
        })
    ));

    // min_witness_point.epoch > promised_epoch
    let mut future_witness = valid_ok.clone();
    future_witness.min_witness_point = Some(peer_v1::LogPoint {
        position: 5,
        epoch: 5,
    });
    assert!(matches!(
        validate_probe_response(&peer_v1::ProbeResponse {
            result: Some(peer_v1::probe_response::Result::Ok(future_witness)),
        }),
        Err(ProtoError::InvalidField {
            field: "ok.min_witness_point.epoch",
            ..
        })
    ));

    // Gapped entry positions
    let mut gapped = valid_ok.clone();
    gapped.entries[0].position = 1;
    assert!(matches!(
        validate_probe_response(&peer_v1::ProbeResponse {
            result: Some(peer_v1::probe_response::Result::Ok(gapped)),
        }),
        Err(ProtoError::InvalidField {
            field: "entries.position",
            ..
        })
    ));

    // Entry past last_point.position
    let mut past_last = valid_ok.clone();
    past_last.entries.push(peer_v1::LogEntry {
        position: 4,
        epoch: 3,
        payload: Bytes::from_static(b"\x02c"),
        stle_frame: Bytes::new(),
    });
    assert!(matches!(
        validate_probe_response(&peer_v1::ProbeResponse {
            result: Some(peer_v1::probe_response::Result::Ok(past_last)),
        }),
        Err(ProtoError::InvalidField {
            field: "entries.position",
            ..
        })
    ));

    // Tail entry epoch mismatches last_point.epoch
    let mut tail_mismatch = valid_ok;
    tail_mismatch.entries[1].epoch = 2;
    assert!(matches!(
        validate_probe_response(&peer_v1::ProbeResponse {
            result: Some(peer_v1::probe_response::Result::Ok(tail_mismatch)),
        }),
        Err(ProtoError::InvalidField {
            field: "entries.epoch",
            ..
        })
    ));
}

#[test]
fn append_catchup_target_and_conflict_position_validation() {
    let bad_catchup = peer_v1::AppendRequest {
        partition_id: "p0".to_owned(),
        epoch: 3,
        prev: Some(peer_v1::LogPoint {
            position: 5,
            epoch: 2,
        }),
        entries: vec![peer_v1::LogEntry {
            position: 6,
            epoch: 3,
            payload: Bytes::from_static(b"\x02x"),
            stle_frame: Bytes::new(),
        }],
        leader_commit: 5,
        catchup_target: Some(peer_v1::LogPoint {
            position: 5,
            epoch: 3,
        }),
    };
    assert!(matches!(
        validate_append_request(&bad_catchup),
        Err(ProtoError::InvalidField {
            field: "catchup_target",
            ..
        })
    ));

    let bad_conflict = peer_v1::AppendResponse {
        result: Some(peer_v1::append_response::Result::LogMismatch(
            peer_v1::AppendLogMismatch {
                promised_epoch: 3,
                last_point: Some(peer_v1::LogPoint {
                    position: 4,
                    epoch: 2,
                }),
                conflict_position: 5,
            },
        )),
    };
    assert!(matches!(
        validate_append_response(&bad_conflict),
        Err(ProtoError::InvalidField {
            field: "log_mismatch.conflict_position",
            ..
        })
    ));

    // STLE-only AppendRequest entry (empty `payload`, populated `stle_frame`) is valid.
    let stle_only = peer_v1::AppendRequest {
        partition_id: "p0".to_owned(),
        epoch: 3,
        prev: Some(peer_v1::LogPoint {
            position: 0,
            epoch: 0,
        }),
        entries: vec![peer_v1::LogEntry {
            position: 1,
            epoch: 3,
            payload: Bytes::new(),
            stle_frame: Bytes::from(vec![b'x'; 64]),
        }],
        leader_commit: 0,
        catchup_target: None,
    };
    validate_append_request(&stle_only).expect("STLE-only append entry must validate");

    // Entry with both `payload` and `stle_frame` empty must fail.
    let mut both_empty = stle_only.clone();
    both_empty.entries[0].stle_frame = Bytes::new();
    assert!(matches!(
        validate_append_request(&both_empty),
        Err(ProtoError::InvalidField {
            field: "entries.payload",
            ..
        })
    ));

    // Combined dual `payload + stle_frame` exceeding MAX_PEER_MESSAGE_BYTES must fail.
    let mut dual_oversized = stle_only;
    dual_oversized.entries = vec![
        peer_v1::LogEntry {
            position: 1,
            epoch: 3,
            payload: Bytes::from(vec![b'a'; 5 * 1024 * 1024]),
            stle_frame: Bytes::from(vec![b'b'; 5 * 1024 * 1024]),
        },
        peer_v1::LogEntry {
            position: 2,
            epoch: 3,
            payload: Bytes::from(vec![b'a'; 5 * 1024 * 1024]),
            stle_frame: Bytes::from(vec![b'b'; 5 * 1024 * 1024]),
        },
    ];
    assert!(matches!(
        validate_append_request(&dual_oversized),
        Err(ProtoError::PayloadTooLarge {
            field: "entries",
            ..
        })
    ));
}

#[test]
fn fetch_log_chunk_validation() {
    validate_fetch_log_chunk(&peer_v1::FetchLogChunk {
        epoch: 2,
        commit_index: 2,
        entries: vec![
            peer_v1::LogEntry {
                position: 1,
                epoch: 1,
                payload: Bytes::from_static(b"\x02a"),
                stle_frame: Bytes::new(),
            },
            peer_v1::LogEntry {
                position: 2,
                epoch: 2,
                payload: Bytes::from_static(b"\x02b"),
                stle_frame: Bytes::new(),
            },
        ],
        reached_tip: true,
    })
    .expect("valid fetch chunk");

    // Empty chunk at tip is valid
    validate_fetch_log_chunk(&peer_v1::FetchLogChunk {
        epoch: 1,
        commit_index: 0,
        entries: vec![],
        reached_tip: true,
    })
    .expect("valid empty tip chunk");

    // Uncommitted entry (position > commit_index) must fail
    assert!(matches!(
        validate_fetch_log_chunk(&peer_v1::FetchLogChunk {
            epoch: 2,
            commit_index: 1,
            entries: vec![
                peer_v1::LogEntry {
                    position: 1,
                    epoch: 2,
                    payload: Bytes::from_static(b"\x02a"),
                    stle_frame: Bytes::new(),
                },
                peer_v1::LogEntry {
                    position: 2,
                    epoch: 2,
                    payload: Bytes::from_static(b"\x02b"),
                    stle_frame: Bytes::new(),
                },
            ],
            reached_tip: false,
        }),
        Err(ProtoError::InvalidField {
            field: "entries.position",
            ..
        })
    ));

    // Entry epoch > chunk.epoch must fail
    assert!(matches!(
        validate_fetch_log_chunk(&peer_v1::FetchLogChunk {
            epoch: 2,
            commit_index: 5,
            entries: vec![peer_v1::LogEntry {
                position: 1,
                epoch: 3,
                payload: Bytes::from_static(b"\x02a"),
                stle_frame: Bytes::new(),
            }],
            reached_tip: false,
        }),
        Err(ProtoError::InvalidField {
            field: "entries.epoch",
            ..
        })
    ));
}

#[test]
fn unknown_enum_discriminants_rejected_across_data_and_admin_validators() {
    // GetRequest.consistency
    validate_get_request(&v1::GetRequest {
        keyspace: Some(keyspace()),
        key: Some(simple_key()),
        consistency: v1::ReadConsistency::Linearizable as i32,
    })
    .expect("valid get");
    for bad in [99, -1] {
        assert!(matches!(
            validate_get_request(&v1::GetRequest {
                keyspace: Some(keyspace()),
                key: Some(simple_key()),
                consistency: bad,
            }),
            Err(ProtoError::InvalidField {
                field: "consistency",
                ..
            })
        ));
        assert!(matches!(
            validate_scan_request(&v1::ScanRequest {
                keyspace: Some(keyspace()),
                pattern: Some(simple_pattern()),
                filter_cel: None,
                limit: 10,
                page_token: Bytes::new(),
                consistency: bad,
                include_metrics: false,
                index_hint: None,
                reverse: false,
            }),
            Err(ProtoError::InvalidField {
                field: "consistency",
                ..
            })
        ));
    }

    // KeyspaceSpec & IndexSpec unknown enum values
    for bad in [99, -1] {
        let mut s = valid_spec("products");
        s.tier_profile = bad;
        assert!(matches!(
            validate_keyspace_spec(&s),
            Err(ProtoError::InvalidField {
                field: "tier_profile",
                ..
            })
        ));

        let mut s = valid_spec("products");
        s.feed_images = bad;
        assert!(matches!(
            validate_keyspace_spec(&s),
            Err(ProtoError::InvalidField {
                field: "feed_images",
                ..
            })
        ));

        let mut s = valid_spec("products");
        s.key_levels[0].level_type = bad;
        assert!(matches!(
            validate_keyspace_spec(&s),
            Err(ProtoError::InvalidField {
                field: "key_levels.level_type",
                ..
            })
        ));

        let mut s = valid_spec("products");
        s.indexes[0].scope = bad;
        assert!(matches!(
            validate_keyspace_spec(&s),
            Err(ProtoError::InvalidField {
                field: "indexes.scope",
                ..
            })
        ));

        let mut s = valid_spec("products");
        s.indexes[0].state = bad;
        assert!(matches!(
            validate_keyspace_spec(&s),
            Err(ProtoError::InvalidField {
                field: "indexes.state",
                ..
            })
        ));

        let mut s = valid_spec("products");
        s.indexes[0].key_levels[0].level_type = bad;
        assert!(matches!(
            validate_keyspace_spec(&s),
            Err(ProtoError::InvalidField {
                field: "indexes.key_levels.level_type",
                ..
            })
        ));
    }
}

#[test]
fn aggregate_patch_and_batch_payload_bounds_enforced() {
    // PatchRequest aggregate JSON payload > MAX_PATCH_PAYLOAD_BYTES
    let half_plus = vec![b'a'; (MAX_PATCH_PAYLOAD_BYTES / 2) + 1];
    let oversized_patch = v1::PatchRequest {
        keyspace: Some(keyspace()),
        key: Some(simple_key()),
        ops: vec![
            v1::PatchOp {
                op: Some(v1::patch_op::Op::Set(v1::PatchSetOp {
                    path: "/a".to_owned(),
                    json_value: Bytes::from(half_plus.clone()),
                })),
            },
            v1::PatchOp {
                op: Some(v1::patch_op::Op::Set(v1::PatchSetOp {
                    path: "/b".to_owned(),
                    json_value: Bytes::from(half_plus),
                })),
            },
        ],
        precondition_cel: None,
        if_version: None,
        idempotency_key: String::new(),
        ttl_seconds: None,
        return_document: false,
    };
    assert!(matches!(
        validate_patch_request(&oversized_patch),
        Err(ProtoError::PayloadTooLarge {
            field: "ops",
            limit,
            ..
        }) if limit == MAX_PATCH_PAYLOAD_BYTES
    ));

    // BatchRequest aggregate wire bytes > MAX_BATCH_BYTES (three 1.5 MiB Puts = 4.5 MiB)
    let large_doc = Bytes::from(vec![b' '; (MAX_DOCUMENT_BYTES * 3) / 4]);
    let put_op = || v1::BatchOp {
        op: Some(v1::batch_op::Op::Put(v1::PutRequest {
            keyspace: Some(keyspace()),
            key: Some(simple_key()),
            json: large_doc.clone(),
            if_version: None,
            if_not_exists: false,
            idempotency_key: String::new(),
            ttl_seconds: None,
            return_previous: false,
        })),
    };
    let batch_req = v1::BatchRequest {
        keyspace: Some(keyspace()),
        ops: vec![put_op(), put_op(), put_op()],
        idempotency_key: String::new(),
    };
    assert!(matches!(
        validate_batch_request(&batch_req),
        Err(ProtoError::PayloadTooLarge {
            field: "ops",
            limit,
            ..
        }) if limit == MAX_BATCH_BYTES
    ));
}

#[test]
fn scan_page_token_and_schema_bounds_enforced() {
    // ScanRequest.page_token > MAX_PAGE_TOKEN_BYTES
    assert!(matches!(
        validate_scan_request(&v1::ScanRequest {
            keyspace: Some(keyspace()),
            pattern: Some(simple_pattern()),
            filter_cel: None,
            limit: 10,
            page_token: Bytes::from(vec![b'x'; MAX_PAGE_TOKEN_BYTES + 1]),
            consistency: v1::ReadConsistency::Eventual as i32,
            include_metrics: false,
            index_hint: None,
            reverse: false,
        }),
        Err(ProtoError::PayloadTooLarge {
            field: "page_token",
            limit,
            ..
        }) if limit == MAX_PAGE_TOKEN_BYTES
    ));

    // ApplySchemaRequest.keyspaces.len() > MAX_SCHEMA_KEYSPACES
    let too_many_ks: Vec<v1::KeyspaceSpec> = (0..=MAX_SCHEMA_KEYSPACES)
        .map(|i| valid_spec(&format!("ks-{i}")))
        .collect();
    assert!(matches!(
        validate_apply_schema_request(&v1::ApplySchemaRequest {
            namespace: "storefront".to_owned(),
            keyspaces: too_many_ks,
            dry_run: true,
        }),
        Err(ProtoError::CountOutOfBounds {
            field: "keyspaces",
            limit,
            ..
        }) if limit == MAX_SCHEMA_KEYSPACES
    ));

    // Duplicate index key level names rejected
    let mut dup_idx_lvl = valid_spec("products");
    dup_idx_lvl.indexes[0]
        .key_levels
        .push(v1::IndexKeyLevelSpec {
            name: "id".to_owned(),
            level_type: v1::KeyLevelType::String as i32,
            source_expr: "$.other".to_owned(),
        });
    assert!(matches!(
        validate_keyspace_spec(&dup_idx_lvl),
        Err(ProtoError::InvalidField {
            field: "indexes.key_levels.name",
            ..
        })
    ));
}

#[test]
fn subscribe_and_checkpoint_enforce_start_from_batch_size_cursors_and_uniqueness() {
    let base_sub = v1::SubscribeRequest {
        keyspace: Some(keyspace()),
        consumer_group: "cg-1".to_owned(),
        partition_id: "p0".to_owned(),
        start_from: Some(v1::subscribe_request::StartFrom::FromBeginning(true)),
        max_batch_size: 128,
    };
    validate_subscribe_request(&base_sub).expect("valid subscribe");

    // Missing start_from
    let mut missing = base_sub.clone();
    missing.start_from = None;
    assert!(matches!(
        validate_subscribe_request(&missing),
        Err(ProtoError::MissingField {
            field: "start_from"
        })
    ));

    // False boolean start_from variants
    for (variant, expected_field) in [
        (
            v1::subscribe_request::StartFrom::FromBeginning(false),
            "start_from.from_beginning",
        ),
        (
            v1::subscribe_request::StartFrom::FromLatest(false),
            "start_from.from_latest",
        ),
        (
            v1::subscribe_request::StartFrom::FromCheckpoint(false),
            "start_from.from_checkpoint",
        ),
    ] {
        let mut bad = base_sub.clone();
        bad.start_from = Some(variant);
        assert!(matches!(
            validate_subscribe_request(&bad),
            Err(ProtoError::InvalidField { field, .. }) if field == expected_field
        ));
    }

    // Unbounded max_batch_size
    let mut huge_batch = base_sub.clone();
    huge_batch.max_batch_size = MAX_SUBSCRIBE_BATCH_SIZE + 1;
    assert!(matches!(
        validate_subscribe_request(&huge_batch),
        Err(ProtoError::CountOutOfBounds {
            field: "max_batch_size",
            ..
        })
    ));

    // Invalid (epoch, position) cursor in SubscribeRequest
    for (epoch, position) in [(0, 42), (3, 0)] {
        let mut bad_cur = base_sub.clone();
        bad_cur.start_from = Some(v1::subscribe_request::StartFrom::Cursor(v1::FeedCursor {
            partition_id: "p0".to_owned(),
            epoch,
            position,
        }));
        assert!(matches!(
            validate_subscribe_request(&bad_cur),
            Err(ProtoError::InvalidField {
                field: "cursor",
                ..
            })
        ));
    }

    // Invalid cursor in CheckpointRequest
    assert!(matches!(
        validate_checkpoint_request(&v1::CheckpointRequest {
            keyspace: Some(keyspace()),
            consumer_group: "cg-1".to_owned(),
            cursors: vec![v1::FeedCursor {
                partition_id: "p0".to_owned(),
                epoch: 0,
                position: 42,
            }],
        }),
        Err(ProtoError::InvalidField {
            field: "cursors",
            ..
        })
    ));

    // Duplicate partition_id in CheckpointRequest
    assert!(matches!(
        validate_checkpoint_request(&v1::CheckpointRequest {
            keyspace: Some(keyspace()),
            consumer_group: "cg-1".to_owned(),
            cursors: vec![
                v1::FeedCursor {
                    partition_id: "p0".to_owned(),
                    epoch: 2,
                    position: 100,
                },
                v1::FeedCursor {
                    partition_id: "p0".to_owned(),
                    epoch: 2,
                    position: 50,
                },
            ],
        }),
        Err(ProtoError::InvalidField {
            field: "cursors.partition_id",
            ..
        })
    ));
}
