//! Contract, codec, boundary-validation, and loopback HTTP/2 gRPC tests for `strata.peer.v1` and `strata.v1`.

use std::collections::BTreeMap;

use bytes::Bytes;
use prost::Message;
use prost_types::FileDescriptorSet;
use strata_proto::peer::v1 as peer_v1;
use strata_proto::peer_codec::{
    MAX_ENTRIES_PER_PEER_RPC, MAX_LOG_ENTRY_PAYLOAD_BYTES, MAX_PEER_MESSAGE_BYTES, decode_bounded,
    encode_bounded, log_entry_from_proto, log_entry_to_proto, log_point_from_proto,
    log_point_to_proto, validate_append_request, validate_append_response,
    validate_fetch_log_request, validate_heartbeat_request, validate_probe_request,
    validate_probe_response, validate_read_index_request, validate_read_index_response,
};
use strata_proto::v1;
use strata_proto::validate::{
    DEFAULT_NAMESPACE, MAX_DOCUMENT_BYTES, MAX_SCAN_LIMIT, normalize_namespace,
    validate_apply_schema_request, validate_batch_request, validate_checkpoint_request,
    validate_delete_request, validate_json_pointer, validate_key_pattern, validate_keyspace_spec,
    validate_patch_request, validate_put_request, validate_scan_request,
    validate_subscribe_request, validate_tuple_key,
};
use strata_proto::{FILE_DESCRIPTOR_SET, ProtoError};
use strata_substrate::{Epoch, LogEntry, LogPoint, LogPosition};

fn sample_keyspace() -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: "storefront".to_owned(),
        keyspace: "products".to_owned(),
    }
}

fn sample_tuple_key() -> v1::TupleKey {
    v1::TupleKey {
        components: vec![
            v1::KeyValue {
                value: Some(v1::key_value::Value::StringValue("electronics".to_owned())),
            },
            v1::KeyValue {
                value: Some(v1::key_value::Value::UuidValue(Bytes::from_static(
                    &[0x42_u8; 16],
                ))),
            },
            v1::KeyValue {
                value: Some(v1::key_value::Value::Int64Value(-7)),
            },
            v1::KeyValue {
                value: Some(v1::key_value::Value::Uint64Value(99)),
            },
            v1::KeyValue {
                value: Some(v1::key_value::Value::Float64Value(19.99)),
            },
            v1::KeyValue {
                value: Some(v1::key_value::Value::BoolValue(true)),
            },
            v1::KeyValue {
                value: Some(v1::key_value::Value::BytesValue(Bytes::from_static(
                    b"\x00\xff",
                ))),
            },
            v1::KeyValue {
                value: Some(v1::key_value::Value::TimestampMicros(1_700_000_000_000_000)),
            },
        ],
    }
}

fn sample_put_request() -> v1::PutRequest {
    v1::PutRequest {
        keyspace: Some(sample_keyspace()),
        key: Some(sample_tuple_key()),
        json: Bytes::from_static(br#"{"price_cents":29900,"status":"active"}"#),
        if_version: Some(v1::DocumentVersion {
            epoch: 1,
            position: 5,
        }),
        idempotency_key: "550e8400-e29b-41d4-a716-446655440000".to_owned(),
        ttl_seconds: Some(3600),
        return_previous: true,
        ..v1::PutRequest::default()
    }
}

fn sample_patch_request() -> v1::PatchRequest {
    v1::PatchRequest {
        keyspace: Some(sample_keyspace()),
        key: Some(sample_tuple_key()),
        ops: vec![
            v1::PatchOp {
                op: Some(v1::patch_op::Op::Set(v1::PatchSetOp {
                    path: "/price_cents".to_owned(),
                    json_value: Bytes::from_static(b"24900"),
                })),
            },
            v1::PatchOp {
                op: Some(v1::patch_op::Op::Increment(v1::PatchIncrementOp {
                    path: "/inventory/us_west".to_owned(),
                    delta: Some(v1::patch_increment_op::Delta::IntDelta(-2)),
                })),
            },
            v1::PatchOp {
                op: Some(v1::patch_op::Op::Move(v1::PatchMoveOp {
                    from_path: "/old_badge".to_owned(),
                    to_path: "/promo_badge".to_owned(),
                })),
            },
        ],
        precondition_cel: Some("doc.inventory.us_west >= 2".to_owned()),
        idempotency_key: "patch-1".to_owned(),
        return_document: true,
        ..v1::PatchRequest::default()
    }
}

#[test]
fn file_descriptor_set_contains_peer_and_client_services() {
    let fds = FileDescriptorSet::decode(FILE_DESCRIPTOR_SET).expect("decode FileDescriptorSet");
    let mut services: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for file in &fds.file {
        let pkg = file.package();
        for svc in &file.service {
            let fq = format!("{pkg}.{}", svc.name());
            let methods: Vec<String> = svc.method.iter().map(|m| m.name().to_owned()).collect();
            services.insert(fq, methods);
        }
    }

    assert_eq!(
        services.get("strata.peer.v1.PeerReplication"),
        Some(&vec![
            "Append".to_owned(),
            "AppendStream".to_owned(),
            "Probe".to_owned(),
            "ReadIndex".to_owned(),
            "FetchLog".to_owned(),
            "Heartbeat".to_owned(),
            "HeadChanged".to_owned(),
            "Follow".to_owned(),
        ])
    );

    // Every public enum in `strata.v1` MUST reserve discriminant 0 as `*_UNSPECIFIED` (specs/proto.md §1.2).
    let mut checked_enums = 0usize;
    for file in &fds.file {
        if file.package() != "strata.v1" {
            continue;
        }
        for en in &file.enum_type {
            let zero = en
                .value
                .iter()
                .find(|v| v.number() == 0)
                .unwrap_or_else(|| panic!("enum {} missing 0 discriminant", en.name()));
            assert!(
                zero.name().ends_with("_UNSPECIFIED"),
                "strata.v1 enum {} zero value {:?} must end with _UNSPECIFIED",
                en.name(),
                zero.name()
            );
            checked_enums += 1;
        }
    }
    assert!(
        checked_enums >= 8,
        "expected >= 8 strata.v1 enums verified, got {checked_enums}"
    );
    assert_eq!(
        services.get("strata.v1.StrataData"),
        Some(&vec![
            "Get".to_owned(),
            "Put".to_owned(),
            "Patch".to_owned(),
            "Delete".to_owned(),
            "Batch".to_owned(),
            "Scan".to_owned(),
            "Explain".to_owned(),
            "Snapshot".to_owned(),
        ])
    );
    assert_eq!(
        services.get("strata.v1.StrataFeed"),
        Some(&vec![
            "Subscribe".to_owned(),
            "Checkpoint".to_owned(),
            "GetCheckpoints".to_owned(),
        ])
    );
    assert_eq!(
        services.get("strata.v1.StrataAdmin"),
        Some(&vec![
            "GetRouting".to_owned(),
            "CreateKeyspace".to_owned(),
            "DescribeKeyspace".to_owned(),
            "ListKeyspaces".to_owned(),
            "ApplySchema".to_owned(),
            "GetIndexAdvice".to_owned(),
            "SplitPartition".to_owned(),
            "Health".to_owned(),
        ])
    );
}

#[test]
fn peer_log_point_entry_and_append_roundtrip_with_bounds() {
    let pt = LogPoint {
        position: LogPosition(42),
        epoch: Epoch(3),
    };
    assert_eq!(
        log_point_from_proto(Some(log_point_to_proto(pt)), "prev").expect("valid pt"),
        pt
    );
    assert_eq!(
        log_point_from_proto(Some(log_point_to_proto(LogPoint::default())), "prev")
            .expect("zero pt"),
        LogPoint::default()
    );
    assert!(matches!(
        log_point_from_proto(
            Some(peer_v1::LogPoint {
                position: 1,
                epoch: 0
            }),
            "prev"
        ),
        Err(ProtoError::InvalidField { field: "prev", .. })
    ));
    assert!(matches!(
        log_point_from_proto(None, "prev"),
        Err(ProtoError::MissingField { field: "prev" })
    ));

    let entry = LogEntry {
        position: LogPosition(43),
        epoch: Epoch(3),
        payload: Bytes::from_static(b"\x02hello"),
    };
    let wire = log_entry_to_proto(&entry).expect("to proto");
    assert_eq!(
        log_entry_from_proto(wire.clone()).expect("from proto"),
        entry
    );

    let req = peer_v1::AppendRequest {
        partition_id: "p0".to_owned(),
        epoch: 3,
        prev: Some(log_point_to_proto(pt)),
        entries: vec![wire],
        leader_commit: 42,
        catchup_target: Some(peer_v1::LogPoint {
            position: 50,
            epoch: 3,
        }),
    };
    validate_append_request(&req).expect("valid append");
    let encoded = encode_bounded(&req, "append_request", MAX_PEER_MESSAGE_BYTES).expect("encode");
    let decoded: peer_v1::AppendRequest =
        decode_bounded(&encoded, "append_request", MAX_PEER_MESSAGE_BYTES).expect("decode");
    assert_eq!(decoded, req);

    let mut bad = req.clone();
    bad.partition_id = "../escape".to_owned();
    assert!(matches!(
        validate_append_request(&bad),
        Err(ProtoError::InvalidField {
            field: "partition_id",
            ..
        })
    ));

    let mut gap = req;
    gap.entries[0].position = 99;
    assert!(matches!(
        validate_append_request(&gap),
        Err(ProtoError::InvalidField {
            field: "entries.position",
            ..
        })
    ));

    assert!(matches!(
        decode_bounded::<peer_v1::AppendRequest>(&encoded, "append_request", 4),
        Err(ProtoError::PayloadTooLarge { .. })
    ));
    let oversized = LogEntry {
        position: LogPosition(1),
        epoch: Epoch(1),
        payload: Bytes::from(vec![b'a'; MAX_LOG_ENTRY_PAYLOAD_BYTES + 1]),
    };
    assert!(matches!(
        log_entry_to_proto(&oversized),
        Err(ProtoError::PayloadTooLarge { .. })
    ));
}

#[test]
fn peer_probe_read_index_fetch_and_heartbeat_validation() {
    validate_probe_request(&peer_v1::ProbeRequest {
        partition_id: "p0".to_owned(),
        epoch: 2,
        entries_after: 0,
        max_entries: 128,
    })
    .expect("valid probe");
    assert!(matches!(
        validate_probe_request(&peer_v1::ProbeRequest {
            partition_id: "p0".to_owned(),
            epoch: 2,
            entries_after: 0,
            max_entries: u32::try_from(MAX_ENTRIES_PER_PEER_RPC + 1).expect("u32"),
        }),
        Err(ProtoError::CountOutOfBounds { .. })
    ));
    validate_probe_response(&peer_v1::ProbeResponse {
        result: Some(peer_v1::probe_response::Result::Ok(peer_v1::ProbeOk {
            promised_epoch: 2,
            last_point: Some(peer_v1::LogPoint {
                position: 1,
                epoch: 2,
            }),
            commit_index: 1,
            min_witness_point: Some(peer_v1::LogPoint {
                position: 0,
                epoch: 0,
            }),
            entries: vec![],
        })),
    })
    .expect("valid probe response");
    assert!(matches!(
        validate_append_response(&peer_v1::AppendResponse { result: None }),
        Err(ProtoError::MissingField { field: "result" })
    ));
    validate_read_index_request(&peer_v1::ReadIndexRequest {
        partition_id: "p0".to_owned(),
        epoch: 2,
        read_index: 10,
    })
    .expect("valid read_index");
    validate_read_index_response(&peer_v1::ReadIndexResponse {
        result: Some(peer_v1::read_index_response::Result::Confirmed(
            peer_v1::ReadIndexConfirmed { promised_epoch: 2 },
        )),
    })
    .expect("valid read_index response");
    validate_fetch_log_request(&peer_v1::FetchLogRequest {
        partition_id: "p0".to_owned(),
        min_epoch: 1,
        from_position: 1,
        max_entries: 64,
        mode: peer_v1::FetchMode::Committed as i32,
    })
    .expect("valid fetch_log");
    validate_heartbeat_request(&peer_v1::HeartbeatRequest {
        partition_id: "p0".to_owned(),
        epoch: 2,
        owner_node_id: "node-a".to_owned(),
        commit_point: Some(peer_v1::LogPoint {
            position: 10,
            epoch: 2,
        }),
        wall_clock_us: 1_700_000_000_000,
    })
    .expect("valid heartbeat");
}

#[test]
fn client_key_and_put_validators_enforce_bounds() {
    assert_eq!(
        normalize_namespace("").expect("default ns"),
        DEFAULT_NAMESPACE
    );
    validate_tuple_key(Some(&sample_tuple_key())).expect("valid tuple key");

    let nan_key = v1::TupleKey {
        components: vec![v1::KeyValue {
            value: Some(v1::key_value::Value::Float64Value(f64::NAN)),
        }],
    };
    assert!(matches!(
        validate_tuple_key(Some(&nan_key)),
        Err(ProtoError::InvalidField {
            field: "key_value.float64_value",
            ..
        })
    ));
    let bad_uuid = v1::TupleKey {
        components: vec![v1::KeyValue {
            value: Some(v1::key_value::Value::UuidValue(Bytes::from_static(
                b"short",
            ))),
        }],
    };
    assert!(matches!(
        validate_tuple_key(Some(&bad_uuid)),
        Err(ProtoError::InvalidField {
            field: "key_value.uuid_value",
            ..
        })
    ));

    let put = sample_put_request();
    validate_put_request(&put).expect("valid put");

    let mut conflicting_put = put.clone();
    conflicting_put.if_not_exists = true;
    assert!(matches!(
        validate_put_request(&conflicting_put),
        Err(ProtoError::InvalidField {
            field: "if_not_exists",
            ..
        })
    ));

    let mut invalid_utf8 = put.clone();
    invalid_utf8.json = Bytes::from_static(&[0xff, 0xfe]);
    assert!(matches!(
        validate_put_request(&invalid_utf8),
        Err(ProtoError::InvalidField { field: "json", .. })
    ));

    let mut huge_doc = put;
    huge_doc.json = Bytes::from(vec![b' '; MAX_DOCUMENT_BYTES + 1]);
    assert!(matches!(
        validate_put_request(&huge_doc),
        Err(ProtoError::PayloadTooLarge { field: "json", .. })
    ));
}

#[test]
fn client_patch_delete_batch_and_scan_validators() {
    validate_json_pointer("p", "").expect("root pointer");
    validate_json_pointer("p", "/inventory/us~1west/a~0b").expect("escaped pointer");
    assert!(validate_json_pointer("p", "inventory/us_west").is_err());
    assert!(validate_json_pointer("p", "/bad~2escape").is_err());
    assert!(validate_json_pointer("p", "/trailing~").is_err());

    let patch = sample_patch_request();
    validate_patch_request(&patch).expect("valid patch");

    let mut bad_inc = patch.clone();
    bad_inc.ops = vec![v1::PatchOp {
        op: Some(v1::patch_op::Op::Increment(v1::PatchIncrementOp {
            path: "/rating".to_owned(),
            delta: Some(v1::patch_increment_op::Delta::FloatDelta(f64::INFINITY)),
        })),
    }];
    assert!(matches!(
        validate_patch_request(&bad_inc),
        Err(ProtoError::InvalidField {
            field: "increment.float_delta",
            ..
        })
    ));

    let del = v1::DeleteRequest {
        keyspace: Some(sample_keyspace()),
        key: Some(sample_tuple_key()),
        ..v1::DeleteRequest::default()
    };
    validate_delete_request(&del).expect("valid delete");

    let put = sample_put_request();
    let batch = v1::BatchRequest {
        keyspace: Some(sample_keyspace()),
        ops: vec![
            v1::BatchOp {
                op: Some(v1::batch_op::Op::Put(put.clone())),
            },
            v1::BatchOp {
                op: Some(v1::batch_op::Op::Patch(patch)),
            },
            v1::BatchOp {
                op: Some(v1::batch_op::Op::Delete(del)),
            },
        ],
        idempotency_key: "batch-1".to_owned(),
        durability: 0,
    };
    validate_batch_request(&batch).expect("valid batch");

    let mut mismatched_batch = batch;
    let mut wrong_put = put;
    wrong_put.keyspace = Some(v1::KeyspaceRef {
        namespace: "storefront".to_owned(),
        keyspace: "orders".to_owned(),
    });
    mismatched_batch.ops[0].op = Some(v1::batch_op::Op::Put(wrong_put));
    assert!(matches!(
        validate_batch_request(&mismatched_batch),
        Err(ProtoError::InvalidField {
            field: "ops.keyspace",
            ..
        })
    ));

    let pattern = v1::KeyPattern {
        components: vec![
            v1::KeyComponentMatcher {
                matcher: Some(v1::key_component_matcher::Matcher::Exact(v1::KeyValue {
                    value: Some(v1::key_value::Value::StringValue("electronics".to_owned())),
                })),
            },
            v1::KeyComponentMatcher {
                matcher: Some(v1::key_component_matcher::Matcher::Any(true)),
            },
        ],
    };
    validate_key_pattern(Some(&pattern)).expect("valid pattern");
    let scan = v1::ScanRequest {
        keyspace: Some(sample_keyspace()),
        pattern: Some(pattern),
        filter_cel: Some("doc.price_cents < 35000".to_owned()),
        limit: 100,
        page_token: Bytes::new(),
        consistency: v1::ReadConsistency::Linearizable as i32,
        include_metrics: true,
        index_hint: Some("by_status".to_owned()),
        reverse: false,
    };
    validate_scan_request(&scan).expect("valid scan");
    let mut bad_scan = scan;
    bad_scan.limit = MAX_SCAN_LIMIT + 1;
    assert!(matches!(
        validate_scan_request(&bad_scan),
        Err(ProtoError::CountOutOfBounds { field: "limit", .. })
    ));
}

#[test]
fn client_feed_and_schema_validators() {
    let sub = v1::SubscribeRequest {
        keyspace: Some(sample_keyspace()),
        consumer_group: "search-indexer".to_owned(),
        partition_id: "p0".to_owned(),
        start_from: Some(v1::subscribe_request::StartFrom::Cursor(v1::FeedCursor {
            partition_id: "p0".to_owned(),
            epoch: 1,
            position: 10,
        })),
        max_batch_size: 100,
    };
    validate_subscribe_request(&sub).expect("valid subscribe");
    validate_checkpoint_request(&v1::CheckpointRequest {
        keyspace: Some(sample_keyspace()),
        consumer_group: "search-indexer".to_owned(),
        cursors: vec![v1::FeedCursor {
            partition_id: "p0".to_owned(),
            epoch: 1,
            position: 10,
        }],
    })
    .expect("valid checkpoint");

    let spec = v1::KeyspaceSpec {
        keyspace: Some(sample_keyspace()),
        tier_profile: v1::TierProfile::Full as i32,
        key_levels: vec![
            v1::KeyLevelSpec {
                name: "department".to_owned(),
                level_type: v1::KeyLevelType::String as i32,
            },
            v1::KeyLevelSpec {
                name: "sku".to_owned(),
                level_type: v1::KeyLevelType::String as i32,
            },
        ],
        group_depth: 1,
        feed_images: v1::FeedImageMode::NewAndOld as i32,
        indexes: vec![v1::IndexSpec {
            name: "by_sku".to_owned(),
            scope: v1::IndexScope::Global as i32,
            key_levels: vec![v1::IndexKeyLevelSpec {
                name: "sku".to_owned(),
                level_type: v1::KeyLevelType::String as i32,
                source_expr: "$key.sku".to_owned(),
            }],
            state: v1::IndexState::Active as i32,
        }],
        ..v1::KeyspaceSpec::default()
    };
    validate_keyspace_spec(&spec).expect("valid keyspace spec");
    validate_apply_schema_request(&v1::ApplySchemaRequest {
        namespace: "storefront".to_owned(),
        keyspaces: vec![spec.clone()],
        dry_run: true,
    })
    .expect("valid apply schema");

    let mut bad_schema = v1::ApplySchemaRequest {
        namespace: "other".to_owned(),
        keyspaces: vec![spec],
        dry_run: true,
    };
    assert!(matches!(
        validate_apply_schema_request(&bad_schema),
        Err(ProtoError::InvalidField {
            field: "keyspaces.keyspace.namespace",
            ..
        })
    ));
    bad_schema.namespace = "storefront".to_owned();
    bad_schema.keyspaces[0].group_depth = 5;
    assert!(matches!(
        validate_apply_schema_request(&bad_schema),
        Err(ProtoError::InvalidField {
            field: "group_depth",
            ..
        })
    ));
}

#[cfg(feature = "grpc")]
#[path = "grpc_contracts/grpc_loopback.rs"]
mod grpc_loopback;
