use prost::Message;
use strata_proto::v1::{DocumentVersion, Durability, PutRequest, PutResponse};

// Wire fields sufficient to model a pre-durability owner handling a Put.
#[derive(Clone, PartialEq, Message)]
struct LegacyPutRequest {
    #[prost(string, tag = "6")]
    idempotency_key: String,
}

#[derive(Clone, PartialEq, Message)]
struct LegacyPutResponse {
    #[prost(message, optional, tag = "1")]
    version: Option<DocumentVersion>,
    #[prost(bool, tag = "3")]
    deduplicated: bool,
}

#[test]
fn legacy_mutation_success_cannot_confirm_archive_durability() {
    let request = PutRequest {
        idempotency_key: "archive-test".into(),
        durability: Durability::Archived as i32,
        ..PutRequest::default()
    };
    let legacy = LegacyPutRequest::decode(request.encode_to_vec().as_slice()).unwrap();
    assert_eq!(legacy.idempotency_key, request.idempotency_key);

    let legacy_success = LegacyPutResponse {
        version: Some(DocumentVersion {
            epoch: 7,
            position: 19,
        }),
        deduplicated: true,
    };
    let upgraded = PutResponse::decode(legacy_success.encode_to_vec().as_slice()).unwrap();
    assert_eq!(upgraded.version, legacy_success.version);
    assert!(upgraded.deduplicated);
    assert_eq!(upgraded.achieved_durability(), Durability::Unspecified);
}
