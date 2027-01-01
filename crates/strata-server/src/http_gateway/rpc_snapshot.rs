//! Connect / HTTP-JSON `StrataData/Snapshot` handler with multi-partition aggregation
//! and `Moved` redirect resolution when `partition_id` is omitted.

use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt;
use serde_json::{Value, json};
use strata_proto::v1;
use strata_proto::v1::strata_data_server::StrataData;
use tonic::Status;

use crate::grpc::ServerContext;
use crate::grpc::data_service::StrataDataService;

use super::codec::{
    decode_hex, doc_to_json, encode_hex, parse_ks_ref, request_with_auth, version_to_json,
};
use super::rpc_feed::{PartitionTarget, resolve_partition_targets};
use super::{HttpAuth, MAX_HTTP_RESPONSE_BYTES};

struct SnapshotAccum {
    documents: Vec<Value>,
    approx_bytes: usize,
    snapshot_position: Option<Value>,
    next_resume: String,
    remaining_batches: u64,
    done: bool,
}

pub(super) async fn handle_snapshot(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let ks = parse_ks_ref(body);
    let targets = resolve_partition_targets(
        ctx,
        auth,
        &ks,
        body.get("partition_id").and_then(Value::as_str),
    )
    .await?;
    let initial_resume = match body.get("resume_after").and_then(Value::as_str) {
        Some(hex) if !hex.is_empty() => Bytes::from(decode_hex(hex)?),
        _ => Bytes::new(),
    };
    let batch_size = body
        .get("batch_size")
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok())
        .unwrap_or(100);
    let max_batches = body
        .get("max_batches")
        .and_then(Value::as_u64)
        .unwrap_or(64)
        .clamp(1, 1024);

    let mut acc = SnapshotAccum {
        documents: Vec::new(),
        approx_bytes: 0,
        snapshot_position: None,
        next_resume: String::new(),
        remaining_batches: max_batches,
        done: true,
    };
    let mut pending_resume = initial_resume;

    for (idx, target) in targets.iter().enumerate() {
        if should_skip_partition(target, &pending_resume) {
            continue;
        }
        let resume = std::mem::take(&mut pending_resume);
        let more_partitions = idx + 1 < targets.len();
        snapshot_one_partition(
            &svc,
            auth,
            &ks,
            &target.partition_id,
            resume,
            batch_size,
            more_partitions,
            &mut acc,
        )
        .await?;
        if !acc.done {
            break;
        }
    }

    Ok(json!({
        "documents": acc.documents,
        "snapshot_position": acc.snapshot_position,
        "resume_after": (!acc.next_resume.is_empty()).then_some(acc.next_resume),
        "done": acc.done,
    }))
}

fn should_skip_partition(target: &PartitionTarget, resume_after: &Bytes) -> bool {
    if resume_after.is_empty() {
        return false;
    }
    target
        .max_key
        .as_ref()
        .is_some_and(|max| !max.is_empty() && resume_after.as_ref() >= max.as_ref())
}

#[allow(clippy::too_many_arguments)]
async fn snapshot_one_partition(
    svc: &StrataDataService,
    auth: HttpAuth<'_>,
    ks: &v1::KeyspaceRef,
    partition_id: &str,
    resume_after: Bytes,
    batch_size: u32,
    more_partitions: bool,
    acc: &mut SnapshotAccum,
) -> Result<(), Status> {
    let req = v1::SnapshotRequest {
        keyspace: Some(ks.clone()),
        partition_id: partition_id.to_owned(),
        resume_after,
        batch_size,
    };
    let mut stream = svc
        .snapshot(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    let mut part_done = true;
    while acc.remaining_batches > 0 {
        let Some(res) = stream.next().await else {
            break;
        };
        let batch = res?;
        acc.snapshot_position = batch.snapshot_position.map(version_to_json);
        let had_docs = !batch.documents.is_empty();
        if !append_snapshot_batch_bounded(acc, &batch.documents, &batch.resume_after) {
            part_done = false;
            break;
        }
        part_done = batch.done;
        if had_docs || !part_done {
            acc.remaining_batches = acc.remaining_batches.saturating_sub(1);
        }
        if part_done {
            break;
        }
    }
    if !part_done || (more_partitions && acc.remaining_batches == 0) {
        acc.done = false;
    }
    Ok(())
}

fn append_snapshot_batch_bounded(
    acc: &mut SnapshotAccum,
    docs: &[v1::Document],
    batch_resume_after: &[u8],
) -> bool {
    for d in docs {
        let est = d
            .json
            .len()
            .saturating_add(d.encoded_key.len() * 2)
            .saturating_add(128);
        if !acc.documents.is_empty()
            && acc.approx_bytes.saturating_add(est) > MAX_HTTP_RESPONSE_BYTES
        {
            return false;
        }
        acc.approx_bytes = acc.approx_bytes.saturating_add(est);
        if !d.encoded_key.is_empty() {
            acc.next_resume = encode_hex(&d.encoded_key);
        }
        acc.documents.push(doc_to_json(d));
    }
    if !batch_resume_after.is_empty() {
        acc.next_resume = encode_hex(batch_resume_after);
    }
    true
}
