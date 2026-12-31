//! `PeerReplication::FetchLog` streaming helper supporting both `COMMITTED` and `ALL` modes.

use strata_node::repl::MAX_RPC_ENTRIES_WIRE_BYTES;
use strata_proto::peer::v1;
use strata_proto::peer_codec::{log_entry_to_proto, validate_fetch_log_chunk};
use strata_substrate::{Epoch, LogPosition};
use tokio::sync::{mpsc, watch};
use tonic::Status;

use crate::grpc::partitions::PeerReplicaHandle;
use crate::grpc::{TrackedRpcContext, map_repl_error};

use super::send_or_shutdown;

pub(super) fn build_fetch_chunk(
    slice: &strata_node::repl::CommittedLogSlice,
) -> Result<v1::FetchLogChunk, Status> {
    let entries = slice
        .entries
        .iter()
        .map(log_entry_to_proto)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| Status::internal(format!("encode fetch_log entry: {e}")))?;
    let chunk = v1::FetchLogChunk {
        epoch: slice.promised_epoch.0,
        commit_index: slice.commit_index.0,
        entries,
        reached_tip: slice.reached_tip,
    };
    validate_fetch_log_chunk(&chunk)
        .map_err(|e| Status::internal(format!("invalid fetch_log chunk: {e}")))?;
    Ok(chunk)
}

pub(super) async fn read_fetch_slice(
    handle: &PeerReplicaHandle,
    partition_id: &str,
    min_epoch: Epoch,
    from_position: LogPosition,
    max_entries: usize,
    fetch_all: bool,
) -> Result<strata_node::repl::CommittedLogSlice, Status> {
    let res = if fetch_all {
        handle
            .replica()
            .read_all_slice(
                handle.log(),
                partition_id,
                min_epoch,
                from_position,
                max_entries,
                MAX_RPC_ENTRIES_WIRE_BYTES,
            )
            .await
    } else {
        handle
            .replica()
            .read_committed_slice(
                handle.log(),
                partition_id,
                min_epoch,
                from_position,
                max_entries,
                MAX_RPC_ENTRIES_WIRE_BYTES,
            )
            .await
    };
    res.map_err(|e| map_repl_error(&e))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn stream_remaining_fetch_chunks(
    _tracked: TrackedRpcContext,
    handle: PeerReplicaHandle,
    req: v1::FetchLogRequest,
    fetch_all: bool,
    first_chunk: v1::FetchLogChunk,
    max_total: usize,
    tx: mpsc::Sender<Result<v1::FetchLogChunk, Status>>,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    let expected_epoch = first_chunk.epoch;
    let mut sent_count = first_chunk.entries.len();
    let mut next_pos = first_chunk
        .entries
        .last()
        .map_or(req.from_position, |e| e.position.saturating_add(1));
    let mut done = first_chunk.reached_tip || sent_count >= max_total;
    if !send_or_shutdown(&tx, shutdown_rx, Ok(first_chunk)).await || done {
        return;
    }

    while !done {
        if tx.is_closed() {
            return;
        }
        if *shutdown_rx.borrow() {
            let _ = tx.try_send(Err(Status::unavailable("server shutting down")));
            return;
        }
        let remaining = max_total.saturating_sub(sent_count);
        if remaining == 0 {
            break;
        }
        let chunk = match next_fetch_chunk(
            &handle,
            &req,
            fetch_all,
            expected_epoch,
            next_pos,
            remaining,
        )
        .await
        {
            Ok(c) => c,
            Err(status) => {
                let _ = send_or_shutdown(&tx, shutdown_rx, Err(status)).await;
                return;
            }
        };
        sent_count = sent_count.saturating_add(chunk.entries.len());
        if let Some(last) = chunk.entries.last() {
            next_pos = last.position.saturating_add(1);
        }
        done = chunk.reached_tip || sent_count >= max_total || chunk.entries.is_empty();
        if !send_or_shutdown(&tx, shutdown_rx, Ok(chunk)).await {
            return;
        }
    }
}

async fn next_fetch_chunk(
    handle: &PeerReplicaHandle,
    req: &v1::FetchLogRequest,
    fetch_all: bool,
    expected_epoch: u64,
    next_pos: u64,
    remaining: usize,
) -> Result<v1::FetchLogChunk, Status> {
    let slice = read_fetch_slice(
        handle,
        &req.partition_id,
        Epoch(req.min_epoch),
        LogPosition(next_pos),
        remaining,
        fetch_all,
    )
    .await?;
    if fetch_all && slice.promised_epoch.0 != expected_epoch {
        return Err(Status::aborted(
            "replica epoch changed during FetchLog(ALL)",
        ));
    }
    build_fetch_chunk(&slice)
}
