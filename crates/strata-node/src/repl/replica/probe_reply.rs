//! Answers epoch recovery probes from the replica’s durable state.

use strata_substrate::{LogDevice, LogPosition};

use super::super::replica_log::{ensure_promised_epoch, resync_from_log_inner};
use super::super::rpc::{
    MAX_ENTRIES_PER_RPC, MAX_RPC_ENTRIES_WIRE_BYTES, ProbeLog, ProbeRequest, ProbeResponse,
};
use super::{ReplError, ReplicaState};

impl ReplicaState {
    /// Processes an incoming [`ProbeRequest`] during epoch recovery (`A1`, `A4`).
    pub async fn handle_probe<L: LogDevice>(
        &self,
        log: &L,
        req: &ProbeRequest,
    ) -> Result<ProbeResponse, ReplError> {
        if req.epoch.0 == 0 {
            return Err(ReplError::InvalidRequest(
                "probe epoch must be >= 1".to_owned(),
            ));
        }
        self.check_partition_id(&req.partition_id)?;
        let mut guard = self.inner.lock().await;
        resync_from_log_inner(log, &mut guard).await?;
        if let Err(promised_epoch) = ensure_promised_epoch(log, &mut guard, req.epoch).await? {
            return Ok(ProbeResponse::Fenced { promised_epoch });
        }

        let max = req.max_entries.min(MAX_ENTRIES_PER_RPC);
        let entries = match req.entries_after.0.checked_add(1) {
            Some(start) => guard.collect_bounded_range(
                LogPosition(start),
                None,
                max,
                MAX_RPC_ENTRIES_WIRE_BYTES,
            )?,
            None => Vec::new(),
        };

        let log = ProbeLog {
            promised_epoch: guard.promised_epoch(),
            last_point: guard.last_point(),
            commit_index: guard.commit_index,
            min_witness_point: guard.min_witness_point,
            entries,
        };
        let replay_base = guard.replay_point();
        Ok(if replay_base.position.0 == 0 {
            ProbeResponse::Ok(log)
        } else {
            ProbeResponse::WithReplayBase { replay_base, log }
        })
    }
}
