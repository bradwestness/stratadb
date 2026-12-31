//! Per-partition background `StrataFeed::Consume` bidirectional worker handling routing,
//! delivery-generation credit tracking (preventing double-crediting on reconnect),
//! `Ack`/`Nack`/`ExtendLease`, post-seal ack draining, and interruptible `Drain` shutdown.

use std::collections::BTreeSet;
use std::time::Duration;

use futures::stream;
use strata_proto::v1;
use strata_proto::v1::strata_feed_client::StrataFeedClient;
use tokio::sync::mpsc;

use crate::client::StrataClient;
use crate::client::retry::{PendingToken, authorized_req};
use crate::error::ClientError;
use crate::feed::change_event_from_proto;
use crate::types::KeyspaceRef;
use crate::wire::ks_to_proto;

use super::retry::{handle_status_retry, handle_transport_retry};
use super::{CompetingConsumerConfig, ConsumeMode, LeasedFeedEvent};

const OUTBOUND_CAPACITY: usize = 64;
const DRAIN_CLOSE_TIMEOUT: Duration = Duration::from_secs(2);

pub(super) enum PartitionCmd {
    Ack(Vec<u64>),
    Nack {
        delivery_id: u64,
        reason: String,
        terminal: bool,
    },
    ExtendLease(Vec<u64>),
    AddCredits(u32),
    Drain,
}

pub(super) enum WorkerEvent {
    Batch(Vec<LeasedFeedEvent>),
    Sealed {
        partition_id: String,
        child_partition_ids: Vec<String>,
    },
    Drained {
        partition_id: String,
    },
    Error {
        partition_id: String,
        error: ClientError,
    },
}

pub(super) struct ConsumeWorkerParams {
    pub(super) client: StrataClient,
    pub(super) ks: KeyspaceRef,
    pub(super) partition_id: String,
    pub(super) cfg: CompetingConsumerConfig,
    pub(super) cmd_rx: mpsc::Receiver<PartitionCmd>,
    pub(super) event_tx: mpsc::Sender<WorkerEvent>,
}

pub(super) struct WorkerState {
    pub(super) params: ConsumeWorkerParams,
    pub(super) endpoint: String,
    pub(super) last_token: Option<String>,
    pub(super) pending_fresh_token: PendingToken,
    pub(super) consecutive_unauth: u32,
    pub(super) consecutive_errors: u32,
    pub(super) immediate_redirects: u32,
    pub(super) draining: bool,
    active_deliveries: BTreeSet<u64>,
}

impl WorkerState {
    fn reset_progress(&mut self) {
        self.consecutive_unauth = 0;
        self.consecutive_errors = 0;
        self.immediate_redirects = 0;
    }
}

pub(super) async fn run_consume_worker(params: ConsumeWorkerParams) {
    let endpoint = params
        .client
        .resolve_partition_endpoint(&params.ks, &params.partition_id)
        .await;
    let mut state = WorkerState {
        params,
        endpoint,
        last_token: None,
        pending_fresh_token: PendingToken::Fetch,
        consecutive_unauth: 0,
        consecutive_errors: 0,
        immediate_redirects: 0,
        draining: false,
        active_deliveries: BTreeSet::new(),
    };
    let pid = state.params.partition_id.clone();
    match drive_worker(&mut state).await {
        Ok(()) => {
            if !state.params.event_tx.is_closed() {
                let _ = state
                    .params
                    .event_tx
                    .try_send(WorkerEvent::Drained { partition_id: pid });
            }
        }
        Err(error) => {
            let _ = state
                .params
                .event_tx
                .send(WorkerEvent::Error {
                    partition_id: pid,
                    error,
                })
                .await;
        }
    }
}

async fn drive_worker(state: &mut WorkerState) -> Result<(), ClientError> {
    loop {
        if state.draining || state.params.event_tx.is_closed() {
            return Ok(());
        }
        let Some((out_tx, mut inbound)) = open_consume_stream(state).await? else {
            continue;
        };
        if pump_stream(state, out_tx, &mut inbound).await? {
            return Ok(());
        }
    }
}

async fn open_consume_stream(
    state: &mut WorkerState,
) -> Result<
    Option<(
        mpsc::Sender<v1::ConsumeClientMsg>,
        tonic::Streaming<v1::ConsumeServerMsg>,
    )>,
    ClientError,
> {
    state.active_deliveries.clear();
    let token = match std::mem::take(&mut state.pending_fresh_token) {
        PendingToken::Refreshed(tok) => tok,
        PendingToken::Fetch => state.params.client.tokens.get_token(false).await?,
    };
    state.last_token.clone_from(&token);
    let chan = match state
        .params
        .client
        .channel_for_endpoint(&state.endpoint)
        .await
    {
        Ok(c) => c,
        Err(err) => {
            handle_transport_retry(state, err.to_string(), None).await?;
            return Ok(None);
        }
    };
    let (out_tx, out_rx) = mpsc::channel(OUTBOUND_CAPACITY);
    let init = build_init_msg(state);
    if out_tx.send(init).await.is_err() {
        return Ok(None);
    }
    let outbound = stream::unfold(out_rx, |mut rx| async move {
        rx.recv().await.map(|msg| (msg, rx))
    });
    let req = authorized_req(outbound, token.as_deref())?;
    let mut client = StrataFeedClient::new(chan);
    let timeout = state.params.client.config().attempt_timeout;
    let open_fut = tokio::time::timeout(timeout, client.consume(req));
    tokio::select! {
        biased;
        () = state.params.event_tx.closed() => {
            state.draining = true;
            Ok(None)
        }
        cmd = state.params.cmd_rx.recv() => {
            if matches!(cmd, None | Some(PartitionCmd::Drain)) {
                state.draining = true;
            }
            Ok(None)
        }
        res = open_fut => match res {
            Ok(Ok(resp)) => Ok(Some((out_tx, resp.into_inner()))),
            Ok(Err(status)) => {
                handle_status_retry(state, &status).await?;
                Ok(None)
            }
            Err(_) => {
                handle_transport_retry(state, "consume open timed out".to_owned(), None).await?;
                Ok(None)
            }
        }
    }
}

fn build_init_msg(state: &WorkerState) -> v1::ConsumeClientMsg {
    let mode = match state.params.cfg.mode {
        ConsumeMode::KeySticky => v1::ConsumeMode::KeySticky as i32,
        ConsumeMode::Unordered => v1::ConsumeMode::Unordered as i32,
    };
    v1::ConsumeClientMsg {
        msg: Some(v1::consume_client_msg::Msg::Init(v1::ConsumeInit {
            keyspace: Some(ks_to_proto(&state.params.ks)),
            consumer_group: state.params.cfg.consumer_group.clone(),
            partition_id: state.params.partition_id.clone(),
            worker_id: state.params.cfg.worker_id.clone(),
            mode,
            initial_credits: state.params.cfg.max_in_flight.max(1),
            visibility_timeout_ms: state.params.cfg.visibility_timeout_ms,
            max_delivery_attempts: state.params.cfg.max_delivery_attempts,
        })),
    }
}

async fn pump_stream(
    state: &mut WorkerState,
    out_tx: mpsc::Sender<v1::ConsumeClientMsg>,
    inbound: &mut tonic::Streaming<v1::ConsumeServerMsg>,
) -> Result<bool, ClientError> {
    let mut out_tx = Some(out_tx);
    let mut sealed = false;
    loop {
        tokio::select! {
            biased;
            cmd = state.params.cmd_rx.recv(), if !state.draining => {
                let Some(cmd) = cmd else {
                    state.draining = true;
                    finish_drain(&mut out_tx, inbound).await;
                    return Ok(true);
                };
                if let Some(tx) = out_tx.as_ref()
                    && handle_cmd(state, tx, cmd).await
                {
                    finish_drain(&mut out_tx, inbound).await;
                    return Ok(true);
                }
            }
            next_msg = inbound.message(), if !sealed => {
                match next_msg {
                    Ok(Some(msg)) => {
                        state.reset_progress();
                        state.params.client.record_endpoint_success(&state.endpoint).await;
                        if handle_server_msg(state, msg).await {
                            // Keep serving pending Ack/Nack cmds until caller pops Sealed.
                            sealed = true;
                        }
                    }
                    Ok(None) => {
                        if state.draining {
                            return Ok(true);
                        }
                        handle_transport_retry(
                            state,
                            "consume stream closed by server".to_owned(),
                            None,
                        )
                        .await?;
                        return Ok(false);
                    }
                    Err(status) => {
                        if state.draining {
                            return Ok(true);
                        }
                        handle_status_retry(state, &status).await?;
                        return Ok(false);
                    }
                }
            }
        }
    }
}

async fn finish_drain(
    out_tx: &mut Option<mpsc::Sender<v1::ConsumeClientMsg>>,
    inbound: &mut tonic::Streaming<v1::ConsumeServerMsg>,
) {
    if let Some(tx) = out_tx.take() {
        let _ = tx
            .send(v1::ConsumeClientMsg {
                msg: Some(v1::consume_client_msg::Msg::Drain(v1::ConsumeDrain {})),
            })
            .await;
    }
    let _ = tokio::time::timeout(DRAIN_CLOSE_TIMEOUT, async {
        while matches!(inbound.message().await, Ok(Some(_))) {}
    })
    .await;
}

async fn handle_cmd(
    state: &mut WorkerState,
    out_tx: &mpsc::Sender<v1::ConsumeClientMsg>,
    cmd: PartitionCmd,
) -> bool {
    match cmd {
        PartitionCmd::Ack(ids) => {
            let live_ids: Vec<u64> = ids
                .into_iter()
                .filter(|id| state.active_deliveries.remove(id))
                .collect();
            let n = u32::try_from(live_ids.len()).unwrap_or(u32::MAX);
            if n > 0 {
                let _ = out_tx
                    .send(v1::ConsumeClientMsg {
                        msg: Some(v1::consume_client_msg::Msg::Ack(v1::ConsumeAck {
                            delivery_ids: live_ids,
                        })),
                    })
                    .await;
                let _ = out_tx
                    .send(v1::ConsumeClientMsg {
                        msg: Some(v1::consume_client_msg::Msg::PullCredits(
                            v1::ConsumePullCredits { max_records: n },
                        )),
                    })
                    .await;
            }
            false
        }
        PartitionCmd::Nack {
            delivery_id,
            reason,
            terminal,
        } => {
            if state.active_deliveries.remove(&delivery_id) {
                let _ = out_tx
                    .send(v1::ConsumeClientMsg {
                        msg: Some(v1::consume_client_msg::Msg::Nack(v1::ConsumeNack {
                            delivery_id,
                            reason,
                            terminal,
                        })),
                    })
                    .await;
                let _ = out_tx
                    .send(v1::ConsumeClientMsg {
                        msg: Some(v1::consume_client_msg::Msg::PullCredits(
                            v1::ConsumePullCredits { max_records: 1 },
                        )),
                    })
                    .await;
            }
            false
        }
        PartitionCmd::ExtendLease(ids) => {
            let live_ids: Vec<u64> = ids
                .into_iter()
                .filter(|id| state.active_deliveries.contains(id))
                .collect();
            if !live_ids.is_empty() {
                let _ = out_tx
                    .send(v1::ConsumeClientMsg {
                        msg: Some(v1::consume_client_msg::Msg::ExtendLease(
                            v1::ConsumeExtendLease {
                                delivery_ids: live_ids,
                            },
                        )),
                    })
                    .await;
            }
            false
        }
        PartitionCmd::AddCredits(max_records) => {
            let _ = out_tx
                .send(v1::ConsumeClientMsg {
                    msg: Some(v1::consume_client_msg::Msg::PullCredits(
                        v1::ConsumePullCredits { max_records },
                    )),
                })
                .await;
            false
        }
        PartitionCmd::Drain => {
            state.draining = true;
            true
        }
    }
}

async fn handle_server_msg(state: &mut WorkerState, msg: v1::ConsumeServerMsg) -> bool {
    match msg.msg {
        Some(v1::consume_server_msg::Msg::Batch(batch)) => {
            let events: Vec<LeasedFeedEvent> = batch
                .records
                .into_iter()
                .filter_map(|rec| {
                    let ch = rec.change?;
                    state.active_deliveries.insert(rec.delivery_id);
                    let change = change_event_from_proto(ch, rec.op_index);
                    Some(LeasedFeedEvent {
                        partition_id: state.params.partition_id.clone(),
                        delivery_id: rec.delivery_id,
                        op_index: rec.op_index,
                        attempt: rec.attempt,
                        lease_expires_at_ms: rec.lease_expires_at_ms,
                        change,
                    })
                })
                .collect();
            if !events.is_empty() {
                let _ = state.params.event_tx.send(WorkerEvent::Batch(events)).await;
            }
            false
        }
        Some(v1::consume_server_msg::Msg::Sealed(sealed)) => {
            let pid = if sealed.partition_id.is_empty() {
                state.params.partition_id.clone()
            } else {
                sealed.partition_id
            };
            let _ = state
                .params
                .event_tx
                .send(WorkerEvent::Sealed {
                    partition_id: pid,
                    child_partition_ids: sealed.child_partition_ids,
                })
                .await;
            true
        }
        Some(v1::consume_server_msg::Msg::Heartbeat(_)) | None => false,
    }
}
