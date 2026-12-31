//! High-level scale-out `ChangeFeedProcessor` with single-record poison isolation,
//! `DeadLetter` / `Handler` / `Stop` policies, and `replay_dead_letters`
//! (`specs/client-behavior.md` §6).

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_node::feed::{DEFAULT_HANDLER_MAX_ATTEMPTS, PoisonReason, deadletter_idempotency_key};

use crate::error::ClientError;

/// Policy controlling how a [`ChangeFeedProcessor`] handles a poison record after exhausting
/// retries (`Deserialization`/`UnknownOperation`: 1 attempt; `Handler`: `max_attempts`, default 5).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PoisonPolicy {
    /// Persist `PoisonChange` to `{keyspace}.deadletter.{consumer}` and checkpoint past it.
    #[default]
    DeadLetter,
    /// Invoke a user-supplied poison handler; checkpoint once it succeeds.
    Handler,
    /// Stop processing immediately and return [`ClientError::PoisonStop`].
    Stop,
}

/// Captured poison change-feed record persisted in `{keyspace}.deadletter.{consumer}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoisonChange {
    pub partition_id: String,
    pub position: u64,
    pub op_index: u32,
    pub source_key_hex: String,
    pub reason: String,
    pub error_message: String,
    pub attempts: u32,
    pub old_json: Option<String>,
    pub new_json: Option<String>,
    pub idempotency_key: String,
}

/// One change-feed event delivered to [`ChangeFeedProcessor::process_batch`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedBatchRecord {
    pub partition_id: String,
    pub position: u64,
    pub op_index: u32,
    pub source_key: Bytes,
    pub old_json: Option<Bytes>,
    pub new_json: Option<Bytes>,
    pub deserialization_error: Option<String>,
}

/// Summary of one [`ChangeFeedProcessor::process_batch`] execution.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProcessorBatchOutcome {
    pub processed: usize,
    pub dead_lettered: Vec<PoisonChange>,
    pub handled_poison: usize,
    pub last_checkpoint_position: Option<u64>,
}

type PoisonCallback = Box<dyn FnMut(&PoisonChange) -> Result<(), String> + Send>;

/// Client-side change-feed processor implementing single-record poison isolation and
/// dead-letter replay (`specs/client-behavior.md` §6.2).
pub struct ChangeFeedProcessor {
    pub consumer_group: String,
    pub policy: PoisonPolicy,
    pub max_handler_attempts: u32,
    dead_letters: Vec<PoisonChange>,
    poison_handler: Option<PoisonCallback>,
}

impl std::fmt::Debug for ChangeFeedProcessor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChangeFeedProcessor")
            .field("consumer_group", &self.consumer_group)
            .field("policy", &self.policy)
            .field("max_handler_attempts", &self.max_handler_attempts)
            .field("dead_letters", &self.dead_letters)
            .field("has_poison_handler", &self.poison_handler.is_some())
            .finish()
    }
}

impl ChangeFeedProcessor {
    /// Creates a processor with default `DeadLetter` policy and `max_handler_attempts = 5`.
    #[must_use]
    pub fn new(consumer_group: impl Into<String>) -> Self {
        Self {
            consumer_group: consumer_group.into(),
            policy: PoisonPolicy::DeadLetter,
            max_handler_attempts: DEFAULT_HANDLER_MAX_ATTEMPTS,
            dead_letters: Vec::new(),
            poison_handler: None,
        }
    }

    /// Configures the poison handling policy.
    #[must_use]
    pub const fn with_policy(mut self, policy: PoisonPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Registers the user-supplied poison handler invoked when `policy == PoisonPolicy::Handler`.
    #[must_use]
    pub fn with_poison_handler<H>(mut self, handler: H) -> Self
    where
        H: FnMut(&PoisonChange) -> Result<(), String> + Send + 'static,
    {
        self.poison_handler = Some(Box::new(handler));
        self
    }

    /// Configures maximum handler attempts before isolating a record as poison.
    #[must_use]
    pub fn with_max_handler_attempts(mut self, attempts: u32) -> Self {
        self.max_handler_attempts = attempts.max(1);
        self
    }

    /// Returns currently buffered/recorded dead letters (for inspection or replay).
    #[must_use]
    pub fn dead_letters(&self) -> &[PoisonChange] {
        &self.dead_letters
    }

    /// Processes a batch of records with single-record poison isolation:
    /// - Deserialization failures fail in 1 attempt without invoking `handler`.
    /// - Handler failures retry up to `max_handler_attempts` per record before applying `policy`.
    pub fn process_batch<F>(
        &mut self,
        batch: &[FeedBatchRecord],
        handler: F,
    ) -> Result<ProcessorBatchOutcome, ClientError>
    where
        F: FnMut(&FeedBatchRecord) -> Result<(), String>,
    {
        self.process_batch_detailed(batch, handler)
            .map_err(|(err, _)| err)
    }

    pub(crate) fn process_batch_detailed<F>(
        &mut self,
        batch: &[FeedBatchRecord],
        mut handler: F,
    ) -> Result<ProcessorBatchOutcome, (ClientError, usize)>
    where
        F: FnMut(&FeedBatchRecord) -> Result<(), String>,
    {
        let mut outcome = ProcessorBatchOutcome::default();
        for (idx, rec) in batch.iter().enumerate() {
            if let Some(err_msg) = &rec.deserialization_error {
                let attempts =
                    PoisonReason::Deserialization.max_attempts(self.max_handler_attempts);
                let poison = build_poison(rec, "deserialization", err_msg, attempts);
                if let Err(err) = self.handle_poison(poison, &mut outcome) {
                    return Err((err, idx));
                }
                outcome.last_checkpoint_position = Some(rec.position);
                continue;
            }
            let max_tries = PoisonReason::Handler.max_attempts(self.max_handler_attempts);
            let mut last_err = None;
            for _ in 0..max_tries {
                match handler(rec) {
                    Ok(()) => {
                        last_err = None;
                        break;
                    }
                    Err(e) => last_err = Some(e),
                }
            }
            if let Some(err_msg) = last_err {
                let poison = build_poison(rec, "handler", &err_msg, max_tries);
                if let Err(err) = self.handle_poison(poison, &mut outcome) {
                    return Err((err, idx));
                }
            } else {
                outcome.processed += 1;
            }
            outcome.last_checkpoint_position = Some(rec.position);
        }
        Ok(outcome)
    }

    /// Replays all stored dead-letter records in order, removing those that succeed and
    /// incrementing `attempts` on those that continue to fail (`specs/client-behavior.md` §6.2).
    pub fn replay_dead_letters<F>(&mut self, mut handler: F) -> (usize, usize)
    where
        F: FnMut(&PoisonChange) -> Result<(), String>,
    {
        let mut remaining = Vec::new();
        let mut succeeded = 0usize;
        let mut failed = 0usize;
        for mut item in std::mem::take(&mut self.dead_letters) {
            match handler(&item) {
                Ok(()) => succeeded += 1,
                Err(msg) => {
                    item.attempts = item.attempts.saturating_add(1);
                    item.error_message = msg;
                    remaining.push(item);
                    failed += 1;
                }
            }
        }
        self.dead_letters = remaining;
        (succeeded, failed)
    }

    fn handle_poison(
        &mut self,
        poison: PoisonChange,
        outcome: &mut ProcessorBatchOutcome,
    ) -> Result<(), ClientError> {
        match self.policy {
            PoisonPolicy::Stop => Err(ClientError::PoisonStop {
                reason: format!(
                    "poison record at {}:{} ({}): {}",
                    poison.partition_id, poison.position, poison.reason, poison.error_message
                ),
            }),
            PoisonPolicy::DeadLetter => {
                self.dead_letters.push(poison.clone());
                outcome.dead_lettered.push(poison);
                Ok(())
            }
            PoisonPolicy::Handler => {
                let Some(cb) = self.poison_handler.as_mut() else {
                    return Err(ClientError::PoisonStop {
                        reason: format!(
                            "PoisonPolicy::Handler configured without a poison handler at {}:{}",
                            poison.partition_id, poison.position
                        ),
                    });
                };
                cb(&poison).map_err(|err_msg| ClientError::PoisonStop {
                    reason: format!(
                        "poison handler failed at {}:{}: {err_msg}",
                        poison.partition_id, poison.position
                    ),
                })?;
                outcome.handled_poison += 1;
                Ok(())
            }
        }
    }
}

fn build_poison(
    rec: &FeedBatchRecord,
    reason: &str,
    error_message: &str,
    attempts: u32,
) -> PoisonChange {
    let mut source_key_hex = String::with_capacity(rec.source_key.len() * 2);
    for b in &rec.source_key {
        use std::fmt::Write;
        let _ = write!(&mut source_key_hex, "{b:02x}");
    }
    PoisonChange {
        partition_id: rec.partition_id.clone(),
        position: rec.position,
        op_index: rec.op_index,
        source_key_hex,
        reason: reason.to_owned(),
        error_message: error_message.to_owned(),
        attempts,
        old_json: rec
            .old_json
            .as_ref()
            .and_then(|b| std::str::from_utf8(b).ok().map(str::to_owned)),
        new_json: rec
            .new_json
            .as_ref()
            .and_then(|b| std::str::from_utf8(b).ok().map(str::to_owned)),
        idempotency_key: deadletter_idempotency_key(&rec.partition_id, rec.position, rec.op_index),
    }
}
