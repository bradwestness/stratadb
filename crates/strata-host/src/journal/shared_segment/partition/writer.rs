//! Dedicated node-wide writer and durable publication of partition state.

use std::collections::{BTreeMap, btree_map::Entry};
use std::num::NonZeroU64;
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLock};

use strata_substrate::{Epoch, LogError, LogPoint, LogReplayAnchor, ReplicaMeta};
use tokio::sync::watch;

use crate::journal::JournalConfig;
use crate::journal::codec::JournalOp;
use crate::journal::queue::{WriteQueue, WriteRequest};
use crate::journal::shared_format::ControlKind;

use super::super::{NodeJournal, SegmentRecord};
use super::Attachment;
use super::replay::recover;
use super::state::{
    AttachedPartition, PartitionTail, PublishedPartitions, StageError, control, poisoned,
};
use super::trim::TrimCommand;

pub(super) enum Command {
    Partition {
        attachment: Arc<Attachment>,
        operation: Operation,
    },
    Detach(u64),
    Trim(TrimCommand),
}

pub(super) enum Operation {
    Attach,
    Write(JournalOp),
    GuardedWrite(JournalOp, LogReplayAnchor, Epoch),
    SaveMeta(ReplicaMeta, Option<LogReplayAnchor>),
}

type Request = WriteRequest<Command>;

pub(super) struct PartitionWriter {
    pub(super) journal: NodeJournal,
    pub(super) published: Arc<RwLock<PublishedPartitions>>,
    rolls: watch::Sender<NonZeroU64>,
    last_published_sequence: NonZeroU64,
}

impl PartitionWriter {
    pub(super) fn new(
        journal: NodeJournal,
        published: Arc<RwLock<PublishedPartitions>>,
    ) -> Result<Self, LogError> {
        let last_published_sequence = journal.active_sequence()?;
        let (rolls, _) = watch::channel(last_published_sequence);
        Ok(Self {
            journal,
            published,
            rolls,
            last_published_sequence,
        })
    }

    pub(super) fn subscribe_rolls(&self) -> watch::Receiver<NonZeroU64> {
        self.rolls.subscribe()
    }

    fn publish_roll(&mut self) {
        if let Ok(sequence) = self.journal.active_sequence()
            && sequence > self.last_published_sequence
        {
            self.rolls.send_replace(sequence);
            self.last_published_sequence = sequence;
        }
    }

    pub(super) fn run(mut self, queue: &WriteQueue<Command>, config: &JournalConfig) {
        let _on_exit = WriterExit {
            queue,
            published: Arc::clone(&self.published),
        };
        while let Some(batch) = queue.next_batch(config) {
            self.process_batch(batch);
        }
    }

    fn process_batch(&mut self, batch: Vec<Request>) {
        let mut requests = batch.into_iter().peekable();
        while let Some(first) = requests.next() {
            if is_guarded_write(&first) {
                // Check against confirmed state after all preceding writes in the queue.
                self.write_group(vec![first]);
            } else if is_write(&first) {
                let mut group = vec![first];
                while let Some(next) = requests.next_if(is_write) {
                    group.push(next);
                }
                self.write_group(group);
            } else {
                self.process_control(first);
            }
        }
    }

    fn process_control(&mut self, request: Request) {
        let result = match request.op {
            Command::Trim(command) => {
                if request.reply.is_closed() {
                    return;
                }
                command(self);
                Ok(())
            }
            Command::Detach(id) => self.detach(id),
            Command::Partition {
                attachment,
                operation,
            } => match operation {
                Operation::Attach if request.reply.is_closed() => return,
                Operation::Attach => self.attach(attachment.partition_id).inspect(|()| {
                    attachment.attached.store(true, Ordering::Release);
                }),
                Operation::SaveMeta(metadata, anchor) => {
                    self.save_meta(attachment.partition_id, &metadata, anchor.as_ref())
                }
                Operation::Write(_) | Operation::GuardedWrite(..) => {
                    Err(LogError::Io("expected journal control operation".into()))
                }
            },
        };
        if let Err(error) = &result {
            self.publish_journal_fault(error);
        }
        let _ = request.reply.send(result);
    }

    fn attach(&mut self, partition_id: u64) -> Result<(), LogError> {
        {
            let mut published = self.published.write().map_err(|_| poisoned())?;
            published.check_healthy()?;
            if let Some(partition) = published.partitions.get_mut(&partition_id) {
                partition.attachments += 1;
                return Ok(());
            }
        }
        let state = recover(&mut self.journal, partition_id)?;
        self.published
            .write()
            .map_err(|_| poisoned())?
            .partitions
            .insert(partition_id, AttachedPartition::new(state));
        Ok(())
    }

    fn detach(&self, partition_id: u64) -> Result<(), LogError> {
        let mut published = self.published.write().map_err(|_| poisoned())?;
        if let Entry::Occupied(mut entry) = published.partitions.entry(partition_id) {
            entry.get_mut().attachments -= 1;
            if entry.get().attachments == 0 {
                entry.remove();
            }
        }
        Ok(())
    }

    fn write_group(&mut self, group: Vec<Request>) {
        let staged = match self.stage_group(&group) {
            Ok(staged) => staged,
            Err(error) => {
                fail_group(group, &error);
                return;
            }
        };
        let commit = self.commit_group(&group, &staged);
        for (request, outcome) in group.into_iter().zip(staged.outcomes) {
            let result = match (outcome, &commit) {
                (Err(StageError::Independent(error)), _)
                | (Err(StageError::TentativeSequence(error)), Ok(())) => Err(error),
                (_, Err(error)) => Err(copy_error(error)),
                (Ok(_), Ok(())) => Ok(()),
            };
            let _ = request.reply.send(result);
        }
    }

    fn commit_group(&mut self, group: &[Request], staged: &StagedGroup) -> Result<(), LogError> {
        let mut resets = staged
            .records
            .iter()
            .filter_map(|record| match record {
                SegmentRecord::Control(control) if control.kind == ControlKind::Reset => {
                    Some(control.partition_id)
                }
                _ => None,
            })
            .peekable();
        let resets_history = resets.peek().is_some();
        if resets_history {
            self.mark_replay_changes(resets)?;
        }
        let append = self.journal.append(&staged.records);
        if let Err(error) = &append {
            self.publish_journal_fault(error);
        }
        let result = append.and_then(|()| self.apply_group(group, &staged.outcomes));
        if resets_history {
            self.mark_replay_changes(std::iter::empty())?;
        }
        if result.is_ok() {
            self.publish_roll();
        }
        result
    }

    pub(super) fn mark_replay_changes(
        &self,
        slots: impl IntoIterator<Item = u64>,
    ) -> Result<(), LogError> {
        let mut published = self.published.write().map_err(|_| poisoned())?;
        published.changing_replay.clear();
        published.changing_replay.extend(slots);
        Ok(())
    }

    fn stage_group(&self, group: &[Request]) -> Result<StagedGroup, LogError> {
        let published = self.published.read().map_err(|_| poisoned())?;
        published.check_healthy()?;
        let mut tails = BTreeMap::new();
        let mut records = Vec::new();
        let outcomes = group
            .iter()
            .map(|request| stage_one(&published, &mut tails, &request.op, &mut records))
            .collect();
        Ok(StagedGroup { records, outcomes })
    }

    fn apply_group(
        &self,
        group: &[Request],
        outcomes: &[Result<bool, StageError>],
    ) -> Result<(), LogError> {
        let mut published = self.published.write().map_err(|_| poisoned())?;
        let result = apply_confirmed(&mut published, group, outcomes);
        if let Err(error) = &result {
            published.fault = Some(error.to_string());
        }
        result
    }

    fn save_meta(
        &mut self,
        partition_id: u64,
        metadata: &ReplicaMeta,
        anchor: Option<&LogReplayAnchor>,
    ) -> Result<(), LogError> {
        let initialize = {
            let published = self.published.read().map_err(|_| poisoned())?;
            published.check_healthy()?;
            if let Some(expected) = anchor {
                let partition = published
                    .partitions
                    .get(&partition_id)
                    .ok_or_else(|| super::state::missing_partition(partition_id))?;
                if partition.replay_anchor() != *expected {
                    return Err(LogError::ReplayAnchorChanged);
                }
            }
            let current = published.partition(partition_id)?.meta.as_ref();
            if ReplicaMeta::merge_monotonic(current, metadata).is_none() {
                return Ok(());
            }
            current.is_none()
        };
        if initialize {
            self.journal.verify_orphaned_history(partition_id)?;
        }
        self.published.write().map_err(|_| poisoned())?.writing_meta = Some(partition_id);
        let result = self
            .persist_meta(partition_id, metadata, initialize)
            .and_then(|durable| self.publish_meta(partition_id, durable));
        if let Err(error) = &result {
            self.fault(error);
        } else {
            self.publish_roll();
        }
        result
    }

    fn persist_meta(
        &mut self,
        partition_id: u64,
        metadata: &ReplicaMeta,
        initialize: bool,
    ) -> Result<ReplicaMeta, LogError> {
        if initialize {
            // A promise-less replica may have orphaned records from a prior
            // incarnation. A synced reset prevents the new promise reviving them.
            self.journal.append(&[control(
                ControlKind::Reset,
                partition_id,
                metadata.promised_epoch,
                LogPoint::default(),
            )])?;
        }
        self.journal.save_replica_meta(partition_id, metadata)?;
        self.journal
            .load_replica_meta(partition_id)?
            .ok_or_else(|| LogError::Corrupt("confirmed replica promise is missing".into()))
    }

    fn publish_meta(&self, partition_id: u64, durable: ReplicaMeta) -> Result<(), LogError> {
        let mut published = self.published.write().map_err(|_| poisoned())?;
        let partition = published.partition_mut(partition_id)?;
        partition.meta = Some(durable);
        published.writing_meta = None;
        Ok(())
    }

    pub(super) fn publish_journal_fault(&mut self, error: &LogError) {
        if self.journal.check_writable().is_err() {
            self.fault(error);
        }
    }

    pub(super) fn fault(&mut self, error: &LogError) {
        if let Ok(mut published) = self.published.write() {
            published.fault.get_or_insert_with(|| error.to_string());
            published.writing_meta = None;
        }
        self.journal.fault();
    }
}

struct StagedGroup {
    records: Vec<SegmentRecord>,
    outcomes: Vec<Result<bool, StageError>>,
}

fn apply_confirmed(
    published: &mut PublishedPartitions,
    group: &[Request],
    outcomes: &[Result<bool, StageError>],
) -> Result<(), LogError> {
    for (request, outcome) in group.iter().zip(outcomes) {
        if matches!(outcome, Ok(true)) {
            let (id, op) = write_operation(&request.op)?;
            let partition = published
                .partitions
                .get_mut(&id)
                .ok_or_else(|| super::state::missing_partition(id))?;
            partition.apply_confirmed(op)?;
        }
    }
    Ok(())
}

fn stage_one<'a>(
    published: &'a PublishedPartitions,
    tails: &mut BTreeMap<u64, PartitionTail<'a>>,
    command: &Command,
    records: &mut Vec<SegmentRecord>,
) -> Result<bool, StageError> {
    let (id, op) = write_operation(command)?;
    if let Command::Partition {
        operation: Operation::GuardedWrite(_, expected, epoch),
        ..
    } = command
    {
        let partition = published
            .partitions
            .get(&id)
            .ok_or_else(|| super::state::missing_partition(id))?;
        if !partition.matches_replay_authority(*epoch, expected) {
            return Err(LogError::ReplayAnchorChanged.into());
        }
    }
    if matches!(op, JournalOp::Append { truncate_after: None, entries } if entries.is_empty()) {
        // Replica resync drains earlier work even if its first promise did not persist.
        published.partition(id)?;
        return Ok(false);
    }
    let tail = match tails.entry(id) {
        Entry::Occupied(entry) => entry.into_mut(),
        Entry::Vacant(entry) => entry.insert(PartitionTail::new(published.partition(id)?)?),
    };
    tail.stage(id, op, records)
}

fn is_write(request: &Request) -> bool {
    matches!(
        request.op,
        Command::Partition {
            operation: Operation::Write(_),
            ..
        }
    )
}

fn is_guarded_write(request: &Request) -> bool {
    matches!(
        request.op,
        Command::Partition {
            operation: Operation::GuardedWrite(..),
            ..
        }
    )
}

fn write_operation(command: &Command) -> Result<(u64, &JournalOp), LogError> {
    let Command::Partition {
        attachment,
        operation: Operation::Write(op) | Operation::GuardedWrite(op, ..),
    } = command
    else {
        return Err(LogError::Io("expected node journal write operation".into()));
    };
    Ok((attachment.partition_id, op))
}

fn fail_group(group: Vec<Request>, error: &LogError) {
    for request in group {
        let _ = request.reply.send(Err(copy_error(error)));
    }
}

fn copy_error(error: &LogError) -> LogError {
    match error {
        LogError::ReplayAnchorChanged => LogError::ReplayAnchorChanged,
        LogError::Corrupt(reason) => LogError::Corrupt(reason.clone()),
        LogError::OutOfOrder { expected, actual } => LogError::OutOfOrder {
            expected: *expected,
            actual: *actual,
        },
        LogError::Io(reason) => LogError::Io(reason.clone()),
    }
}

struct WriterExit<'a> {
    queue: &'a WriteQueue<Command>,
    published: Arc<RwLock<PublishedPartitions>>,
}

impl Drop for WriterExit<'_> {
    fn drop(&mut self) {
        let reason = "node journal writer exited";
        if let Ok(mut published) = self.published.write() {
            published.fault.get_or_insert_with(|| reason.to_owned());
        }
        self.queue.close_and_drain(reason);
    }
}
