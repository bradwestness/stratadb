//! Partition head records (`partitions/{pid}/head`) with monotonic epochs,
//! bounded owner history, and conditional CAS updates (`OS1`/`OS2`/`OS3`/`OS10`).

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_substrate::{Epoch, ObjectPath, ObjectStore, PutMode, StoreError, VersionToken};

use super::error::{
    CoordError, MAX_COORD_JSON_BYTES, coord_read_range, parse_coord_path, validate_segment_id,
};

/// Maximum number of `(epoch -> owner)` entries retained in [`PartitionHead::owner_history`].
pub const MAX_OWNER_HISTORY: usize = 64;

/// Maximum number of active replicas permitted in [`PartitionHead::replicas`].
pub const MAX_REPLICAS: usize = 64;

/// Maximum number of learners permitted in [`PartitionHead::learners`].
pub const MAX_LEARNERS: usize = 64;

/// Object-store path for a partition's authoritative head record (`partitions/{pid}/head`).
pub fn head_path(partition_id: &str) -> Result<ObjectPath, CoordError> {
    validate_segment_id(partition_id)?;
    parse_coord_path(format!("partitions/{partition_id}/head"))
}

/// Object-store path for a create-only archive takeover fence (`A6`).
pub fn archive_fence_path(
    partition_id: &str,
    survivor_node: &str,
    next_seq: u64,
) -> Result<ObjectPath, CoordError> {
    validate_segment_id(partition_id)?;
    validate_segment_id(survivor_node)?;
    parse_coord_path(format!(
        "partitions/{partition_id}/fences/{survivor_node}-{next_seq:020}"
    ))
}

/// Reference to a create-only archive takeover fence placed before activating a takeover epoch (`A6`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveFenceRef {
    pub survivor_node: String,
    pub next_seq: u64,
}

/// Authoritative partition state stored as JSON at `partitions/{pid}/head`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionHead {
    pub partition_id: String,
    pub epoch: Epoch,
    /// Strictly monotonic per-CAS write revision so bytes always change (`OS3`).
    pub revision: u64,
    /// Deterministic write nonce used to resolve `StoreError::Indeterminate` CAS outcomes.
    pub write_nonce: u64,
    pub owner: String,
    pub replicas: BTreeSet<String>,
    pub learners: BTreeSet<String>,
    pub degraded: bool,
    pub activated: bool,
    /// Bounded map of recent `epoch -> owner` assignments for archive/restore verification.
    pub owner_history: BTreeMap<u64, String>,
    /// Present when this epoch was established via archive takeover (`A6`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_fence: Option<ArchiveFenceRef>,
}

impl PartitionHead {
    /// Constructs an initial Epoch-1 head record before barrier activation.
    pub fn initial(
        partition_id: impl Into<String>,
        owner: impl Into<String>,
        replicas: BTreeSet<String>,
        write_nonce: u64,
    ) -> Result<Self, CoordError> {
        let partition_id = partition_id.into();
        let owner = owner.into();
        let degraded = replicas.len() == 1;
        let mut owner_history = BTreeMap::new();
        owner_history.insert(1, owner.clone());
        let head = Self {
            partition_id,
            epoch: Epoch(1),
            revision: 1,
            write_nonce,
            owner,
            replicas,
            learners: BTreeSet::new(),
            degraded,
            activated: false,
            owner_history,
            archive_fence: None,
        };
        head.validate()?;
        Ok(head)
    }

    /// Validates all structural and protocol invariants of this head record.
    pub fn validate(&self) -> Result<(), CoordError> {
        validate_segment_id(&self.partition_id)?;
        validate_segment_id(&self.owner)?;
        if self.epoch.0 == 0 {
            return Err(CoordError::Codec("head epoch must be >= 1".to_owned()));
        }
        if self.revision == 0 {
            return Err(CoordError::Codec("head revision must be >= 1".to_owned()));
        }
        if self.replicas.is_empty() {
            return Err(CoordError::Codec(
                "head replicas must not be empty".to_owned(),
            ));
        }
        if self.replicas.len() > MAX_REPLICAS {
            return Err(CoordError::Codec(format!(
                "head replicas exceeds bound {MAX_REPLICAS}"
            )));
        }
        if self.learners.len() > MAX_LEARNERS {
            return Err(CoordError::Codec(format!(
                "head learners exceeds bound {MAX_LEARNERS}"
            )));
        }
        if !self.replicas.contains(&self.owner) {
            return Err(CoordError::Codec(
                "head owner must be a member of replicas".to_owned(),
            ));
        }
        for replica in &self.replicas {
            validate_segment_id(replica)?;
        }
        for learner in &self.learners {
            validate_segment_id(learner)?;
            if self.replicas.contains(learner) {
                return Err(CoordError::Codec(format!(
                    "node {learner:?} cannot be both replica and learner"
                )));
            }
        }
        if self.degraded != (self.replicas.len() == 1) {
            return Err(CoordError::Codec(
                "head degraded flag must be true iff replicas.len() == 1".to_owned(),
            ));
        }
        if self.owner_history.len() > MAX_OWNER_HISTORY {
            return Err(CoordError::Codec(format!(
                "owner_history exceeds bound {MAX_OWNER_HISTORY}"
            )));
        }
        for (&ep, hist_owner) in &self.owner_history {
            if ep == 0 || ep > self.epoch.0 {
                return Err(CoordError::Codec(format!(
                    "owner_history epoch {ep} out of valid range 1..={}",
                    self.epoch.0
                )));
            }
            validate_segment_id(hist_owner)?;
        }
        if self.owner_history.get(&self.epoch.0) != Some(&self.owner) {
            return Err(CoordError::Codec(
                "owner_history must record current epoch owner".to_owned(),
            ));
        }
        if let Some(fence) = &self.archive_fence {
            validate_segment_id(&fence.survivor_node)?;
        }
        Ok(())
    }

    /// Returns a transition marking the current epoch activated after barrier commit (`A4`).
    pub fn next_activate(&self, write_nonce: u64) -> Result<Self, CoordError> {
        if self.activated {
            return Err(CoordError::InvalidTransition(format!(
                "epoch {} is already activated",
                self.epoch.0
            )));
        }
        let mut next = self.clone();
        next.revision = next_revision(self.revision)?;
        next.write_nonce = write_nonce;
        next.activated = true;
        next.validate()?;
        Ok(next)
    }

    /// Returns a transition shrinking the partition to degraded RF 1 at `epoch + 1`.
    pub fn next_shrink_degraded(
        &self,
        survivor: impl Into<String>,
        write_nonce: u64,
    ) -> Result<Self, CoordError> {
        let survivor = survivor.into();
        if !self.replicas.contains(&survivor) {
            return Err(CoordError::InvalidTransition(format!(
                "shrink survivor {survivor:?} is not an active replica"
            )));
        }
        let next_epoch = next_epoch(self.epoch)?;
        let mut next = self.clone();
        next.epoch = next_epoch;
        next.revision = next_revision(self.revision)?;
        next.write_nonce = write_nonce;
        next.owner.clone_from(&survivor);
        next.replicas = BTreeSet::from([survivor]);
        next.learners.clear();
        next.degraded = true;
        next.activated = false;
        next.archive_fence = None;
        record_owner_history(&mut next.owner_history, next_epoch, &next.owner);
        next.validate()?;
        Ok(next)
    }

    /// Returns a takeover transition claiming `epoch + 1` as degraded RF 1 for `new_owner`.
    ///
    /// Enforces `A6`: taking over a degraded RF-1 partition requires an [`ArchiveFenceRef`]
    /// targeting the current `owner`, and any provided fence must target `self.owner`.
    pub fn next_takeover(
        &self,
        new_owner: impl Into<String>,
        write_nonce: u64,
        archive_fence: Option<ArchiveFenceRef>,
    ) -> Result<Self, CoordError> {
        let new_owner = new_owner.into();
        validate_segment_id(&new_owner)?;
        validate_takeover_fence(self, archive_fence.as_ref())?;
        let next_epoch = next_epoch(self.epoch)?;
        let mut next = self.clone();
        next.epoch = next_epoch;
        next.revision = next_revision(self.revision)?;
        next.write_nonce = write_nonce;
        next.owner.clone_from(&new_owner);
        next.replicas = BTreeSet::from([new_owner]);
        next.learners.clear();
        next.degraded = true;
        next.activated = false;
        next.archive_fence = archive_fence;
        record_owner_history(&mut next.owner_history, next_epoch, &next.owner);
        next.validate()?;
        Ok(next)
    }

    /// Returns a same-epoch transition registering `learner` for catch-up before promotion.
    pub fn next_add_learner(
        &self,
        learner: impl Into<String>,
        write_nonce: u64,
    ) -> Result<Self, CoordError> {
        let learner = learner.into();
        validate_segment_id(&learner)?;
        if self.replicas.contains(&learner) {
            return Err(CoordError::InvalidTransition(format!(
                "node {learner:?} is already an active replica"
            )));
        }
        if self.learners.contains(&learner) {
            return Err(CoordError::InvalidTransition(format!(
                "node {learner:?} is already a registered learner"
            )));
        }
        let mut next = self.clone();
        next.revision = next_revision(self.revision)?;
        next.write_nonce = write_nonce;
        next.learners.insert(learner);
        next.validate()?;
        Ok(next)
    }

    /// Returns a promotion regrow transition moving `learner` into `replicas` at `epoch + 1`.
    pub fn next_promote_regrow(&self, learner: &str, write_nonce: u64) -> Result<Self, CoordError> {
        if !self.learners.contains(learner) {
            return Err(CoordError::InvalidTransition(format!(
                "cannot promote {learner:?}: not in learners"
            )));
        }
        let next_epoch = next_epoch(self.epoch)?;
        let mut next = self.clone();
        next.epoch = next_epoch;
        next.revision = next_revision(self.revision)?;
        next.write_nonce = write_nonce;
        next.learners.remove(learner);
        next.replicas.insert(learner.to_owned());
        next.degraded = next.replicas.len() < 2;
        next.activated = false;
        next.archive_fence = None;
        record_owner_history(&mut next.owner_history, next_epoch, &next.owner);
        next.validate()?;
        Ok(next)
    }

    /// Serializes this head record to JSON bytes after validating invariants and size bounds.
    pub fn to_json_bytes(&self) -> Result<Bytes, CoordError> {
        self.validate()?;
        let bytes = serde_json::to_vec(self)
            .map_err(|e| CoordError::Codec(format!("encode partition head: {e}")))?;
        if bytes.len() > MAX_COORD_JSON_BYTES {
            return Err(CoordError::Codec(format!(
                "partition head exceeds {MAX_COORD_JSON_BYTES} bytes"
            )));
        }
        Ok(Bytes::from(bytes))
    }

    /// Decodes and validates a JSON head record with bounded payload size.
    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self, CoordError> {
        if bytes.len() > MAX_COORD_JSON_BYTES {
            return Err(CoordError::Codec(format!(
                "partition head exceeds {MAX_COORD_JSON_BYTES} bytes"
            )));
        }
        let head: Self = serde_json::from_slice(bytes)
            .map_err(|e| CoordError::Codec(format!("decode partition head: {e}")))?;
        head.validate()?;
        Ok(head)
    }
}

/// Enforces `A6` archive-fence requirements for taking over `head`.
pub(crate) fn validate_takeover_fence(
    head: &PartitionHead,
    archive_fence: Option<&ArchiveFenceRef>,
) -> Result<(), CoordError> {
    if head.degraded && archive_fence.is_none() {
        return Err(CoordError::InvalidTransition(format!(
            "taking over degraded RF-1 partition {:?} requires an A6 archive fence for owner {:?}",
            head.partition_id, head.owner
        )));
    }
    if let Some(fence) = archive_fence {
        validate_segment_id(&fence.survivor_node)?;
        if fence.survivor_node != head.owner {
            return Err(CoordError::InvalidTransition(format!(
                "archive fence survivor_node {:?} does not match current owner {:?}",
                fence.survivor_node, head.owner
            )));
        }
    }
    Ok(())
}

fn next_epoch(cur: Epoch) -> Result<Epoch, CoordError> {
    cur.0
        .checked_add(1)
        .map(Epoch)
        .ok_or_else(|| CoordError::InvalidTransition("epoch overflow".to_owned()))
}

fn next_revision(cur: u64) -> Result<u64, CoordError> {
    cur.checked_add(1)
        .ok_or_else(|| CoordError::InvalidTransition("revision overflow".to_owned()))
}

fn record_owner_history(history: &mut BTreeMap<u64, String>, epoch: Epoch, owner: &str) {
    history.insert(epoch.0, owner.to_owned());
    while history.len() > MAX_OWNER_HISTORY {
        let Some(&oldest) = history.keys().next() else {
            break;
        };
        history.remove(&oldest);
    }
}

/// Result of a conditional CAS update on a partition head record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HeadCasOutcome {
    /// Our proposed head record was durably committed with the returned token.
    Committed {
        head: PartitionHead,
        token: VersionToken,
    },
    /// Another writer updated the head record concurrently; returns the latest authoritative state.
    Conflict {
        current: PartitionHead,
        token: VersionToken,
    },
}

/// Creates a brand-new partition head record via create-only put (`OS1`), resolving
/// `StoreError::Indeterminate` by verifying whether our exact `write_nonce` landed.
pub async fn create_head<S: ObjectStore>(
    store: &S,
    head: &PartitionHead,
) -> Result<VersionToken, CoordError> {
    let path = head_path(&head.partition_id)?;
    let body = head.to_json_bytes()?;
    match store.put(&path, body, PutMode::Create).await {
        Ok(stored) => Ok(stored.token),
        Err(StoreError::AlreadyExists(_)) => {
            Err(CoordError::HeadAlreadyExists(head.partition_id.clone()))
        }
        Err(StoreError::Indeterminate(msg)) => match load_head(store, &head.partition_id).await {
            Ok((current, token)) => {
                if current == *head {
                    return Ok(token);
                }
                Err(CoordError::HeadAlreadyExists(head.partition_id.clone()))
            }
            Err(err @ (CoordError::Codec(_) | CoordError::InvalidId { .. })) => Err(err),
            Err(_) => Err(CoordError::AmbiguousWrite(msg)),
        },
        Err(err) => Err(CoordError::Store(err)),
    }
}

/// Loads and validates the current partition head record and its [`VersionToken`].
pub async fn load_head<S: ObjectStore>(
    store: &S,
    partition_id: &str,
) -> Result<(PartitionHead, VersionToken), CoordError> {
    let path = head_path(partition_id)?;
    let obj = store
        .get(&path, Some(coord_read_range()))
        .await
        .map_err(|err| match err {
            StoreError::NotFound(_) => CoordError::HeadNotFound(partition_id.to_owned()),
            other => CoordError::Store(other),
        })?;
    let head = PartitionHead::from_json_bytes(&obj.bytes)?;
    if head.partition_id != partition_id {
        return Err(CoordError::Codec(format!(
            "head partition_id {:?} does not match path {partition_id:?}",
            head.partition_id
        )));
    }
    Ok((head, obj.token))
}

/// Conditionally updates a partition head record (`OS2`/`OS3`), resolving `Precondition`
/// conflicts and `Indeterminate` writes deterministically via `write_nonce`.
pub async fn cas_update_head<S: ObjectStore>(
    store: &S,
    expected_token: &VersionToken,
    next: &PartitionHead,
) -> Result<HeadCasOutcome, CoordError> {
    let path = head_path(&next.partition_id)?;
    let body = next.to_json_bytes()?;
    match store
        .put(&path, body, PutMode::Update(expected_token.clone()))
        .await
    {
        Ok(stored) => Ok(HeadCasOutcome::Committed {
            head: next.clone(),
            token: stored.token,
        }),
        Err(StoreError::Precondition(_)) => {
            let (current, token) = load_head(store, &next.partition_id).await?;
            Ok(HeadCasOutcome::Conflict { current, token })
        }
        Err(StoreError::Indeterminate(msg)) => match load_head(store, &next.partition_id).await {
            Ok((current, token)) => {
                if current == *next {
                    return Ok(HeadCasOutcome::Committed {
                        head: current,
                        token,
                    });
                }
                if token != *expected_token {
                    return Ok(HeadCasOutcome::Conflict { current, token });
                }
                Err(CoordError::AmbiguousWrite(msg))
            }
            Err(err @ (CoordError::Codec(_) | CoordError::InvalidId { .. })) => Err(err),
            Err(_) => Err(CoordError::AmbiguousWrite(msg)),
        },
        Err(err) => Err(CoordError::Store(err)),
    }
}
