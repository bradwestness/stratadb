//! Orders heartbeat supersession and checked retirement against manifest CAS tokens.

use std::num::{NonZeroU64, NonZeroUsize};

use serde::{Deserialize, Serialize};
use strata_substrate::{Epoch, ObjectPath, ObjectStore, PutMode, StoreError, VersionToken};

use crate::coord::liveness::{current_boot_token, liveness_path};
use crate::coord::{
    CoordError,
    error::{MAX_COORD_JSON_BYTES, parse_coord_path},
};
use crate::object_io::MetadataIo;
use crate::sst::manifest::{ManifestError, ManifestScope, io};

mod records;
use records::{create_target, put_record, read_record};

const MAX_TARGET_BYTES: usize = 1024;
const RETRIES: usize = 8;

#[derive(Default, Serialize, Deserialize)]
struct Registry {
    minimum_boot: u64,
    registered: u64,
    fenced: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retirement: Option<RetirementBarrier>,
}

impl Registry {
    fn next_slot(&self) -> Result<NonZeroU64, CoordError> {
        self.registered
            .checked_add(1)
            .and_then(NonZeroU64::new)
            .ok_or_else(|| CoordError::Codec("manifest boot registry sequence exhausted".into()))
    }

    async fn admit(
        &self,
        store: &impl ObjectStore,
        node: &str,
        boot: u64,
        io_mode: MetadataIo,
    ) -> Result<(), CoordError> {
        require_boot(node, boot, self)?;
        if let Some(barrier) = &self.retirement
            && current_boot_token(store, node, boot, io_mode).await? == barrier.expected
        {
            return Err(StoreError::Unavailable(format!(
                "manifest admission paused for pending retirement of {node}"
            ))
            .into());
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct RetirementBarrier {
    expected: Option<VersionToken>,
}

#[derive(PartialEq, Serialize, Deserialize)]
struct Target {
    boot: u64,
    generation: NonZeroU64,
    partition: String,
    epoch: Epoch,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
struct Grant {
    slot: NonZeroU64,
}

pub(super) async fn register(
    store: &impl ObjectStore,
    node: &str,
    boot: u64,
    scope: &ManifestScope,
    epoch: Epoch,
    io_mode: MetadataIo,
) -> Result<(), CoordError> {
    let paths = Paths::new(node)?;
    let target = Target {
        boot,
        generation: scope.generation(),
        partition: scope.partition_id().to_owned(),
        epoch,
    };
    let receipt = paths.receipt(&target)?;
    for _ in 0..RETRIES {
        let (registry, mode) = paths.read_registry(store, io_mode).await?;
        if matches!(mode, PutMode::Create) {
            // Persist the root before preparing the first slot.
            put_record(store, &paths.root, &registry, mode, io_mode).await?;
            continue;
        }
        registry.admit(store, node, boot, io_mode).await?;
        if let Some((grant, _)) =
            read_record::<Grant>(store, &receipt, MAX_TARGET_BYTES, io_mode).await?
        {
            return paths
                .verify_grant(store, node, &registry, &target, grant, io_mode)
                .await;
        }
        if let Some(slot) = paths
            .commit_slot(store, registry, mode, &target, io_mode)
            .await?
        {
            put_record(store, &receipt, &Grant { slot }, PutMode::Create, io_mode).await?;
            return Ok(());
        }
    }
    Err(contention(node))
}

pub(crate) async fn fence_older_boots(
    store: &impl ObjectStore,
    node: &str,
    boot: u64,
) -> Result<(), CoordError> {
    let paths = Paths::new(node)?;
    let registry = paths.close_admission(store, node, boot).await?;
    let fenced = paths
        .fence_registered(store, &registry, |target| target < boot, None)
        .await?;
    if let Some(fenced) = fenced {
        paths.record_progress(store, node, boot, fenced).await?;
    }
    Ok(())
}

/// Closes admission while the exact heartbeat precondition remains usable.
/// Renewal and cancellation consume that precondition and reopen admission.
pub(crate) async fn fence_retirement(
    store: &impl ObjectStore,
    node: &str,
    expected: Option<&VersionToken>,
    supersedes: impl Fn(u64) -> bool + Send,
) -> Result<bool, CoordError> {
    let paths = Paths::new(node)?;
    let check = RetirementCheck {
        path: liveness_path(node)?,
        expected,
    };
    let Some(registry) = paths.close_for_retirement(store, node, &check).await? else {
        return Ok(false);
    };
    Ok(paths
        .fence_registered(store, &registry, supersedes, Some(&check))
        .await?
        .is_some())
}

struct RetirementCheck<'a> {
    path: ObjectPath,
    expected: Option<&'a VersionToken>,
}

impl RetirementCheck<'_> {
    async fn pending(&self, store: &impl ObjectStore) -> Result<bool, CoordError> {
        match store.head(&self.path).await {
            Ok(meta) => Ok(Some(&meta.token) == self.expected),
            Err(StoreError::NotFound(_)) => Ok(self.expected.is_none()),
            Err(err) => Err(err.into()),
        }
    }
}

impl Paths {
    async fn commit_slot(
        &self,
        store: &impl ObjectStore,
        mut registry: Registry,
        mode: PutMode,
        target: &Target,
        io_mode: MetadataIo,
    ) -> Result<Option<NonZeroU64>, CoordError> {
        // A competing writer can finish registering the existing slot. A
        // prepared slot alone never grants authority.
        let number = registry.next_slot()?;
        let entry = create_target(store, &self.slot(number.get())?, target, io_mode).await?;
        registry.registered = number.get();
        let committed = put_record(store, &self.root, &registry, mode, io_mode).await?;
        Ok((committed && entry == *target).then_some(number))
    }

    async fn verify_grant(
        &self,
        store: &impl ObjectStore,
        node: &str,
        registry: &Registry,
        target: &Target,
        grant: Grant,
        io_mode: MetadataIo,
    ) -> Result<(), CoordError> {
        let slot = grant.slot.get();
        // A concurrent writer may complete a grant after our initial registry read.
        let registered = if slot > registry.registered {
            let (current, _) = self.read_registry(store, io_mode).await?;
            current.admit(store, node, target.boot, io_mode).await?;
            current.registered
        } else {
            registry.registered
        };
        if slot <= registered
            && read_record::<Target>(store, &self.slot(slot)?, MAX_TARGET_BYTES, io_mode)
                .await?
                .is_some_and(|(saved, _)| &saved == target)
        {
            return Ok(());
        }
        Err(CoordError::Codec(
            "manifest boot grant has no matching registered slot".into(),
        ))
    }

    async fn fence_registered(
        &self,
        store: &impl ObjectStore,
        registry: &Registry,
        supersedes: impl Fn(u64) -> bool + Send,
        retirement: Option<&RetirementCheck<'_>>,
    ) -> Result<Option<u64>, CoordError> {
        let mut fenced = registry.fenced;
        for index in registry.fenced..registry.registered {
            let number = index + 1;
            let slot = self.slot(number)?;
            let (target, _) =
                read_record::<Target>(store, &slot, MAX_TARGET_BYTES, MetadataIo::Direct)
                    .await?
                    .ok_or(StoreError::NotFound(slot))?;
            if supersedes(target.boot) {
                if !fence_target(store, &target, retirement).await? {
                    return Ok(None);
                }
                if fenced.checked_add(1) == Some(number) {
                    fenced = number;
                }
            }
        }
        Ok(Some(fenced))
    }

    async fn close_for_retirement(
        &self,
        store: &impl ObjectStore,
        node: &str,
        check: &RetirementCheck<'_>,
    ) -> Result<Option<Registry>, CoordError> {
        for _ in 0..RETRIES {
            // Pin the registry first. A stale retirement cannot overwrite a
            // barrier installed for a newer heartbeat with this registry CAS.
            let (mut registry, mode) = self.read_registry(store, MetadataIo::Direct).await?;
            if !check.pending(store).await? {
                return Ok(None);
            }
            if registry
                .retirement
                .as_ref()
                .is_some_and(|barrier| barrier.expected.as_ref() == check.expected)
            {
                return Ok(Some(registry));
            }
            registry.retirement = Some(RetirementBarrier {
                expected: check.expected.cloned(),
            });
            if put_record(store, &self.root, &registry, mode, MetadataIo::Direct).await? {
                return Ok(Some(registry));
            }
        }
        Err(contention(node))
    }
}

async fn fence_target(
    store: &impl ObjectStore,
    target: &Target,
    retirement: Option<&RetirementCheck<'_>>,
) -> Result<bool, CoordError> {
    let scope =
        ManifestScope::new(target.generation, target.partition.clone()).map_err(manifest_error)?;
    let path = scope.current_path().map_err(manifest_error)?;
    for _ in 0..RETRIES {
        let current = io::read_scoped_current(store, &scope, &path, MetadataIo::Direct)
            .await
            .map_err(manifest_error)?;
        // Pin the exact pointer version first. If renewal wins after this
        // check, a new reservation and this invalidation compete on that CAS.
        if let Some(check) = retirement
            && !check.pending(store).await?
        {
            return Ok(false);
        }
        let Some(current) = current.filter(|current| current.value.writer_epoch == target.epoch)
        else {
            return Ok(true);
        };
        match io::invalidate_current(store, &path, &current).await {
            Ok(()) => return Ok(true),
            Err(ManifestError::Conflict) => {}
            Err(err) => return Err(manifest_error(err)),
        }
    }
    Err(contention(scope.partition_id()))
}

fn manifest_error(error: ManifestError) -> CoordError {
    match error {
        ManifestError::Store(error) => error.into(),
        ManifestError::Ambiguous(path) => CoordError::AmbiguousWrite(path.to_string()),
        error => CoordError::Codec(error.to_string()),
    }
}

fn require_boot(node: &str, boot: u64, registry: &Registry) -> Result<(), CoordError> {
    if boot < registry.minimum_boot {
        return Err(CoordError::SupersededBoot {
            node_id: node.to_owned(),
            boot,
        });
    }
    Ok(())
}

fn contention(id: &str) -> CoordError {
    StoreError::Unavailable(format!("manifest boot fence contention for {id}")).into()
}

struct Paths {
    base: String,
    root: ObjectPath,
}

impl Paths {
    fn new(node: &str) -> Result<Self, CoordError> {
        let base = format!("cluster/manifest-boots/{node}");
        let root = parse_coord_path(format!("{base}/registry"))?;
        Ok(Self { base, root })
    }

    fn slot(&self, number: u64) -> Result<ObjectPath, CoordError> {
        parse_coord_path(format!("{}/slots/{number}", self.base))
    }

    fn receipt(&self, target: &Target) -> Result<ObjectPath, CoordError> {
        parse_coord_path(format!(
            "{}/grants/{}/{}/{}/{}",
            self.base, target.boot, target.generation, target.partition, target.epoch.0
        ))
    }

    async fn read_registry(
        &self,
        store: &impl ObjectStore,
        io_mode: MetadataIo,
    ) -> Result<(Registry, PutMode), CoordError> {
        let mut saved =
            read_record::<Registry>(store, &self.root, MAX_COORD_JSON_BYTES, io_mode).await?;
        if saved.is_none() && matches!(io_mode, MetadataIo::Background) {
            // Startup's first heartbeat initializes the registry. Keep optional
            // compaction out of the blocking catalog scan for registry bootstrap.
            return Err(StoreError::Unavailable(format!(
                "manifest boot registry is unavailable at {}",
                self.root
            ))
            .into());
        }
        if saved.is_none() && self.has_dependents(store).await? {
            // A concurrent initializer may have created the root since our read.
            saved =
                read_record::<Registry>(store, &self.root, MAX_COORD_JSON_BYTES, io_mode).await?;
            if saved.is_none() {
                return Err(CoordError::Codec(format!(
                    "missing manifest boot registry with surviving records at {}",
                    self.root
                )));
            }
        }
        match saved {
            Some((state, token)) if state.fenced <= state.registered => {
                Ok((state, PutMode::Update(token)))
            }
            Some(_) => Err(CoordError::Codec(
                "invalid manifest boot registry bounds".into(),
            )),
            None => Ok((Registry::default(), PutMode::Create)),
        }
    }

    async fn has_dependents(&self, store: &impl ObjectStore) -> Result<bool, CoordError> {
        let slots = parse_coord_path(format!("{}/slots", self.base))?;
        let mut cursor = None;
        loop {
            let page = store
                .list_child_objects_page(&slots, cursor.as_deref(), NonZeroUsize::MIN)
                .await?;
            if !page.paths.is_empty() {
                return Ok(true);
            }
            match page.continuation {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        let grants = parse_coord_path(format!("{}/grants", self.base))?;
        cursor = None;
        loop {
            let page = store
                .list_child_prefixes_page(&grants, cursor.as_deref())
                .await?;
            if !page.prefixes.is_empty() {
                return Ok(true);
            }
            match page.continuation {
                Some(next) => cursor = Some(next),
                None => return Ok(false),
            }
        }
    }

    async fn close_admission(
        &self,
        store: &impl ObjectStore,
        node: &str,
        boot: u64,
    ) -> Result<Registry, CoordError> {
        for _ in 0..RETRIES {
            let (mut registry, mode) = self.read_registry(store, MetadataIo::Direct).await?;
            require_boot(node, boot, &registry)?;
            if registry.minimum_boot == boot {
                return Ok(registry);
            }
            registry.minimum_boot = boot;
            if put_record(store, &self.root, &registry, mode, MetadataIo::Direct).await? {
                return Ok(registry);
            }
        }
        Err(contention(node))
    }

    async fn record_progress(
        &self,
        store: &impl ObjectStore,
        node: &str,
        boot: u64,
        fenced: u64,
    ) -> Result<(), CoordError> {
        for _ in 0..RETRIES {
            let (mut registry, mode) = self.read_registry(store, MetadataIo::Direct).await?;
            require_boot(node, boot, &registry)?;
            if registry.fenced >= fenced {
                return Ok(());
            }
            registry.fenced = fenced;
            if put_record(store, &self.root, &registry, mode, MetadataIo::Direct).await? {
                return Ok(());
            }
        }
        Err(contention(node))
    }
}

#[cfg(test)]
mod tests;
