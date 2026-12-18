//! Verifies the physical slots before replacing a quiesced uploader in the same boot.

use std::num::NonZeroUsize;
use std::sync::Arc;

use tokio::task::JoinSet;

use strata_substrate::{Env, ObjectPath, ObjectStore};

use super::{
    ArchiveError, ArchivePartition, LandedPrefix, SegmentUploader, UploadError, UploadHandle,
    UploaderConfig,
};
use crate::archive::Segment;
use crate::archive::slot::{PhysicalSlot, read_slot};
use crate::doc::{ResumeRequest, ResumedCoverage};

const PAGE_SIZE: NonZeroUsize = NonZeroUsize::new(128).unwrap();

impl<E: Env> SegmentUploader<E> {
    /// Resumes a same-boot stream after verifying all existing slots form a contiguous prefix.
    /// Pass `None` for the shared canonical stream. The previous worker must be stopped
    /// with no outstanding creates. Each replacement journal queue verifies its
    /// starting point against landed archive coverage during staged owner recovery
    /// before admitting applied or staged frames.
    pub async fn resume(
        env: Arc<E>,
        config: UploaderConfig,
        partition: Option<ArchivePartition>,
    ) -> Result<(UploadHandle, Self), UploadError> {
        let (mut handle, mut uploader) = Self::new_scoped(env, config, partition)?;
        let prefix = verify_prefix(
            uploader.env.primary_store(),
            &uploader.config,
            uploader.partition.as_ref(),
        )
        .await?;
        uploader.last_allocated = prefix.sequence;
        uploader.last_published = prefix.sequence;
        uploader.progress.send_replace(prefix);
        if prefix.sequence != 0 {
            let env = Arc::clone(&uploader.env);
            let stream = ResumedStream {
                config: Arc::clone(&uploader.config),
                partition: uploader.partition.clone(),
                last_sequence: prefix.sequence,
            };
            handle.resumed = Some(Arc::new(ResumedUpload(Box::new(move |tasks, request| {
                let env = Arc::clone(&env);
                let stream = stream.clone();
                tasks.spawn(async move { request.scan(&*env, &stream).await });
            }))));
        }
        Ok((handle, uploader))
    }
}

type StartScan = dyn Fn(&mut JoinSet<ResumedCoverage>, ResumeRequest) + Send + Sync;

/// Owns the environment needed to keep verification alive across owner deadlines.
pub(crate) struct ResumedUpload(Box<StartScan>);

impl ResumedUpload {
    pub(crate) fn start(&self, tasks: &mut JoinSet<ResumedCoverage>, request: ResumeRequest) {
        (self.0)(tasks, request);
    }
}

#[derive(Clone)]
pub(crate) struct ResumedStream {
    config: Arc<UploaderConfig>,
    partition: Option<ArchivePartition>,
    pub(crate) last_sequence: u64,
}

impl ResumedStream {
    pub(crate) async fn segment(
        &self,
        store: &impl ObjectStore,
        sequence: u64,
    ) -> Result<Segment, UploadError> {
        let config = &self.config;
        let partition = self.partition.as_ref();
        let path = config.path(partition, sequence)?;
        verified_segment(store, config, partition, path, sequence).await
    }
}

async fn verify_prefix(
    store: &impl ObjectStore,
    config: &UploaderConfig,
    partition: Option<&ArchivePartition>,
) -> Result<LandedPrefix, UploadError> {
    let first = config.path(partition, 1)?;
    let (parent, _) = first
        .as_str()
        .rsplit_once('/')
        .ok_or(ArchiveError::Format("missing archive stream prefix"))?;
    let parent = ObjectPath::parse(parent).map_err(ArchiveError::from)?;
    let mut prefix = LandedPrefix::default();
    let mut count = 0;
    let mut cursor = None;
    loop {
        let page = store
            .list_child_objects_page(&parent, cursor.as_deref(), PAGE_SIZE)
            .await?;
        if page.paths.len() > PAGE_SIZE.get()
            || page.continuation.is_some() && page.continuation == cursor
        {
            return Err(ArchiveError::Format("invalid archive stream listing page").into());
        }
        for path in page.paths {
            let Some(sequence) = slot_sequence(&path) else {
                continue;
            };
            let segment = verified_segment(store, config, partition, path, sequence).await?;
            count += 1;
            prefix.sequence = prefix.sequence.max(sequence);
            for run in segment.runs() {
                prefix.upload_epoch = prefix.upload_epoch.max(run.index().upload_epoch);
            }
        }
        cursor = page.continuation;
        if cursor.is_none() {
            break;
        }
    }
    if count != prefix.sequence {
        return Err(UploadError::ResumeGap);
    }
    if prefix.sequence == u64::MAX {
        return Err(UploadError::SequenceExhausted);
    }
    Ok(prefix)
}

async fn verified_segment(
    store: &impl ObjectStore,
    config: &UploaderConfig,
    partition: Option<&ArchivePartition>,
    path: ObjectPath,
    sequence: u64,
) -> Result<Segment, UploadError> {
    if path != config.path(partition, sequence)? {
        return Err(ArchiveError::Format("invalid archive slot path").into());
    }
    match read_slot(store, &path, config.node_epoch, sequence).await? {
        PhysicalSlot::Segment(segment) => Ok(segment),
        PhysicalSlot::Fence(_) => Err(UploadError::SlotOccupied(path)),
        PhysicalSlot::Missing => Err(UploadError::ResumeGap),
    }
}

fn slot_sequence(path: &ObjectPath) -> Option<u64> {
    let (_, name) = path.as_str().rsplit_once('/')?;
    name.strip_suffix(".stsg")?.parse().ok()
}
