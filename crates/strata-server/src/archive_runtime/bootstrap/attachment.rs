//! Prepares and attaches the recovered owner's live archive source.

use anyhow::{Context, Result};
use std::sync::Arc;
use strata_node::doc::{JournalUploadQueue, PartitionDocumentStore};
use strata_substrate::Env;
use tokio::sync::Mutex;

use crate::grpc::ServerContext;

use super::super::{ArchiveDrive, ArchiveSource, ArchiveWorker, resume, validate_staged_scope};
use super::{BootstrapArchive, verify_head};

pub(crate) struct PreparedOwnerArchive<'a>(OwnerArchive<'a>);

enum OwnerArchive<'a> {
    Deferred(Option<ArchiveSource>),
    Bootstrap(ArchiveSource, &'a BootstrapArchive),
    Staged(ArchiveSource, resume::CommittedResume),
}

impl<'a> PreparedOwnerArchive<'a> {
    pub(crate) async fn prepare(
        ctx: &ServerContext,
        store: &PartitionDocumentStore,
        running: Option<&'a BootstrapArchive>,
    ) -> Result<Self> {
        let source = ArchiveSource::new(store);
        if let Some(bootstrap) = running {
            bootstrap.verify_scope(store.owner().head())?;
            let source = source.context("bootstrap archive requires a full-profile owner")?;
            return Ok(Self(OwnerArchive::Bootstrap(source, bootstrap)));
        }
        if ctx.staged_a5.is_none() {
            return Ok(Self(OwnerArchive::Deferred(source)));
        }
        let source = source.context("staged A5 requires a full-profile owner")?;
        validate_staged_scope(ctx, &source.head)?;
        let plan = ArchiveWorker::resume(ctx, &source)
            .await?
            .context("staged A5 uploader did not start")?;
        Ok(Self(OwnerArchive::Staged(source, plan)))
    }

    pub(crate) async fn attach(
        self,
        ctx: &ServerContext,
        store: &PartitionDocumentStore,
    ) -> Result<AttachedOwnerArchive> {
        let mut queue = None;
        let source = match self.0 {
            OwnerArchive::Deferred(source) => source,
            OwnerArchive::Bootstrap(mut source, bootstrap) => {
                bootstrap
                    .attach(ctx, &source, store.owner().head_token())
                    .await?;
                source.drive = ArchiveDrive::Attached;
                Some(source)
            }
            OwnerArchive::Staged(mut source, plan) => {
                let token = store.owner().head_token();
                let worker = ArchiveWorker::open_committed(ctx, &source.head, plan, || {
                    verify_head(ctx.env.primary_store(), &source.head, token)
                })
                .await?
                .context("staged A5 archive resume proof no longer matches the journal")?;
                queue = Some(Arc::clone(&worker.queue));
                source.drive = ArchiveDrive::Prepared(Arc::new(Mutex::new(Some(worker))));
                Some(source)
            }
        };
        Ok(AttachedOwnerArchive { source, queue })
    }
}

pub(crate) struct AttachedOwnerArchive {
    source: Option<ArchiveSource>,
    queue: Option<Arc<Mutex<JournalUploadQueue>>>,
}

impl AttachedOwnerArchive {
    pub(crate) async fn finish(
        self,
        ctx: &ServerContext,
        store: &mut PartitionDocumentStore,
    ) -> Result<Option<ArchiveSource>> {
        match self.queue {
            Some(queue) if ctx.shared_only_a5 => store.attach_shared_a5_archive(queue).await?,
            Some(queue) => store.attach_staged_archive(queue).await?,
            None => {}
        }
        Ok(self.source)
    }
}
