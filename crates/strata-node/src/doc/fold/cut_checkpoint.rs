//! Rebuilds a skipped exact cut from the confirmed journal and its replay base.

use strata_substrate::{Env, LogDevice, LogPoint, LogReplayAnchor};

use crate::doc::DocumentReplayContext;
use crate::repl::ReplError;
use crate::sst::{
    SstStore,
    manifest::{ManifestStore, ManifestWriter, SstManifest},
};

use super::attempt::{prepare_tables, prepend_tables};
use super::{CommittedFold, FoldBatch, FoldError};

impl CommittedFold {
    /// Rebuilds the exact fold for a retained cut already passed by the serving fold.
    /// The checkpoint is published independently of the serving document state.
    /// Returns false when the checkpoint already exists or the serving fold has no
    /// later mutation that could prove retry expiration.
    pub async fn rebuild_cut_checkpoint<E: Env>(
        &self,
        env: &E,
        point: LogPoint,
        anchor: &LogReplayAnchor,
    ) -> Result<bool, FoldError> {
        if point.position <= anchor.base.point.position || point.position >= self.through() {
            return Ok(false);
        }
        let scope = self.scope()?;
        let metadata = ManifestStore::new(env, scope.clone())?.with_background_readback();
        let writer = metadata.writer(&self.head);
        if !writer.needs_cut_checkpoint(point).await? {
            return Ok(false);
        }
        let log = env.log_device().ok_or(FoldError::MissingJournal)?;
        self.check_rebuild_anchor(log, anchor)?;
        let previous = if anchor.base.point.position.0 == 0 {
            None
        } else {
            let context = DocumentReplayContext::from_base(&anchor.base, &scope)
                .map_err(crate::doc::DocError::from)?;
            Some(context.load_checkpoint(env.primary_store()).await?)
        };
        let tables = SstStore::new(env, scope);
        self.rebuild_checkpoint(env, point, anchor, &writer, &tables, previous)
            .await
    }

    async fn rebuild_checkpoint<E: Env>(
        &self,
        env: &E,
        point: LogPoint,
        anchor: &LogReplayAnchor,
        writer: &ManifestWriter<'_, '_, E>,
        tables: &SstStore<'_, E>,
        previous: Option<SstManifest>,
    ) -> Result<bool, FoldError> {
        let log = env.log_device().ok_or(FoldError::MissingJournal)?;
        let mut batch = FoldBatch::new(previous.as_ref());
        let mut levels = previous.map_or_else(Vec::new, |manifest| manifest.levels);
        loop {
            let start = batch.applied();
            self.collect(env, &mut batch, point.position).await?;
            let end = batch.applied();
            if end == start
                || (end == point.position && batch.last_entry_epoch() != Some(point.epoch))
            {
                return Err(FoldError::CutChanged(point));
            }
            let (prefix, records) = batch.finish();
            let prepared = prepare_tables(tables, records)?;
            levels = prepend_tables(levels, &prepared);
            self.check_rebuild_anchor(log, anchor)?;
            writer
                .verify_checkpoint_upload(prefix, levels.clone())
                .await?;
            for table in &prepared {
                tables.upload(table).await?;
            }
            if end == point.position {
                self.check_rebuild_anchor(log, anchor)?;
                return Ok(writer
                    .publish_rebuilt_checkpoint(point, prefix, levels)
                    .await?);
            }
            batch = FoldBatch::after(prefix);
        }
    }

    fn check_rebuild_anchor(
        &self,
        log: &impl LogDevice,
        anchor: &LogReplayAnchor,
    ) -> Result<(), FoldError> {
        let matches = log
            .with_promised_replay_anchor(self.head.epoch, |current| {
                current.as_ref() == Some(anchor)
            })
            .map_err(ReplError::from)?;
        if matches == Some(true) {
            Ok(())
        } else {
            Err(ReplError::ReplayAnchorChanged.into())
        }
    }
}
