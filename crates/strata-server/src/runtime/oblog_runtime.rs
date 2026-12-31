//! Stateless `object` and `memory-object` partition startup and uploader lifecycle.

use std::num::NonZeroU64;
use std::sync::Arc;

use anyhow::{Context, Result};
use rand::RngCore;
use strata_node::TierProfile;
use strata_node::coord::{CoordError, PartitionHead, RetentionClass, create_head, load_head};
use strata_node::doc::{DocLogRecord, DocumentVersion};
use strata_node::oblog::{
    CoalescedNodeEpochChecker, OblogConfig, OblogFollower, OblogOwner, takeover_oblog_partition,
};
use strata_node::repl::StleKind;
use strata_substrate::{Clock, Env};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use crate::grpc::{OblogIdempotencyCache, ServerContext, StatelessRuntime};
use crate::observability::FailoverKind;

/// Activates or takes over a stateless `object`/`memory-object` runtime on `ctx` during a live
/// transition (`UnsafeRecover` or `R1` profile switch) using `ctx.env`'s boot incarnation.
pub(crate) async fn activate_stateless_on_context(
    ctx: &ServerContext,
    profile: TierProfile,
) -> Result<()> {
    let incarnation = ctx
        .env
        .local_node_epoch(&ctx.node_id)
        .unwrap_or(NonZeroU64::MIN);
    let _task = start_stateless(ctx, profile, incarnation, OblogConfig::default()).await?;
    Ok(())
}

/// Bootstraps or takes over a stateless `object`/`memory-object` partition on `ctx`,
/// spawns its unified Phase 2.1 segment uploader, installs the active `OblogOwner` and
/// coalesced node-wide read-index checker, and returns the uploader background task.
pub(super) async fn start_stateless(
    ctx: &ServerContext,
    profile: TierProfile,
    incarnation: NonZeroU64,
    config: OblogConfig,
) -> Result<JoinHandle<Result<()>>> {
    let existing_head = load_head(ctx.env.primary_store(), &ctx.partition_id).await;
    let generation = match &existing_head {
        Ok((head, _)) => NonZeroU64::new(head.generation).unwrap_or(ctx.dr_config.generation),
        Err(CoordError::HeadNotFound(_)) => ctx.dr_config.generation,
        Err(err) => return Err(anyhow::anyhow!("{err}")).context("load stateless partition head"),
    };
    let (handle, uploader) = config
        .spawn_uploader(
            Arc::clone(&ctx.env),
            generation,
            ctx.node_id.clone(),
            incarnation,
            Some(&ctx.partition_id),
        )
        .context("spawn stateless oblog segment uploader")?;
    let uploader_task =
        tokio::spawn(async move { uploader.run().await.map_err(anyhow::Error::from) });

    let owner = match existing_head {
        Err(CoordError::HeadNotFound(_)) => {
            let nonce = ctx.env.with_rng(RngCore::next_u64);
            let mut head = PartitionHead::initial_stateless(
                ctx.partition_id.clone(),
                ctx.node_id.clone(),
                incarnation,
                profile,
                RetentionClass::Standard,
                Vec::new(),
                nonce,
            )
            .context("construct initial stateless partition head")?;
            head.generation = generation.get();
            let token = create_head(ctx.env.primary_store(), &head)
                .await
                .context("create initial stateless partition head")?;
            let mut owner = OblogOwner::new(
                ctx.node_id.clone(),
                incarnation,
                head,
                token,
                handle,
                Vec::new(),
            )
            .context("open initial stateless oblog owner")?;
            owner
                .activate(ctx.env.as_ref())
                .await
                .context("activate initial stateless oblog owner")?;
            owner
        }
        Ok(_) => {
            let (owner, _) = takeover_oblog_partition(
                ctx.env.as_ref(),
                ctx.node_id.clone(),
                incarnation,
                &ctx.partition_id,
                handle,
            )
            .await
            .context("take over existing stateless oblog partition")?;
            ctx.metrics.record_failover(FailoverKind::Stateless);
            owner
        }
        Err(err) => return Err(err).context("load stateless partition head"),
    };

    let now_us = i64::try_from(ctx.env.clock().wall().0).unwrap_or(i64::MAX);
    let idempotency = rehydrate_oblog_idempotency(&owner, now_us);
    let follower = if profile == TierProfile::MemoryObject {
        let mut warm = OblogFollower::new(&ctx.partition_id)
            .context("construct warm memory-object follower cache")?;
        let _ = warm.catch_up_from_owner(&owner);
        Some(Arc::new(Mutex::new(warm)))
    } else {
        None
    };

    let epoch_checker = Arc::new(CoalescedNodeEpochChecker::new(
        ctx.node_id.clone(),
        incarnation,
    ));
    *ctx.stateless.write().await = Some(StatelessRuntime {
        owner: Arc::new(Mutex::new(owner)),
        follower,
        epoch_checker,
        idempotency: Arc::new(Mutex::new(idempotency)),
    });
    ctx.set_ready(true);
    Ok(uploader_task)
}

fn rehydrate_oblog_idempotency(owner: &OblogOwner, now_us: i64) -> OblogIdempotencyCache {
    let mut idempotency = OblogIdempotencyCache::new();
    let mut latest_hlc_us = now_us;
    for frame in owner.committed_frames() {
        if frame.kind != StleKind::Write {
            continue;
        }
        if let Ok(rec) = DocLogRecord::decode(&frame.payload) {
            latest_hlc_us = latest_hlc_us.max(rec.updated_at_micros);
            if rec.idempotency_key.is_some() {
                idempotency.record_from_log(
                    DocumentVersion {
                        epoch: frame.epoch,
                        position: frame.position,
                    },
                    &rec,
                    latest_hlc_us,
                );
            }
        }
    }
    idempotency
}

#[cfg(test)]
mod tests {
    use strata_node::NodeConfig;
    use strata_node::coord::{DEFAULT_LIVENESS_EXPIRY, LivenessTracker};
    use strata_proto::v1;
    use strata_proto::v1::strata_data_client::StrataDataClient;
    use strata_substrate::Env;

    use crate::config::{
        FilesystemConfig, FilesystemTag, NetworkConfig, PrimaryStoreConfig, ServerConfig,
        SubstrateSection,
    };
    use crate::runtime::RunningNode;

    fn stateless_config(dir: &std::path::Path, node_id: &str) -> ServerConfig {
        ServerConfig {
            node: NodeConfig {
                node_id: node_id.to_owned(),
                zone: "az-a".to_owned(),
                multi_zone: false,
                allow_volatile_log: false,
                default_profile: strata_node::TierProfile::MemoryObject,
            },
            substrate: SubstrateSection {
                primary: PrimaryStoreConfig::Filesystem(FilesystemConfig {
                    adapter: FilesystemTag::Filesystem,
                    path: dir.join("store"),
                }),
                secondary: None,
                log: None,
            },
            network: NetworkConfig {
                listen_addr: "127.0.0.1:0".to_owned(),
                partition_id: "0000000000000001".to_owned(),
                ..NetworkConfig::default()
            },
            dr: crate::config::DrConfig::default(),
        }
    }

    fn key(name: &str) -> v1::TupleKey {
        v1::TupleKey {
            components: vec![v1::KeyValue {
                value: Some(v1::key_value::Value::StringValue(name.to_owned())),
            }],
        }
    }

    fn ks() -> v1::KeyspaceRef {
        v1::KeyspaceRef {
            namespace: "default".into(),
            keyspace: "default".into(),
        }
    }

    #[tokio::test]
    async fn stateless_memory_object_node_serves_crud_and_recovers_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let node = RunningNode::start(stateless_config(dir.path(), "stateless-1"))
            .await
            .unwrap();
        assert!(node.context().is_ready());
        assert!(node.env().log_device().is_none());

        // Verify liveness advertises log_device = "none" and oblog_owned = [partition_id].
        let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
        tracker
            .poll_node(
                node.env().primary_store(),
                "stateless-1",
                node.env().clock(),
            )
            .await
            .unwrap();
        let rec = &tracker.peer("stateless-1").unwrap().record;
        assert_eq!(rec.capabilities.log_device, "none");
        assert_eq!(rec.oblog_owned, vec!["0000000000000001".to_owned()]);

        let mut client = StrataDataClient::connect(node.endpoint_uri())
            .await
            .unwrap();
        let put = client
            .put(v1::PutRequest {
                keyspace: Some(ks()),
                key: Some(key("item")),
                json: bytes::Bytes::from_static(br#"{"count":42}"#),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(put.achieved_durability, v1::Durability::Archived as i32);

        // Linearizable OWNER read (uses CoalescedNodeEpochChecker) and EVENTUAL read both see {"count":42}.
        for consistency in [
            v1::ReadConsistency::Linearizable,
            v1::ReadConsistency::Eventual,
        ] {
            let got = client
                .get(v1::GetRequest {
                    keyspace: Some(ks()),
                    key: Some(key("item")),
                    consistency: consistency as i32,
                    as_of_micros: None,
                })
                .await
                .unwrap()
                .into_inner();
            assert_eq!(
                got.document.unwrap().json,
                bytes::Bytes::from_static(br#"{"count":42}"#)
            );
        }
        node.shutdown().await.unwrap();

        // Restart as a new stateless node: takes over with STFN first-gap fence & replays item!
        let node2 = RunningNode::start(stateless_config(dir.path(), "stateless-2"))
            .await
            .unwrap();
        let mut client2 = StrataDataClient::connect(node2.endpoint_uri())
            .await
            .unwrap();
        let recovered = client2
            .get(v1::GetRequest {
                keyspace: Some(ks()),
                key: Some(key("item")),
                consistency: v1::ReadConsistency::Linearizable as i32,
                as_of_micros: None,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            recovered.document.unwrap().json,
            bytes::Bytes::from_static(br#"{"count":42}"#)
        );

        let del = client2
            .delete(v1::DeleteRequest {
                keyspace: Some(ks()),
                key: Some(key("item")),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert!(del.deleted);
        assert_eq!(
            del.previous.unwrap().json,
            bytes::Bytes::from_static(br#"{"count":42}"#)
        );
        node2.shutdown().await.unwrap();
    }
}
