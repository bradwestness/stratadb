//! Split-lineage atomic batch, position-expiry gap recording, control-replay CAS, and
//! graceful lease release helpers for [`super::LeaseCoordinator`].

use bytes::Bytes;
use strata_keys::KeyElement;
use strata_node::doc::DocumentVersion;
use strata_node::feed::{
    LeaseDoc, OnPositionExpired as NodePositionExpired, apply_position_expired_policy,
};
use strata_substrate::{Epoch, LogPosition};

use crate::client::StrataClient;
use crate::error::ClientError;
use crate::feed::OnPositionExpired;
use crate::types::{BatchMutation, DeleteOptions, DocVersion, KeyspaceRef, PutOptions};

pub(super) async fn seed_initial_leases_op(
    client: &StrataClient,
    lease_ks: &KeyspaceRef,
    partition_ids: &[String],
) -> Result<bool, ClientError> {
    let init_key = str_pair("init", "init");
    if matches!(client.get(lease_ks, &init_key, None).await, Ok(Some(_))) {
        return Ok(false);
    }
    let opts = PutOptions {
        if_not_exists: true,
        ..PutOptions::default()
    };
    for pid in partition_ids {
        let doc = empty_lease_doc(pid, None, None);
        let key = str_pair("lease", pid);
        match client
            .put(lease_ks, &key, encode_json(&doc)?, opts.clone())
            .await
        {
            Ok(_) | Err(ClientError::VersionConflict { .. }) => {}
            Err(err) => return Err(err),
        }
    }
    let init_body = Bytes::from_static(br#"{"initialized":true}"#);
    match client.put(lease_ks, &init_key, init_body, opts).await {
        Ok(_) => Ok(true),
        Err(ClientError::VersionConflict { .. }) => Ok(false),
        Err(err) => Err(err),
    }
}

pub(super) async fn apply_split_lineage_op(
    client: &StrataClient,
    lease_ks: &KeyspaceRef,
    instance_id: &str,
    parent_pid: &str,
    parent_ver: DocVersion,
    child_pids: &[String],
) -> Result<Option<(Vec<LeaseDoc>, DocVersion)>, ClientError> {
    let mut ops = Vec::with_capacity(1 + child_pids.len());
    ops.push(BatchMutation::Delete {
        key: str_pair("lease", parent_pid),
        options: DeleteOptions {
            if_version: Some(parent_ver),
            ..DeleteOptions::default()
        },
    });
    let mut new_children = Vec::with_capacity(child_pids.len());
    for child_id in child_pids {
        let child_doc = empty_lease_doc(child_id, Some(instance_id), Some(parent_pid));
        ops.push(BatchMutation::Put {
            key: str_pair("lease", child_id),
            json: encode_json(&child_doc)?,
            options: PutOptions {
                if_not_exists: true,
                ..PutOptions::default()
            },
        });
        new_children.push(child_doc);
    }
    match client.batch(lease_ks, &ops, None, None).await {
        Ok(outcome) => Ok(Some((new_children, outcome.version))),
        Err(ClientError::VersionConflict { .. }) => Ok(None),
        Err(err) => Err(err),
    }
}

pub(super) fn apply_gap_policy(
    doc: &mut LeaseDoc,
    policy: OnPositionExpired,
    earliest_available: u64,
    latest_position: u64,
    now_ms: u64,
) -> Result<u64, ClientError> {
    let node_policy = match policy {
        OnPositionExpired::Stop => NodePositionExpired::Stop,
        OnPositionExpired::RestartFromEarliest => NodePositionExpired::RestartFromEarliest,
        OnPositionExpired::RestartFromNow => NodePositionExpired::RestartFromNow,
    };
    let next = apply_position_expired_policy(
        node_policy,
        doc,
        LogPosition(earliest_available),
        LogPosition(latest_position),
        now_ms,
    )
    .map_err(|_| ClientError::PositionExpired { earliest_available })?;
    Ok(next.0)
}

pub(super) fn empty_lease_doc(pid: &str, owner: Option<&str>, parent: Option<&str>) -> LeaseDoc {
    LeaseDoc {
        partition_id: pid.to_owned(),
        owner: owner.map(str::to_owned),
        position: 0,
        epoch: 0,
        parent: parent.map(str::to_owned),
        delivery: None,
        gaps: Vec::new(),
    }
}

pub(super) fn str_pair(kind: &str, id: &str) -> Vec<KeyElement> {
    vec![
        KeyElement::String(kind.to_owned()),
        KeyElement::String(id.to_owned()),
    ]
}

pub(super) const fn to_node_ver(ver: DocVersion) -> DocumentVersion {
    DocumentVersion {
        epoch: Epoch(ver.epoch),
        position: LogPosition(ver.position),
    }
}

pub(super) const fn from_node_ver(ver: DocumentVersion) -> DocVersion {
    DocVersion {
        epoch: ver.epoch.0,
        position: ver.position.0,
    }
}

pub(super) fn encode_json<T: serde::Serialize>(val: &T) -> Result<Bytes, ClientError> {
    serde_json::to_vec(val)
        .map(Bytes::from)
        .map_err(|e| ClientError::InvalidRequest {
            message: format!("serialize lease doc: {e}"),
        })
}
