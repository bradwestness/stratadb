//! Embedded in-process `object`-profile Rust client (`EmbeddedClient`) running directly
//! over local filesystem or in-memory object storage with zero external server process.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::path::Path;
use std::sync::{Arc, Mutex as StdMutex};

use bytes::Bytes;
use rand::SeedableRng;
use rand::rngs::SmallRng;
use strata_host::FilesystemObjectStore;
use strata_keys::{KeyElement, KeyPattern, PatternElem, decode_tuple, encode_tuple};
use strata_node::coord::{PartitionHead, create_head};
use strata_node::doc::{
    DeleteRequest as NodeDeleteRequest, DocStoreConfig, PartitionDocumentStore,
    PutRequest as NodePutRequest, ScanComponent, ScanPattern, ScanRequest as NodeScanRequest,
};
use strata_node::repl::{PartitionOwner, ReplicaState};
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{Env, ObjectStore, Redundancy};

use crate::error::ClientError;
use crate::types::{DocVersion, Document, MAX_CLIENT_DOC_BYTES};

struct EmbeddedEnv<S: ObjectStore> {
    store: S,
    log: MemoryLogDevice,
    transport: NoopTransport,
    clock: ManualClock,
    rng: StdMutex<SmallRng>,
}

impl<S: ObjectStore + 'static> Env for EmbeddedEnv<S> {
    type PrimaryStore = S;
    type Log = MemoryLogDevice;
    type PeerTransport = NoopTransport;
    type EnvClock = ManualClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }
    fn log_device(&self) -> Option<&Self::Log> {
        Some(&self.log)
    }
    fn transport(&self) -> &Self::PeerTransport {
        &self.transport
    }
    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }
    fn local_node_epoch(&self, _node_id: &str) -> Option<NonZeroU64> {
        Some(NonZeroU64::MIN)
    }
    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        let mut guard = self
            .rng
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f(&mut guard)
    }
}

/// Embedded in-process StrataDB client backed directly by an [`ObjectStore`] with zero
/// network hops or external daemon process.
pub struct EmbeddedClient<S: ObjectStore> {
    env: EmbeddedEnv<S>,
    store: PartitionDocumentStore,
}

impl EmbeddedClient<MemoryObjectStore> {
    /// Opens an ephemeral in-memory embedded StrataDB instance.
    pub async fn open_memory(partition_id: &str) -> Result<Self, ClientError> {
        let store = MemoryObjectStore::new(Redundancy::SingleZone);
        Self::open_with_store(store, partition_id).await
    }
}

impl EmbeddedClient<FilesystemObjectStore> {
    /// Opens a durable local-directory embedded StrataDB instance (`file://` object store).
    pub async fn open_local_dir(
        dir: impl AsRef<Path>,
        partition_id: &str,
    ) -> Result<Self, ClientError> {
        let store = FilesystemObjectStore::open(dir.as_ref().to_path_buf()).map_err(|e| {
            ClientError::Internal {
                message: format!("open embedded object store: {e}"),
            }
        })?;
        Self::open_with_store(store, partition_id).await
    }
}

impl<S: ObjectStore + 'static> EmbeddedClient<S> {
    async fn open_with_store(store: S, partition_id: &str) -> Result<Self, ClientError> {
        let env = EmbeddedEnv {
            store,
            log: MemoryLogDevice::new(),
            transport: NoopTransport,
            clock: ManualClock::new(0, 1_766_966_400_000_000),
            rng: StdMutex::new(SmallRng::seed_from_u64(0xE1BE_D001)),
        };
        let head = PartitionHead::initial(
            partition_id,
            "embedded",
            BTreeSet::from(["embedded".to_owned()]),
            1,
        )
        .map_err(|e| ClientError::Internal {
            message: e.to_string(),
        })?;
        let token =
            create_head(env.primary_store(), &head)
                .await
                .map_err(|e| ClientError::Internal {
                    message: e.to_string(),
                })?;
        let replica = Arc::new(
            ReplicaState::open(partition_id, env.log_device().expect("log"))
                .await
                .map_err(|e| ClientError::Internal {
                    message: e.to_string(),
                })?,
        );
        let owner = PartitionOwner::new("embedded", head, token, replica).map_err(|e| {
            ClientError::Internal {
                message: e.to_string(),
            }
        })?;
        let doc_store =
            PartitionDocumentStore::open_and_activate(owner, &env, DocStoreConfig::default())
                .await
                .map_err(|e| ClientError::Internal {
                    message: e.to_string(),
                })?;
        Ok(Self {
            env,
            store: doc_store,
        })
    }

    /// Reads one document by tuple key directly in-process.
    pub async fn get(&mut self, key: &[KeyElement]) -> Result<Option<Document>, ClientError> {
        let encoded = encode_tuple(key).map_err(|e| ClientError::InvalidRequest {
            message: e.to_string(),
        })?;
        let found =
            self.store
                .get(&self.env, &encoded)
                .await
                .map_err(|e| ClientError::Internal {
                    message: e.to_string(),
                })?;
        found.map(stored_to_doc).transpose()
    }

    /// Upserts one UTF-8 JSON document directly in-process.
    pub async fn put(
        &mut self,
        key: &[KeyElement],
        json: Bytes,
    ) -> Result<DocVersion, ClientError> {
        if json.len() > MAX_CLIENT_DOC_BYTES {
            return Err(ClientError::LimitExceeded {
                field: "document_json".to_owned(),
                size: json.len() as u64,
                limit: MAX_CLIENT_DOC_BYTES as u64,
                message: "document exceeds 2 MiB limit".to_owned(),
            });
        }
        let encoded = encode_tuple(key).map_err(|e| ClientError::InvalidRequest {
            message: e.to_string(),
        })?;
        let res = self
            .store
            .put(
                &self.env,
                NodePutRequest {
                    key: encoded,
                    json,
                    ..NodePutRequest::default()
                },
            )
            .await
            .map_err(|e| ClientError::Internal {
                message: e.to_string(),
            })?;
        Ok(DocVersion {
            epoch: res.version.epoch.0,
            position: res.version.position.0,
        })
    }

    /// Deletes one document by tuple key directly in-process.
    pub async fn delete(&mut self, key: &[KeyElement]) -> Result<bool, ClientError> {
        let encoded = encode_tuple(key).map_err(|e| ClientError::InvalidRequest {
            message: e.to_string(),
        })?;
        let res = self
            .store
            .delete(
                &self.env,
                NodeDeleteRequest {
                    key: encoded,
                    if_version: None,
                    idempotency_key: None,
                },
            )
            .await
            .map_err(|e| ClientError::Internal {
                message: e.to_string(),
            })?;
        Ok(res.deleted)
    }

    /// Scans matching documents in-process using `pattern` and optional `filter_cel`.
    pub async fn scan(
        &mut self,
        pattern: KeyPattern,
        filter_cel: Option<String>,
        limit: usize,
    ) -> Result<Vec<Document>, ClientError> {
        let components = pattern
            .0
            .into_iter()
            .map(|e| match e {
                PatternElem::Eq(k) => ScanComponent::Exact(k),
                PatternElem::Any => ScanComponent::Any,
            })
            .collect();
        let page = self
            .store
            .scan_linearizable(
                &self.env,
                &NodeScanRequest {
                    pattern: ScanPattern { components },
                    filter_cel,
                    limit,
                    ..NodeScanRequest::default()
                },
            )
            .await
            .map_err(|e| ClientError::Internal {
                message: e.to_string(),
            })?;
        page.documents.into_iter().map(stored_to_doc).collect()
    }
}

fn stored_to_doc(d: strata_node::doc::StoredDocument) -> Result<Document, ClientError> {
    let tuple = decode_tuple(&d.key).map_err(|e| ClientError::Deserialization {
        message: e.to_string(),
    })?;
    let expires_at_micros = d.expires_at_micros();
    Ok(Document {
        key: tuple.0,
        encoded_key: d.key,
        json: d.json,
        version: DocVersion {
            epoch: d.version.epoch.0,
            position: d.version.position.0,
        },
        updated_at_micros: d.updated_at_micros,
        expires_at_micros,
    })
}
