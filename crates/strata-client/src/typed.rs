//! Strongly-typed generic [`TypedKeyspace<T>`] handle backed by `serde` JSON serialization.

use std::marker::PhantomData;

use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;
use strata_keys::{KeyElement, KeyPattern};

use crate::client::StrataClient;
use crate::error::ClientError;
use crate::types::{
    DeleteOptions, DeleteOutcome, DocVersion, Document, KeyspaceRef, PatchOp, PatchOptions,
    PatchOutcome, PutOptions, PutOutcome, QueryMetricsSummary, ReadMode, ScanOptions,
    parse_key_pattern_string,
};

/// Deserialized document returned by [`TypedKeyspace<T>`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypedDocument<T> {
    pub key: Vec<KeyElement>,
    pub value: T,
    pub version: DocVersion,
    pub updated_at_micros: i64,
    pub expires_at_micros: Option<i64>,
}

/// Deserialized page returned by [`TypedKeyspace::scan`].
#[derive(Clone, Debug)]
pub struct TypedScanPage<T> {
    pub documents: Vec<TypedDocument<T>>,
    pub next_page_token: Bytes,
    pub filter_errors: u64,
    pub metrics: Option<QueryMetricsSummary>,
}

/// Strongly-typed handle to a StrataDB keyspace serializing/deserializing `T` via `serde`.
#[derive(Clone)]
pub struct TypedKeyspace<T> {
    client: StrataClient,
    keyspace: KeyspaceRef,
    _marker: PhantomData<fn() -> T>,
}

impl<T> TypedKeyspace<T> {
    /// Creates a new [`TypedKeyspace<T>`] bound to `client` and `keyspace`.
    #[must_use]
    pub const fn new(client: StrataClient, keyspace: KeyspaceRef) -> Self {
        Self {
            client,
            keyspace,
            _marker: PhantomData,
        }
    }

    /// Returns the underlying qualified [`KeyspaceRef`].
    #[must_use]
    pub const fn keyspace(&self) -> &KeyspaceRef {
        &self.keyspace
    }

    /// Deletes a document by key.
    pub async fn delete(
        &self,
        key: &[KeyElement],
        options: DeleteOptions,
    ) -> Result<DeleteOutcome, ClientError> {
        self.client.delete(&self.keyspace, key, options).await
    }

    /// Patches a document atomically.
    pub async fn patch(
        &self,
        key: &[KeyElement],
        ops: &[PatchOp],
        options: PatchOptions,
    ) -> Result<PatchOutcome, ClientError> {
        self.client.patch(&self.keyspace, key, ops, options).await
    }
}

impl<T: Serialize> TypedKeyspace<T> {
    /// Serializes `value` as JSON and writes it via `Put`.
    pub async fn put(
        &self,
        key: &[KeyElement],
        value: &T,
        options: PutOptions,
    ) -> Result<PutOutcome, ClientError> {
        let json = serde_json::to_vec(value).map_err(|e| ClientError::InvalidRequest {
            message: format!("serialize {}: {e}", std::any::type_name::<T>()),
        })?;
        self.client
            .put(&self.keyspace, key, Bytes::from(json), options)
            .await
    }
}

impl<T: DeserializeOwned> TypedKeyspace<T> {
    /// Fetches and deserializes a document by key.
    pub async fn get(
        &self,
        key: &[KeyElement],
        consistency: Option<ReadMode>,
    ) -> Result<Option<TypedDocument<T>>, ClientError> {
        let Some(doc) = self.client.get(&self.keyspace, key, consistency).await? else {
            return Ok(None);
        };
        Ok(Some(typed_from_doc(doc)?))
    }

    /// Scans documents matching a colon-delimited pattern string (e.g. `"electronics:*"`).
    pub async fn scan_pattern(
        &self,
        pattern: &str,
        options: ScanOptions,
    ) -> Result<TypedScanPage<T>, ClientError> {
        let parsed = parse_key_pattern_string(pattern)?;
        self.scan(&parsed, options).await
    }

    /// Scans and deserializes documents matching `pattern`.
    pub async fn scan(
        &self,
        pattern: &KeyPattern,
        options: ScanOptions,
    ) -> Result<TypedScanPage<T>, ClientError> {
        let page = self.client.scan(&self.keyspace, pattern, options).await?;
        let mut docs = Vec::with_capacity(page.documents.len());
        for doc in page.documents {
            docs.push(typed_from_doc(doc)?);
        }
        Ok(TypedScanPage {
            documents: docs,
            next_page_token: page.next_page_token,
            filter_errors: page.filter_errors,
            metrics: page.metrics,
        })
    }
}

fn typed_from_doc<T: DeserializeOwned>(doc: Document) -> Result<TypedDocument<T>, ClientError> {
    let value = doc.deserialize::<T>()?;
    Ok(TypedDocument {
        key: doc.key,
        value,
        version: doc.version,
        updated_at_micros: doc.updated_at_micros,
        expires_at_micros: doc.expires_at_micros,
    })
}
