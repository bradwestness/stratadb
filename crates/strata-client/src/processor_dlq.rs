//! Live `{ks}.deadletter.{consumer}` persistence and paginated dead-letter replay helpers
//! for [`crate::LiveFeedProcessor`].

use bytes::Bytes;
use strata_keys::{KeyElement, KeyPattern};

use crate::client::StrataClient;
use crate::error::ClientError;
use crate::processor::PoisonChange;
use crate::types::{DeleteOptions, Document, KeyspaceRef, PutOptions, ScanOptions};

/// Persists a [`PoisonChange`] into `{ks}.deadletter.{consumer}` with its canonical idempotency key.
pub(crate) async fn persist_dead_letter_doc(
    client: &StrataClient,
    dl_ks: &KeyspaceRef,
    poison: &PoisonChange,
) -> Result<(), ClientError> {
    let key = vec![
        KeyElement::String(poison.source_key_hex.clone()),
        KeyElement::Int64(i64::try_from(poison.position).unwrap_or(i64::MAX)),
        KeyElement::Int64(i64::from(poison.op_index)),
    ];
    let body = serde_json::to_vec(poison).map_err(|e| ClientError::InvalidRequest {
        message: format!("serialize PoisonChange: {e}"),
    })?;
    let opts = PutOptions {
        idempotency_key: Some(poison.idempotency_key.clone()),
        ..PutOptions::default()
    };
    let _ = client.put(dl_ks, &key, Bytes::from(body), opts).await?;
    Ok(())
}

/// Scans all pages of `{ks}.deadletter.{consumer}`, invokes `handler` per record, deletes
/// succeeded records with `if_version`, or increments `attempts` on failed records.
pub(crate) async fn replay_dead_letters_paginated<F>(
    client: &StrataClient,
    dl_ks: &KeyspaceRef,
    mut handler: F,
) -> Result<(usize, usize), ClientError>
where
    F: FnMut(&PoisonChange) -> Result<(), String>,
{
    let pattern = KeyPattern::default().any().any().any();
    let (mut succeeded, mut failed, mut page_token) = (0usize, 0usize, Bytes::new());
    loop {
        let opts = ScanOptions {
            page_token: page_token.clone(),
            ..ScanOptions::default()
        };
        let page = client.scan(dl_ks, &pattern, opts).await?;
        for doc in page.documents {
            match replay_single_doc(client, dl_ks, doc, &mut handler).await? {
                Some(true) => succeeded += 1,
                Some(false) => failed += 1,
                None => {}
            }
        }
        if page.next_page_token.is_empty() || page.next_page_token == page_token {
            break;
        }
        page_token = page.next_page_token;
    }
    Ok((succeeded, failed))
}

async fn replay_single_doc<F>(
    client: &StrataClient,
    dl_ks: &KeyspaceRef,
    doc: Document,
    handler: &mut F,
) -> Result<Option<bool>, ClientError>
where
    F: FnMut(&PoisonChange) -> Result<(), String>,
{
    let mut poison: PoisonChange = doc.deserialize()?;
    match handler(&poison) {
        Ok(()) => {
            let opts = DeleteOptions {
                if_version: Some(doc.version),
                ..DeleteOptions::default()
            };
            match client.delete(dl_ks, &doc.key, opts).await {
                Ok(_) => Ok(Some(true)),
                Err(ClientError::VersionConflict { .. } | ClientError::DocumentNotFound { .. }) => {
                    Ok(None)
                }
                Err(err) => Err(err),
            }
        }
        Err(msg) => {
            poison.attempts = poison.attempts.saturating_add(1);
            poison.error_message = msg;
            let body = serde_json::to_vec(&poison).map_err(|e| ClientError::InvalidRequest {
                message: format!("serialize PoisonChange: {e}"),
            })?;
            let opts = PutOptions {
                if_version: Some(doc.version),
                ..PutOptions::default()
            };
            match client.put(dl_ks, &doc.key, Bytes::from(body), opts).await {
                Ok(_) => Ok(Some(false)),
                Err(ClientError::VersionConflict { .. } | ClientError::DocumentNotFound { .. }) => {
                    Ok(None)
                }
                Err(err) => Err(err),
            }
        }
    }
}
