use bytes::Bytes;
use futures::TryStreamExt;
use object_store::GetResult;
use strata_substrate::{ByteRange, ObjectPath, StoreError};

use crate::read::ReadErrorMapper;

pub(crate) async fn collect(
    path: &ObjectPath,
    requested: ByteRange,
    result: GetResult,
    map_error: ReadErrorMapper,
) -> Result<Bytes, StoreError> {
    let corrupt = |reason: &str| StoreError::Corrupt {
        path: path.clone(),
        reason: reason.into(),
    };
    let end = requested.end.min(result.meta.size);
    if result.range != (requested.start..end) || end < requested.start {
        return Err(corrupt("response range does not match the requested range"));
    }
    let expected = usize::try_from(end - requested.start)
        .map_err(|_| StoreError::Invalid("response range cannot fit into memory".into()))?;
    let mut stream = result.into_stream();
    let mut bytes = Vec::new();
    while let Some(chunk) = stream
        .try_next()
        .await
        .map_err(|err| map_error(path, err))?
    {
        if chunk.len() > expected - bytes.len() {
            return Err(corrupt("response body exceeds the declared byte range"));
        }
        let needed = bytes.len() + chunk.len();
        if needed > bytes.capacity() {
            let capacity = needed.max(bytes.capacity().saturating_mul(2)).min(expected);
            bytes
                .try_reserve_exact(capacity - bytes.len())
                .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() != expected {
        return Err(StoreError::Unavailable(format!(
            "response body ended before the declared byte range for {path}"
        )));
    }
    Ok(Bytes::from(bytes))
}
