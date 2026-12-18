use bytes::BytesMut;
use futures::TryStreamExt;
use object_store::client::{HttpError, HttpErrorKind, HttpResponse};
use serde::Deserialize;
use thiserror::Error;

const MAX_ERROR_BYTES: usize = 16 * 1024;

#[derive(Debug, Error)]
#[error("S3 object must be restored from its archive storage tier before reading")]
pub(crate) struct OfflineObject;

#[derive(Deserialize)]
enum ErrorDocument {
    Error {
        #[serde(rename = "Code")]
        code: String,
    },
}

pub(crate) async fn check_forbidden(response: HttpResponse) -> Result<HttpResponse, HttpError> {
    let (parts, body) = response.into_parts();
    let mut stream = body.bytes_stream();
    let mut bytes = BytesMut::new();
    // Preserve the 403 on a truncated or oversized error response, and only
    // classify fully received XML with the exact S3 error code.
    loop {
        match stream.try_next().await {
            Ok(Some(chunk)) if chunk.len() <= MAX_ERROR_BYTES - bytes.len() => {
                bytes.extend_from_slice(&chunk);
            }
            Ok(None) => {
                if let Ok(ErrorDocument::Error { code }) = quick_xml::de::from_reader(&bytes[..])
                    && code == "InvalidObjectState"
                {
                    return Err(HttpError::new(HttpErrorKind::Decode, OfflineObject));
                }
                break;
            }
            Ok(Some(_)) | Err(_) => break,
        }
    }
    Ok(HttpResponse::from_parts(parts, bytes.freeze().into()))
}
