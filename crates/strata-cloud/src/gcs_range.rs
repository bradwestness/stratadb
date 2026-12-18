use object_store::client::{HttpError, HttpErrorKind, HttpRequest, HttpResponse};
use thiserror::Error;

#[derive(Debug, Error)]
#[error("GCS decompressive transcoding ignored the requested byte range")]
pub(crate) struct TranscodedRange;

pub(crate) fn is_range_get(request: &HttpRequest) -> bool {
    request.method() == "GET" && request.headers().contains_key("range")
}

pub(crate) fn check_response(response: &HttpResponse) -> Result<(), HttpError> {
    let headers = response.headers();
    if response.status() == 200
        && headers
            .get("x-goog-stored-content-encoding")
            .is_some_and(|encoding| encoding.as_bytes().eq_ignore_ascii_case(b"gzip"))
        && !headers.contains_key("content-encoding")
    {
        // GCS serves the entire decompressed object. Drop the response before reading its body.
        return Err(HttpError::new(HttpErrorKind::Decode, TranscodedRange));
    }
    Ok(())
}
