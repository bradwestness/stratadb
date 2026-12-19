//! Provider-native immediate object listing without Arrow's eager path conversion.

use std::num::NonZeroUsize;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures::TryStreamExt;
use object_store::ClientOptions;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpResponseBody, HttpService,
    ReqwestConnector,
};
use object_store::list::PaginatedListOptions;
use strata_substrate::{ChildObjectPage, ObjectPath, StoreError};
use thiserror::Error;

use crate::CloudListStore;
use crate::error::map_list_error;

mod decode;

// A page has at most 1,000 names, with room for escaping and provider metadata.
const MAX_PAGE_ENTRIES: usize = 1_000;
const MAX_PAGE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone)]
struct ImmediateObjects;

#[derive(Clone)]
struct ProviderBody(Arc<HttpResponseBody>);

#[derive(Clone, Copy, Debug)]
pub(crate) struct ListPageConnector {
    empty_page: &'static str,
    #[cfg(feature = "s3")]
    s3: bool,
    #[cfg(feature = "gcs")]
    gcs: bool,
}

impl ListPageConnector {
    #[cfg(feature = "s3")]
    pub(crate) const S3: Self = Self {
        empty_page: "<ListBucketResult/>",
        s3: true,
        #[cfg(feature = "gcs")]
        gcs: false,
    };
    #[cfg(feature = "gcs")]
    pub(crate) const GCS: Self = Self {
        empty_page: "<ListBucketResult/>",
        #[cfg(feature = "s3")]
        s3: false,
        gcs: true,
    };
    #[cfg(feature = "azure")]
    pub(crate) const AZURE: Self = Self {
        empty_page: "<EnumerationResults><Blobs/></EnumerationResults>",
        #[cfg(feature = "s3")]
        s3: false,
        #[cfg(feature = "gcs")]
        gcs: false,
    };
}

impl ListPageConnector {
    pub(super) fn wrap(self, inner: HttpClient, conditional: HttpClient) -> HttpClient {
        HttpClient::new(ListPageService {
            inner,
            conditional,
            format: self,
        })
    }
}

impl HttpConnector for ListPageConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(self.wrap(
            ReqwestConnector::default().connect(options)?,
            crate::put_dispatch::conditional_client(options)?,
        ))
    }
}

#[derive(Debug)]
struct ListPageService {
    inner: HttpClient,
    conditional: HttpClient,
    format: ListPageConnector,
}

#[async_trait]
impl HttpService for ListPageService {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let immediate_objects = request.extensions().get::<ImmediateObjects>().is_some();
        #[cfg(feature = "s3")]
        let s3_get = self.format.s3 && !immediate_objects && request.method() == "GET";
        #[cfg(feature = "gcs")]
        let ranged_gcs_get = self.format.gcs && crate::gcs_range::is_range_get(&request);
        let response =
            crate::put_dispatch::execute(&self.inner, &self.conditional, request).await?;
        #[cfg(feature = "s3")]
        if s3_get && response.status() == 403 {
            return crate::s3_read::check_forbidden(response).await;
        }
        #[cfg(feature = "gcs")]
        if ranged_gcs_get {
            crate::gcs_range::check_response(&response)?;
        }
        if !immediate_objects {
            return Ok(response);
        }

        let (mut parts, body) = response.into_parts();
        if !parts.status.is_success() {
            // Arrow uses the status for retries and buffers terminal error bodies in full.
            // Listing errors need only the status and headers.
            return Ok(HttpResponse::from_parts(parts, Bytes::new().into()));
        }

        // Arrow propagates these response extensions after decoding the page. Give its
        // decoder an empty document and keep the untouched body for the names-only decoder.
        parts.extensions.insert(ProviderBody(Arc::new(body)));
        let empty_page = Bytes::from_static(self.format.empty_page.as_bytes());
        Ok(HttpResponse::from_parts(parts, empty_page.into()))
    }
}

pub(crate) async fn list_page(
    store: &dyn CloudListStore,
    prefix: &ObjectPath,
    continuation: Option<&str>,
    limit: NonZeroUsize,
) -> Result<ChildObjectPage, StoreError> {
    let directory = format!("{prefix}/");
    let max_keys = limit.get().min(MAX_PAGE_ENTRIES);
    let mut options = PaginatedListOptions {
        delimiter: Some("/".into()),
        max_keys: Some(max_keys),
        page_token: continuation.map(str::to_owned),
        ..PaginatedListOptions::default()
    };
    options.extensions.insert(ImmediateObjects);
    let mut page = store
        .list_paginated(Some(&directory), options)
        .await
        .map_err(map_list_error)?;
    let body = page
        .result
        .extensions
        .remove::<ProviderBody>()
        .and_then(|body| Arc::into_inner(body.0))
        .ok_or(ListPageError::MissingBody)?;
    let bytes = read_body(body).await?;
    decode::page(&bytes, prefix, max_keys).map_err(StoreError::from)
}

async fn read_body(body: HttpResponseBody) -> Result<BytesMut, ListPageError> {
    let mut bytes = BytesMut::new();
    let mut stream = body.bytes_stream();
    while let Some(chunk) = stream.try_next().await.map_err(ListPageError::Body)? {
        if chunk.len() > MAX_PAGE_BYTES - bytes.len() {
            return Err(ListPageError::PageBytes);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[derive(Debug, Error)]
enum ListPageError {
    #[error("object listing did not return the provider response body")]
    MissingBody,
    #[error("could not read the object listing response: {0}")]
    Body(#[source] HttpError),
    #[error("invalid object listing XML: {0}")]
    Xml(#[from] quick_xml::DeError),
    #[error("object listing XML exceeds its nesting limit")]
    XmlDepth,
    #[error("object listing page exceeds its byte limit")]
    PageBytes,
    #[error("object listing page exceeds its requested entry limit")]
    PageEntries,
    #[cfg(any(feature = "s3", feature = "gcs"))]
    #[error("truncated object listing page has no continuation")]
    MissingContinuation,
}

impl From<ListPageError> for StoreError {
    fn from(error: ListPageError) -> Self {
        match error {
            ListPageError::Body(_) | ListPageError::Xml(_) => Self::Unavailable(error.to_string()),
            _ => Self::Invalid(error.to_string()),
        }
    }
}
