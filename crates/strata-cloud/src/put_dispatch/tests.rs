use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use object_store::ClientOptions;
use object_store::client::HttpConnector;
use strata_substrate::{ObjectStore, Redundancy, UnguardedPut};

use super::*;
use crate::object_listing::ListPageConnector;
use crate::token::encode_token;

#[derive(Clone, Debug)]
struct Connector {
    format: ListPageConnector,
    outbound: Arc<AtomicUsize>,
}

impl HttpConnector for Connector {
    fn connect(&self, _options: &ClientOptions) -> object_store::Result<HttpClient> {
        let client = HttpClient::new(self.clone());
        Ok(self.format.wrap(client.clone(), client))
    }
}

#[async_trait]
impl object_store::client::HttpService for Connector {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        self.outbound.fetch_add(1, Ordering::SeqCst);
        assert_eq!(request.method(), "PUT");
        let mut response = HttpResponse::new(Bytes::new().into());
        response
            .headers_mut()
            .insert("etag", "\"new\"".parse().unwrap());
        response
            .headers_mut()
            .insert("x-goog-generation", "2".parse().unwrap());
        Ok(response)
    }
}

struct Deny;

impl PutAdmission for Deny {
    type Error = StoreError;

    fn dispatch<T>(self, _submit: impl FnOnce() -> T) -> Result<T, StoreError> {
        Err(StoreError::Invalid("write denied by local guard".into()))
    }
}

async fn verify_dispatch(mut store: CloudObjectStore, outbound: &AtomicUsize) {
    store.guarded_put = true;
    let path = ObjectPath::parse("manifests/current").unwrap();
    for mode in [
        PutMode::Create,
        PutMode::Update(encode_token(Some("\"previous\"".into()), Some("1".into()))),
    ] {
        let before = outbound.load(Ordering::SeqCst);
        assert!(matches!(
            store.put_admitted(&path, Bytes::new(), mode.clone(), Deny).await,
            Err(StoreError::Invalid(message)) if message == "write denied by local guard"
        ));
        assert_eq!(outbound.load(Ordering::SeqCst), before);
        store
            .put_admitted(&path, Bytes::new(), mode, UnguardedPut)
            .await
            .unwrap();
        assert_eq!(outbound.load(Ordering::SeqCst), before + 1);
    }
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn s3_checks_admission_before_sending_the_conditional_request() {
    use object_store::aws::{AmazonS3Builder, S3ConditionalPut};

    let outbound = Arc::default();
    let builder = AmazonS3Builder::new()
        .with_bucket_name("test-bucket")
        .with_region("us-east-1")
        .with_skip_signature(true)
        .with_conditional_put(S3ConditionalPut::ETagMatch)
        .with_http_connector(Connector {
            format: ListPageConnector::S3,
            outbound: Arc::clone(&outbound),
        });
    let store = crate::builder::build_s3_from_builder(builder, Redundancy::MultiZone).unwrap();
    verify_dispatch(store, &outbound).await;
}

#[cfg(feature = "azure")]
#[tokio::test]
async fn azure_checks_admission_before_sending_the_conditional_request() {
    let outbound = Arc::default();
    let builder = object_store::azure::MicrosoftAzureBuilder::new()
        .with_account("testaccount")
        .with_container_name("test-container")
        .with_skip_signature(true)
        .with_http_connector(Connector {
            format: ListPageConnector::AZURE,
            outbound: Arc::clone(&outbound),
        });
    let store = crate::builder::build_azure_from_builder(builder, Redundancy::MultiZone).unwrap();
    verify_dispatch(store, &outbound).await;
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn gcs_checks_admission_before_sending_the_conditional_request() {
    let outbound = Arc::default();
    let builder = object_store::gcp::GoogleCloudStorageBuilder::new()
        .with_bucket_name("test-bucket")
        .with_bearer_token("test-token")
        .with_http_connector(Connector {
            format: ListPageConnector::GCS,
            outbound: Arc::clone(&outbound),
        });
    let store = crate::builder::build_gcs_from_builder(builder, Redundancy::MultiZone).unwrap();
    verify_dispatch(store, &outbound).await;
}
