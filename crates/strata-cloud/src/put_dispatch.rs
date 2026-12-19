//! Hands a prepared vendor PUT request to the caller for guarded dispatch.
//! The dedicated PUT client disables redirects and retries so a guard covers one request.

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use object_store::client::{HttpClient, HttpError, HttpErrorKind, HttpRequest, HttpResponse};
use strata_substrate::{ObjectPath, PutAdmission, PutMode, StoreError, Stored};
use tokio::sync::oneshot;

use crate::CloudObjectStore;

mod transport;
pub(super) use transport::conditional_client;

#[derive(Clone)]
pub(super) struct ConditionalPut;

#[derive(Clone)]
struct Dispatch(Arc<Mutex<Option<oneshot::Sender<PreparedPut>>>>);

struct PreparedPut {
    client: HttpClient,
    request: HttpRequest,
    reply: oneshot::Sender<Result<HttpResponse, HttpError>>,
}

impl PreparedPut {
    fn enqueue(self) {
        tokio::spawn(async move {
            let response = self.client.execute(self.request).await;
            let _ = self.reply.send(response);
        });
    }
}

impl CloudObjectStore {
    pub(super) async fn write_admitted<A: PutAdmission>(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
        admission: A,
    ) -> Result<Stored, A::Error> {
        if !self.guarded_put {
            return Err(StoreError::Invalid("no guarded put support".into()).into());
        }
        let (prepare, prepared) = oneshot::channel();
        let write = self.write(path, body, mode, Some(self.token_req), |opts| {
            opts.extensions
                .insert(Dispatch(Arc::new(Mutex::new(Some(prepare)))));
        });
        let mut write = std::pin::pin!(write);
        // Poll the SDK until the transport has a complete request. Credential
        // resolution and other preparation can yield before reaching this point.
        let put = tokio::select! {
            biased;
            result = &mut write => return result.map_err(|error| match error {
                // Provider preparation can fail before it constructs the PUT.
                StoreError::Indeterminate(message) => StoreError::Unavailable(message).into(),
                error => error.into(),
            }),
            result = prepared => result.map_err(|_| StoreError::Unavailable(
                "cloud PUT preparation ended before dispatch".into()
            ))?,
        };
        admission.dispatch(|| put.enqueue())?;
        write.await.map_err(Into::into)
    }
}

pub(super) async fn execute(
    client: &HttpClient,
    conditional: &HttpClient,
    mut request: HttpRequest,
) -> Result<HttpResponse, HttpError> {
    let dispatch = request.extensions_mut().remove::<Dispatch>();
    let conditional_put = request
        .extensions_mut()
        .remove::<ConditionalPut>()
        .is_some();
    let client = if conditional_put || dispatch.is_some() {
        if request.method() != "PUT" {
            return Err(HttpError::new(
                HttpErrorKind::Request,
                std::io::Error::other("expected a prepared conditional PUT"),
            ));
        }
        conditional
    } else {
        client
    };
    let Some(dispatch) = dispatch else {
        return client.execute(request).await;
    };
    let prepare = dispatch
        .0
        .lock()
        .map_err(|_| dispatch_error())?
        .take()
        .ok_or_else(dispatch_error)?;
    let (reply, response) = oneshot::channel();
    prepare
        .send(PreparedPut {
            client: client.clone(),
            request,
            reply,
        })
        .map_err(|_| dispatch_error())?;
    response.await.map_err(|_| dispatch_error())?
}

fn dispatch_error() -> HttpError {
    HttpError::new(
        HttpErrorKind::Request,
        std::io::Error::other("guarded PUT dispatch channel closed"),
    )
}

#[cfg(test)]
mod tests;
