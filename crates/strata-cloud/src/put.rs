//! Cloud conditional put encoding and error mapping.

use bytes::Bytes;
use object_store::{PutMode as ArrowPutMode, PutOptions, PutPayload};
use strata_substrate::{ObjectPath, PutMode, StoreError, Stored};

use crate::token::{TokenRequirement, decode_token, encode_token};
use crate::{CloudObjectStore, to_os_path};

impl CloudObjectStore {
    pub(super) async fn write(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
        receipt_requirement: Option<TokenRequirement>,
        configure: impl FnOnce(&mut PutOptions) + Send,
    ) -> Result<Stored, StoreError> {
        let os_path = to_os_path(path)?;
        let is_update = matches!(mode, PutMode::Update(_));
        let arrow_mode = match mode {
            PutMode::Create => ArrowPutMode::Create,
            PutMode::Update(token) => ArrowPutMode::Update(decode_token(&token, self.token_req)?),
        };
        let mut opts = object_store::PutOptions::from(arrow_mode);
        #[cfg(any(feature = "s3", feature = "azure", feature = "gcs"))]
        opts.extensions.insert(crate::put_dispatch::ConditionalPut);
        configure(&mut opts);
        let res = self
            .put_inner
            .put_opts(&os_path, PutPayload::from(body), opts)
            .await
            .map_err(|e| (self.put_error)(path, is_update, e))?;
        if let Some(requirement) = receipt_requirement {
            requirement
                .validate(
                    res.e_tag.as_deref().unwrap_or_default(),
                    res.version.as_deref().unwrap_or_default(),
                )
                .map_err(|err| {
                    StoreError::Indeterminate(format!("unusable PUT receipt for {path}: {err}"))
                })?;
        }
        Ok(Stored {
            token: encode_token(res.e_tag, res.version),
            server_time: None,
        })
    }
}
