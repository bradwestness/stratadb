//! Object and range reads shared by the direct and readback paths.

use bytes::Bytes;
use object_store::{Error as OsError, GetOptions, GetRange, ObjectStoreExt};
use strata_substrate::{ByteRange, Object, ObjectMeta, ObjectPath, StoreError};

use crate::token::encode_token;
use crate::{CloudObjectStore, meta_wall_time, range_body, to_os_path};

pub(crate) type ReadErrorMapper = fn(&ObjectPath, OsError) -> StoreError;

impl CloudObjectStore {
    pub(super) async fn read_object(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
        map_error: ReadErrorMapper,
    ) -> Result<Object, StoreError> {
        let os_path = to_os_path(path)?;
        if let Some(ref r) = range
            && r.start >= r.end
        {
            let meta = self.read_head(path, map_error).await?;
            return Ok(Object {
                bytes: Bytes::new(),
                token: meta.token,
                server_time: meta.server_time,
            });
        }
        let opts = GetOptions {
            range: range.clone().map(GetRange::Bounded),
            ..GetOptions::default()
        };
        let res = match self.inner.get_opts(&os_path, opts).await {
            Ok(res) => res,
            Err(err) => {
                let generic = matches!(err, OsError::Generic { .. });
                let error = map_error(path, err);
                if let Some(ref r) = range
                    && generic
                    && matches!(error, StoreError::Unavailable(_))
                {
                    match self.read_head(path, map_error).await {
                        Ok(meta) if r.start >= meta.size => {
                            return Ok(Object {
                                bytes: Bytes::new(),
                                token: meta.token,
                                server_time: meta.server_time,
                            });
                        }
                        Err(StoreError::NotFound(p)) => return Err(StoreError::NotFound(p)),
                        Ok(_) | Err(_) => {}
                    }
                }
                return Err(error);
            }
        };
        let token = encode_token(res.meta.e_tag.clone(), res.meta.version.clone());
        let server_time = meta_wall_time(&res.meta);
        let bytes = match range {
            Some(requested) => range_body::collect(path, requested, res, map_error).await?,
            None => res.bytes().await.map_err(|e| map_error(path, e))?,
        };
        Ok(Object {
            bytes,
            token,
            server_time,
        })
    }

    pub(super) async fn read_head(
        &self,
        path: &ObjectPath,
        map_error: ReadErrorMapper,
    ) -> Result<ObjectMeta, StoreError> {
        let os_path = to_os_path(path)?;
        let meta = self
            .inner
            .head(&os_path)
            .await
            .map_err(|e| map_error(path, e))?;
        Ok(ObjectMeta {
            path: path.clone(),
            size: meta.size,
            token: encode_token(meta.e_tag.clone(), meta.version.clone()),
            server_time: meta_wall_time(&meta),
        })
    }
}
