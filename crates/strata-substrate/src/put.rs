//! Admission at the object-store write dispatch boundary.

use crate::StoreError;

/// Controls the synchronous handoff of a prepared object write.
pub trait PutAdmission: Send {
    type Error: From<StoreError> + Send;

    /// Checks admission and runs `submit` while the check still holds.
    ///
    /// # Errors
    /// Returns the admission error without submitting the write if admission is denied.
    fn dispatch<T>(self, submit: impl FnOnce() -> T) -> Result<T, Self::Error>;
}

/// Admission for a write that needs no additional local guard.
pub struct UnguardedPut;

impl PutAdmission for UnguardedPut {
    type Error = StoreError;

    fn dispatch<T>(self, submit: impl FnOnce() -> T) -> Result<T, Self::Error> {
        Ok(submit())
    }
}
