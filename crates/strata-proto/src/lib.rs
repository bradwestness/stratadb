//! Protobuf and gRPC wire contracts for StrataDB (`strata.peer.v1` and `strata.v1`).
//!
//! Built completely in pure Rust via `protox` so no system `protoc` binary is required.
//! Disable default features (`default-features = false`) to depend only on `prost` message
//! types without pulling in `tonic` HTTP/2 transport crates.

pub mod error;
pub mod peer_codec;
mod peer_validate;
pub mod validate;
mod validate_admin;
mod validate_types;

pub use error::ProtoError;

/// Encoded protobuf `FileDescriptorSet` covering `strata.peer.v1` and `strata.v1`,
/// suitable for gRPC server reflection and runtime contract introspection.
pub const FILE_DESCRIPTOR_SET: &[u8] =
    include_bytes!(concat!(env!("OUT_DIR"), "/strata_descriptor.bin"));

/// Generated peer replication protobuf and gRPC types (`strata.peer.v1`).
pub mod peer {
    #[allow(
        clippy::all,
        clippy::pedantic,
        clippy::cognitive_complexity,
        missing_docs
    )]
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/strata.peer.v1.rs"));
    }
}

/// Generated client data, change-feed, and control-plane protobuf and gRPC types (`strata.v1`).
#[allow(
    clippy::all,
    clippy::pedantic,
    clippy::cognitive_complexity,
    missing_docs
)]
pub mod v1 {
    include!(concat!(env!("OUT_DIR"), "/strata.v1.rs"));
}

/// Generated conformance test-control protobuf and gRPC types (`strata.testing.v1`).
pub mod testing {
    #[allow(
        clippy::all,
        clippy::pedantic,
        clippy::cognitive_complexity,
        missing_docs
    )]
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/strata.testing.v1.rs"));
    }
}

/// Maximum encoded size of a structured `strata.v1.ErrorDetail` payload (64 KiB).
pub const MAX_ERROR_DETAIL_BYTES: usize = 64 * 1024;

/// Encodes a [`v1::ErrorDetail`] envelope for attachment to `tonic::Status::with_details`.
#[must_use]
pub fn encode_error_detail(detail: &v1::ErrorDetail) -> bytes::Bytes {
    use prost::Message;
    bytes::Bytes::from(detail.encode_to_vec())
}

/// Decodes a [`v1::ErrorDetail`] envelope from `tonic::Status::details()` bytes.
pub fn decode_error_detail(raw: &[u8]) -> Result<v1::ErrorDetail, ProtoError> {
    peer_codec::decode_bounded(raw, "error_detail", MAX_ERROR_DETAIL_BYTES)
}
