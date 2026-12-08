//! Single-partition replicated log protocol: replica append/truncation (`A1`, `A2`),
//! owner group commit (`A3`, `A5`, `A6`), epoch recovery with barriers (`A4`), and
//! read-index reads (`I5`).

mod codec;
mod degraded;
mod degraded_recovery;
pub mod error;
pub mod owner;
mod probe;
mod quorum_recovery;
pub mod replica;
mod replica_log;
pub mod rpc;
mod transport;

pub use error::ReplError;
pub use owner::PartitionOwner;
pub use replica::ReplicaState;
pub use rpc::{
    AppendRequest, AppendResponse, DegradedSegment, LogRecord, MAX_ENTRIES_PER_RPC,
    MAX_LOG_RECORD_BYTES, MAX_REPL_RPC_BYTES, MAX_RPC_ENTRIES_WIRE_BYTES, METHOD_APPEND,
    METHOD_PROBE, METHOD_READ_INDEX, ProbeRequest, ProbeResponse, ReadIndexRequest,
    ReadIndexResponse, decode_rpc, degraded_segment_path, encode_rpc, estimated_entry_wire_bytes,
};
