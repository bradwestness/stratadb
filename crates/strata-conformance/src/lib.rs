//! Cross-language SDK conformance harness (`specs/conformance.md`).
//!
//! Provides:
//! - [`FaultProxy`] for intercepting Connect/HTTP-JSON traffic, rewriting `GetRouting`
//!   addresses through the proxy, and injecting faults (`DropConnection`, `DelayMs`,
//!   `InjectStatus`, `RewriteUnspecifiedEnum`).
//! - [`StdioRunner`] for spawning and driving thin external language runners over
//!   stdio JSON-lines.
//! - [`load_scenarios_from_dir`] for loading YAML conformance scenarios under
//!   `conformance/scenarios/`.
//! - [`ConformanceOrchestrator`] and cross-language parity verifiers.

pub mod grpc_proxy;
pub mod orchestrator;
pub mod parity;
pub mod protocol;
pub mod proxy;
pub mod scenario;

pub use grpc_proxy::GrpcFaultProxy;
pub use orchestrator::{ConformanceOrchestrator, ConformanceReport, ScenarioResult};
pub use parity::{
    canonical_key_vectors, hex_encode, verify_cross_language_crud,
    verify_cross_language_field_encryption, verify_field_naming_parity, verify_key_encoding_parity,
};
pub use protocol::{RunnerError, RunnerRequest, RunnerResponse, StdioRunner};
pub use proxy::{FaultController, FaultProxy, ProxyFault, ProxyStats};
pub use scenario::{Scenario, ScenarioExpect, ScenarioStep, load_scenarios_from_dir};
