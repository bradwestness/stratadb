//! Apache Iceberg v2 table metadata, Avro manifest/manifest-list encoders, and CAS object-store
//! committers.

pub mod avro;
pub mod catalog;
pub mod metadata;
pub mod parquet_catalog;
mod schema_evolution;
mod store_ops;
