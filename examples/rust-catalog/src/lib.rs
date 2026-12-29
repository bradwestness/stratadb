//! Interactive MASH-stack catalog & inventory-hold example showcasing StrataDB's
//! hierarchical tuple keys, skip-scan + CEL filters, atomic JSON Patch preconditions,
//! TTL holds, and pull change feed with delete/expiry tombstones.

pub mod catalog;
pub mod feed_worker;
pub mod models;
pub mod web;
