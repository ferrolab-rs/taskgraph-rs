//! Storage backend implementations.

pub mod static_store;

#[cfg(feature = "alloc")]
pub mod dynamic_store;
