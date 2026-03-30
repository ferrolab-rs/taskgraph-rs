//! Executors for task graphs.

pub mod sync;

#[cfg(feature = "async")]
pub mod async_exec;
