//! # taskgraph-rs
//! A NASA-grade, zero-deps, no_std DAG task orchestrator in Rust.
//!
//! Features:
//! - **Zero-Unsafe**: `#[forbid(unsafe_code)]` for maximum safety.
//! - **No-Std**: Fully compatible with embedded systems and bare-metal.
//! - **Scalable**: From 1KB RAM static graphs to dynamic allocation via feature tags.

#![cfg_attr(not(feature = "std"), no_std)]
#![forbid(unsafe_code)]

pub mod error;
pub mod core;
pub mod storage;
pub mod executor;
pub mod utils;

pub use crate::error::{TaskError, Result};
pub use crate::core::task::{Task, TaskStatus, TaskStore, TaskBody};
pub use crate::storage::static_store::StaticStore;

#[cfg(feature = "alloc")]
pub use crate::storage::dynamic_store::DynamicStore;

pub use crate::executor::sync::SyncExecutor;

#[cfg(feature = "async")]
pub use crate::executor::async_exec::AsyncExecutor;

pub use crate::core::scheduler::validate_graph;
pub use crate::core::events::{TaskEvent, TaskSubscriber};

/// The main entry point for creating a task graph.
pub struct TaskGraph<S: TaskStore> {
    storage: S,
}

impl<S: TaskStore> TaskGraph<S> {
    /// Create a new task graph with a specific storage backend.
    pub fn new(storage: S) -> Self {
        Self { storage }
    }

    /// Add a task to the graph.
    pub fn task(&mut self, task: Task, deps: &[usize]) -> Result<usize> {
        self.storage.add_task(task, deps)
    }

    /// Run the graph (Sync implementation).
    pub fn run_sync(&mut self) -> Result<()> {
        validate_graph(&mut self.storage)?;
        let mut executor = SyncExecutor::new(&mut self.storage);
        executor.run()
    }

    /// Run the graph (Async implementation).
    #[cfg(feature = "async")]
    pub async fn run_async(self) -> Result<()> 
    where S: Send + Sync + 'static
    {
        let mut storage = self.storage;
        validate_graph(&mut storage)?;
        let executor = AsyncExecutor::new(storage);
        executor.run().await
    }
}

/// Convenience type for a static task graph.
pub type StaticGraph<const N: usize> = TaskGraph<StaticStore<N>>;

#[cfg(feature = "alloc")]
/// Convenience type for a dynamic task graph.
pub type DynamicGraph = TaskGraph<DynamicStore>;
