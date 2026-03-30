//! Task definitions and storage traits.
//! Handles both static function pointers and dynamic closures.

use crate::error::Result;
use core::time::Duration;

#[cfg(feature = "alloc")]
extern crate alloc;
#[cfg(feature = "alloc")]
use alloc::boxed::Box;

#[cfg(feature = "alloc")]
use core::pin::Pin;
#[cfg(feature = "alloc")]
use core::future::Future;

/// Status of a task in the graph.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskStatus {
    Pending,
    Running,
    Completed,
    Failed,
    Retrying,
}

/// Type alias for async task logic to reduce complexity.
#[cfg(all(feature = "alloc", feature = "async"))]
pub type AsyncTask = Box<dyn Fn() -> Pin<Box<dyn Future<Output = Result<()>> + Send>> + Send + Sync>;

/// The body of a task.
/// In `no_std` without `alloc`, only `fn()` pointers are supported.
/// With `alloc`, `Box<dyn Fn() -> Result<()>>` is supported for closures.
/// With `async`, `Box<dyn Fn() -> Pin<Box<dyn Future>>>` is supported for async tasks.
pub enum TaskBody {
    /// Static function pointer (no capture).
    Static(fn() -> Result<()>),
    /// Dynamic closure with capture.
    #[cfg(feature = "alloc")]
    Dynamic(Box<dyn Fn() -> Result<()> + Send + Sync>),
    /// Async task (requires alloc and async).
    #[cfg(all(feature = "alloc", feature = "async"))]
    Async(AsyncTask),
}

/// A task in the DAG.
pub struct Task {
    /// Human-readable name of the task.
    pub name: &'static str,
    /// The executable logic.
    pub body: TaskBody,
    /// Number of retries allowed.
    pub retries: u32,
    /// Timeout duration.
    pub timeout: Option<Duration>,
    /// Current execution status.
    pub status: TaskStatus,
    /// Number of remaining dependencies before this task can run.
    pub remaining_deps: core::sync::atomic::AtomicUsize,
    /// Initial number of dependencies.
    pub initial_deps: usize,
    /// Current number of retries attempted.
    pub current_retry: core::sync::atomic::AtomicU32,
}

impl Task {
    /// Create a new static task.
    pub fn new_static(name: &'static str, body: fn() -> Result<()>) -> Self {
        Self {
            name,
            body: TaskBody::Static(body),
            retries: 0,
            timeout: None,
            status: TaskStatus::Pending,
            remaining_deps: core::sync::atomic::AtomicUsize::new(0),
            initial_deps: 0,
            current_retry: core::sync::atomic::AtomicU32::new(0),
        }
    }

    /// Create a new dynamic task (requires `alloc`).
    #[cfg(feature = "alloc")]
    pub fn new_dynamic<F>(name: &'static str, body: F) -> Self 
    where F: Fn() -> Result<()> + Send + Sync + 'static
    {
        Self {
            name,
            body: TaskBody::Dynamic(Box::new(body)),
            retries: 0,
            timeout: None,
            status: TaskStatus::Pending,
            remaining_deps: core::sync::atomic::AtomicUsize::new(0),
            initial_deps: 0,
            current_retry: core::sync::atomic::AtomicU32::new(0),
        }
    }

    /// Create a new async task (requires alloc and async).
    #[cfg(all(feature = "alloc", feature = "async"))]
    pub fn new_async<F>(name: &'static str, body: F) -> Self 
    where F: Fn() -> Pin<Box<dyn Future<Output = Result<()>> + Send>> + Send + Sync + 'static
    {
        Self {
            name,
            body: TaskBody::Async(Box::new(body)),
            retries: 0,
            timeout: None,
            status: TaskStatus::Pending,
            remaining_deps: core::sync::atomic::AtomicUsize::new(0),
            initial_deps: 0,
            current_retry: core::sync::atomic::AtomicU32::new(0),
        }
    }

    /// Set the number of retries for this task.
    pub fn with_retries(mut self, retries: u32) -> Self {
        self.retries = retries;
        self
    }

    /// Set a timeout for this task.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
}

/// Interface for task storage backends.
pub trait TaskStore {
    /// Add a task to the storage.
    fn add_task(&mut self, task: Task, deps: &[usize]) -> Result<usize>;
    /// Get tasks that depend on this one (outgoing edges).
    fn get_successors(&self, id: usize) -> u64;
    /// Get a task by its ID.
    fn get_task(&self, id: usize) -> Option<&Task>;
    /// Mutably get a task by its ID.
    fn get_task_mut(&mut self, id: usize) -> Option<&mut Task>;
    /// Update the status of a task.
    fn update_status(&mut self, id: usize, status: TaskStatus) -> Result<()>;
    /// Get the total number of tasks.
    fn task_count(&self) -> usize;
}
