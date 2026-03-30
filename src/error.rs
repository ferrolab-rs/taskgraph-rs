//! Error module for taskgraph-rs.
//! Fully compatible with `no_std`.

use core::fmt;

/// Main error type for taskgraph-rs.
#[derive(Debug, PartialEq, Eq)]
pub enum TaskError {
    /// A cycle was detected in the graph.
    CycleDetected,
    /// The graph has reached its maximum capacity.
    CapacityExceeded,
    /// A task execution failed.
    TaskExecutionFailed(&'static str),
    /// A task execution timed out.
    Timeout,
    /// Internal state error.
    InvalidState,
    /// A task panicked during execution (std only).
    Panic,
    /// Serialization/Deserialization error (Serde feature).
    PersistenceError,
}

impl fmt::Display for TaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CycleDetected => write!(f, "Cycle detected in DAG"),
            Self::CapacityExceeded => write!(f, "Graph capacity exceeded"),
            Self::TaskExecutionFailed(reason) => write!(f, "Task execution failed: {}", reason),
            Self::Timeout => write!(f, "Task timed out"),
            Self::InvalidState => write!(f, "Invalid internal state"),
            Self::Panic => write!(f, "Task panicked"),
            Self::PersistenceError => write!(f, "Persistence error"),
        }
    }
}

#[cfg(feature = "std")]
impl std::error::Error for TaskError {}

/// Result type used throughout the library.
pub type Result<T> = core::result::Result<T, TaskError>;
