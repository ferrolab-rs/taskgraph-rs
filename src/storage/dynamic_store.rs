//! Dynamic storage implementation for taskgraph-rs.
//! Requires `alloc` feature (Vec).

#[cfg(feature = "alloc")]
extern crate alloc;
#[cfg(feature = "alloc")]
use alloc::vec::Vec;

use crate::error::{Result, TaskError};
use crate::core::task::{Task, TaskStore, TaskStatus};

/// Storage backed by a Vec (Dynamic capacity).
#[cfg(feature = "alloc")]
pub struct DynamicStore {
    tasks: Vec<Task>,
    edges: Vec<u64>,
}

#[cfg(feature = "alloc")]
impl DynamicStore {
    /// Create a new dynamic store.
    pub fn new() -> Self {
        Self {
            tasks: Vec::new(),
            edges: Vec::new(),
        }
    }
}

#[cfg(feature = "alloc")]
use core::sync::atomic::Ordering;

#[cfg(feature = "alloc")]
impl TaskStore for DynamicStore {
    fn add_task(&mut self, mut task: Task, deps: &[usize]) -> Result<usize> {
        let id = self.tasks.len();
        if id >= 64 {
            return Err(TaskError::InvalidState);
        }
        task.remaining_deps.store(deps.len(), Ordering::SeqCst);
        task.initial_deps = deps.len();
        
        for &d in deps {
            if d >= self.edges.len() {
                return Err(TaskError::InvalidState);
            }
            self.edges[d] |= 1 << id;
        }

        self.tasks.push(task);
        self.edges.push(0);
        Ok(id)
    }

    fn get_successors(&self, id: usize) -> u64 {
        self.edges.get(id).copied().unwrap_or(0)
    }

    fn get_task(&self, id: usize) -> Option<&Task> {
        self.tasks.get(id)
    }

    fn get_task_mut(&mut self, id: usize) -> Option<&mut Task> {
        self.tasks.get_mut(id)
    }

    fn update_status(&mut self, id: usize, status: TaskStatus) -> Result<()> {
        let task = self.get_task_mut(id).ok_or(TaskError::InvalidState)?;
        task.status = status;
        Ok(())
    }

    fn task_count(&self) -> usize {
        self.tasks.len()
    }
}

#[cfg(feature = "alloc")]
impl Default for DynamicStore {
    fn default() -> Self {
        Self::new()
    }
}
