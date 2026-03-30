//! Static storage implementation for taskgraph-rs.
//! Uses a fixed-size array with constant generics.

use crate::error::{Result, TaskError};
use crate::core::task::{Task, TaskStore, TaskStatus};

/// Storage backed by a fixed-size array.
pub struct StaticStore<const N: usize> {
    tasks: [Option<Task>; N],
    edges: [u64; N],
    count: usize,
}

impl<const N: usize> StaticStore<N> {
    /// Create a new static store.
    pub const fn new() -> Result<Self> {
        if N > 64 {
            return Err(TaskError::CapacityExceeded);
        }
        const NONE_TASK: Option<Task> = None;
        Ok(Self {
            tasks: [NONE_TASK; N],
            edges: [0; N],
            count: 0,
        })
    }
}

use core::sync::atomic::Ordering;

impl<const N: usize> TaskStore for StaticStore<N> {
    fn add_task(&mut self, mut task: Task, deps: &[usize]) -> Result<usize> {
        if self.count >= N {
            return Err(TaskError::CapacityExceeded);
        }

        let id = self.count;
        task.remaining_deps.store(deps.len(), Ordering::SeqCst);
        task.initial_deps = deps.len();
        
        // Populate adjacency list (backwards for incoming, but we want outgoing)
        // Wait, deps are incoming. We want to know WHO depends on id.
        // So for each d in deps, we add id to edges[d].
        for &d in deps {
            if d >= self.count {
                return Err(TaskError::InvalidState);
            }
            // completed task 'd' unlocks 'id'
            self.edges[d] |= 1 << id;
        }

        self.tasks[id] = Some(task);
        self.count += 1;
        Ok(id)
    }

    fn get_successors(&self, id: usize) -> u64 {
        if id < N {
            self.edges[id]
        } else {
            0
        }
    }

    fn get_task(&self, id: usize) -> Option<&Task> {
        if id < self.count {
            self.tasks[id].as_ref()
        } else {
            None
        }
    }

    fn get_task_mut(&mut self, id: usize) -> Option<&mut Task> {
        if id < self.count {
            self.tasks[id].as_mut()
        } else {
            None
        }
    }

    fn update_status(&mut self, id: usize, status: TaskStatus) -> Result<()> {
        let task = self.get_task_mut(id).ok_or(TaskError::InvalidState)?;
        task.status = status;
        Ok(())
    }

    fn task_count(&self) -> usize {
        self.count
    }
}

impl<const N: usize> Default for StaticStore<N> {
    fn default() -> Self {
        Self::new().expect("StaticStore capacity exceeded limit (64)")
    }
}
