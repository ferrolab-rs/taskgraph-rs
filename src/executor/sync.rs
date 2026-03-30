//! Synchronous executor for task graphs.
//! Executes tasks sequentially according to the DAG order.

use crate::error::{Result, TaskError};
use crate::core::task::{TaskStore, TaskStatus, TaskBody};
use core::sync::atomic::Ordering;

/// Synchronous runner for a task graph.
pub struct SyncExecutor<'a, S: TaskStore> {
    storage: &'a mut S,
}

impl<'a, S: TaskStore> SyncExecutor<'a, S> {
    /// Create a new synchronous executor.
    pub fn new(storage: &'a mut S) -> Self {
        Self { storage }
    }

    /// Run the graph until completion or first error.
    pub fn run(&mut self) -> Result<()> {
        let count = self.storage.task_count();
        let mut completed_count = 0;

        while completed_count < count {
            let mut made_progress = false;

            for i in 0..count {
                let (ready, to_run) = {
                    if let Some(task) = self.storage.get_task(i) {
                        (
                            task.remaining_deps.load(Ordering::SeqCst) == 0,
                            task.status == TaskStatus::Pending || task.status == TaskStatus::Retrying
                        )
                    } else {
                        (false, false)
                    }
                };

                if ready && to_run {
                    // Start task
                    self.storage.update_status(i, TaskStatus::Running)?;
                    
                    // Execute task logic
                    let res = self.execute_task(i);
                    
                    match res {
                        Ok(()) => {
                            self.storage.update_status(i, TaskStatus::Completed)?;
                            completed_count += 1;
                            made_progress = true;
                            
                            // Propagate completion (decrement dependents)
                            self.propagate_completion(i)?;
                        }
                        Err(e) => {
                            self.handle_failure(i, e)?;
                            made_progress = true; // Retry counts as progress for the loop
                        }
                    }
                }
            }

            if !made_progress && completed_count < count {
                // If we didn't finish but no progress was made, it means there's a problem.
                // Normally validate_graph catches cycles, but let's be safe.
                return Err(TaskError::InvalidState);
            }
        }

        Ok(())
    }

    /// Internal: Execute a specific task based on its ID.
    fn execute_task(&self, id: usize) -> Result<()> {
        let task = self.storage.get_task(id).ok_or(TaskError::InvalidState)?;

        #[cfg(feature = "std")]
        {
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                match &task.body {
                    TaskBody::Static(f) => f(),
                    #[cfg(feature = "alloc")]
                    TaskBody::Dynamic(f) => f(),
                    #[cfg(all(feature = "alloc", feature = "async"))]
                    TaskBody::Async(_) => Err(crate::error::TaskError::InvalidState),
                }
            }));

            match res {
                Ok(inner_res) => inner_res,
                Err(_) => Err(TaskError::Panic), // Task panicked
            }
        }

        #[cfg(not(feature = "std"))]
        {
            match &task.body {
                TaskBody::Static(f) => f(),
                #[cfg(feature = "alloc")]
                TaskBody::Dynamic(f) => f(),
                #[cfg(all(feature = "alloc", feature = "async"))]
                TaskBody::Async(_) => Err(crate::error::TaskError::InvalidState),
            }
        }
    }


    /// Internal: Decrement dependencies of tasks that depend on the completed one.
    fn propagate_completion(&mut self, completed_id: usize) -> Result<()> {
        let successors_mask = self.storage.get_successors(completed_id);
        
        // Iterate over bits set in the mask (up to 64)
        for target_id in 0..64 {
            if (successors_mask >> target_id) & 1 == 1 {
                if let Some(target_task) = self.storage.get_task(target_id) {
                    // Atomic decrement.
                    // If target_task.remaining_deps was 0, it means the graph was invalid or logic error.
                    target_task.remaining_deps.fetch_sub(1, Ordering::SeqCst);
                }
            }
        }
        
        Ok(())
    }

    /// Internal: Handle task failure with optional retry.
    fn handle_failure(&mut self, id: usize, err: TaskError) -> Result<()> {
        let (can_retry, _current) = {
            let task = self.storage.get_task(id).ok_or(TaskError::InvalidState)?;
            let current = task.current_retry.fetch_add(1, Ordering::SeqCst);
            (current < task.retries, current)
        };

        if can_retry {
            self.storage.update_status(id, TaskStatus::Retrying)?;
            // In a sync executor, we just try again immediately (simple strategy)
            // or we could requeue it.
            Ok(())
        } else {
            self.storage.update_status(id, TaskStatus::Failed)?;
            Err(err)
        }
    }
}
