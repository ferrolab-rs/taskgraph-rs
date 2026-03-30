//! Graph validation and topological sort (Kahn's algorithm).
//! Ensures the graph is a valid DAG before execution.

use crate::error::{Result, TaskError};
use crate::core::task::{TaskStore, TaskStatus};
use core::sync::atomic::Ordering;

/// Check for cycles in the task graph using Kahn's algorithm.
/// This is a pre-execution validation step.
pub fn validate_graph<S: TaskStore>(storage: &mut S) -> Result<()> {
    let count = storage.task_count();
    if count == 0 {
        return Ok(());
    }

    // 1. Initialize: Mark all tasks as Pending for validation.
    // NOTE: We rely on the initial state of remaining_deps.
    for i in 0..count {
        storage.update_status(i, TaskStatus::Pending)?;
    }

    let mut visited_count = 0;
    let mut changed = true;

    while changed {
        changed = false;
        for i in 0..count {
            let (is_ready, is_pending) = {
                let task = storage.get_task(i).ok_or(TaskError::InvalidState)?;
                (
                    task.remaining_deps.load(Ordering::SeqCst) == 0, 
                    task.status == TaskStatus::Pending
                )
            };

            if is_ready && is_pending {
                storage.update_status(i, TaskStatus::Completed)?;
                visited_count += 1;
                changed = true;
                
                // Virtual propagation: Decrement successors' remaining_deps
                let successors = storage.get_successors(i);
                for target_id in 0..64 {
                    if (successors >> target_id) & 1 == 1 {
                        if let Some(target_task) = storage.get_task(target_id) {
                            target_task.remaining_deps.fetch_sub(1, Ordering::SeqCst);
                        }
                    }
                }
            }
        }
    }

    // 2. Reset the state for actual execution
    // We must RESTORE remaining_deps from initial_deps.
    for i in 0..count {
        if let Some(task) = storage.get_task_mut(i) {
            task.remaining_deps.store(task.initial_deps, Ordering::SeqCst);
            task.status = TaskStatus::Pending;
        }
    }

    if visited_count == count {
        Ok(())
    } else {
        Err(TaskError::CycleDetected)
    }
}
