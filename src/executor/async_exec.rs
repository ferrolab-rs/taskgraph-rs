//! Asynchronous executor for task graphs.
//! Uses Tokio to run tasks in parallel.

use crate::error::{Result, TaskError};
use crate::core::task::{TaskStore, TaskStatus, TaskBody};
use core::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::sync::mpsc;

/// Asynchronous runner for a task graph.
pub struct AsyncExecutor<S: TaskStore + Send + Sync + 'static> {
    storage: Arc<tokio::sync::RwLock<S>>,
}

impl<S: TaskStore + Send + Sync + 'static> AsyncExecutor<S> {
    /// Create a new asynchronous executor.
    pub fn new(storage: S) -> Self {
        Self {
            storage: Arc::new(tokio::sync::RwLock::new(storage)),
        }
    }

    /// Run the graph asynchronously until completion or first fatal error.
    pub async fn run(&self) -> Result<()> {
        let (tx, mut rx) = mpsc::channel(100);
        let count = {
            let storage = self.storage.read().await;
            storage.task_count()
        };
        
        println!("[DEBUG] AsyncExecutor starting for {} tasks", count);
        let mut completed_count = 0;

        // Initial launch of tasks with 0 dependencies
        self.launch_ready_tasks(&tx).await?;

        while completed_count < count {
            if let Some(completed_id) = rx.recv().await {
                completed_count += 1;
                println!("[DEBUG] Task {} completed ({}/{})", completed_id, completed_count, count);
                
                // Propagate completion and launch new ready tasks
                self.propagate_and_launch(completed_id, &tx).await?;
            } else {
                break;
            }
        }
        
        println!("[DEBUG] AsyncExecutor finished: {}/{}", completed_count, count);

        if completed_count < count {
            return Err(TaskError::InvalidState);
        }

        // Final check: all tasks must be Completed
        {
            let storage = self.storage.read().await;
            for i in 0..count {
                if let Some(task) = storage.get_task(i) {
                    if task.status != TaskStatus::Completed {
                        return Err(TaskError::InvalidState);
                    }
                }
            }
        }

        Ok(())
    }

    async fn launch_ready_tasks(&self, tx: &mpsc::Sender<usize>) -> Result<()> {
        let mut ready_ids = std::vec::Vec::new();
        
        {
            let storage = self.storage.read().await;
            let count = storage.task_count();
            
            for i in 0..count {
                if let Some(task) = storage.get_task(i) {
                    if task.remaining_deps.load(Ordering::SeqCst) == 0 && task.status == TaskStatus::Pending {
                        ready_ids.push(i);
                    }
                }
            }
        }
        
        for id in ready_ids {
            self.spawn_task(id, tx.clone()).await?;
        }
        Ok(())
    }

    async fn spawn_task(&self, id: usize, tx: mpsc::Sender<usize>) -> Result<()> {
        let storage_ptr = Arc::clone(&self.storage);
        
        // Mark as running
        {
            let mut storage = storage_ptr.write().await;
            storage.update_status(id, TaskStatus::Running)?;
        }

        tokio::spawn(async move {
            struct NotifyGuard {
                id: usize,
                tx: mpsc::Sender<usize>,
                completed: bool,
            }
            impl Drop for NotifyGuard {
                fn drop(&mut self) {
                    if !self.completed {
                        let tx = self.tx.clone();
                        let id = self.id;
                        tokio::spawn(async move {
                            let _ = tx.send(id).await;
                        });
                    }
                }
            }
            let mut guard = NotifyGuard { id, tx: tx.clone(), completed: false };

            loop {
                let (timeout_dur, name, retries) = {
                    let storage = storage_ptr.read().await;
                    match storage.get_task(id).ok_or(TaskError::InvalidState) {
                        Ok(task) => (task.timeout, task.name, task.retries),
                        Err(e) => {
                            println!("[FATAL] Task ID {} not found in storage: {:?}", id, e);
                            guard.completed = true;
                            let _ = tx.send(id).await;
                            return;
                        }
                    }
                };

                let res = match timeout_dur {
                    Some(dur) => {
                        tokio::time::timeout(dur, async {
                            let storage = storage_ptr.read().await;
                            let task = storage.get_task(id).ok_or(TaskError::InvalidState)?;
                            match &task.body {
                                TaskBody::Static(f) => f(),
                                #[cfg(feature = "alloc")]
                                TaskBody::Dynamic(f) => f(),
                                #[cfg(all(feature = "alloc", feature = "async"))]
                                TaskBody::Async(f) => f().await,
                            }
                        }).await.map_err(|_| TaskError::Timeout).and_then(|r| r)
                    }
                    None => {
                        let storage = storage_ptr.read().await;
                        match storage.get_task(id).ok_or(TaskError::InvalidState) {
                            Ok(task) => {
                                match &task.body {
                                    TaskBody::Static(f) => f(),
                                    #[cfg(feature = "alloc")]
                                    TaskBody::Dynamic(f) => f(),
                                    #[cfg(all(feature = "alloc", feature = "async"))]
                                    TaskBody::Async(f) => f().await,
                                }
                            }
                            Err(e) => Err(e),
                        }
                    }
                };

                match res {
                    Ok(()) => {
                        let mut storage = storage_ptr.write().await;
                        let _ = storage.update_status(id, TaskStatus::Completed);
                        guard.completed = true;
                        let _ = tx.send(id).await;
                        break;
                    }
                    Err(e) => {
                        let current = {
                            let storage = storage_ptr.read().await;
                            let task = storage.get_task(id).unwrap();
                            task.current_retry.fetch_add(1, Ordering::SeqCst)
                        };

                        if current < retries {
                            println!("[RETRY] Task '{}' (id {}) failed (attempt {}/{}): {:?}", name, id, current + 1, retries, e);
                            let mut storage = storage_ptr.write().await;
                            let _ = storage.update_status(id, TaskStatus::Retrying);
                            // Simple backoff could be added here
                            tokio::time::sleep(core::time::Duration::from_millis(50)).await;
                            continue;
                        } else {
                            println!("[ERROR] Task '{}' (id {}) failed permanently: {:?}", name, id, e);
                            let mut storage = storage_ptr.write().await;
                            let _ = storage.update_status(id, TaskStatus::Failed);
                            guard.completed = true;
                            let _ = tx.send(id).await;
                            break;
                        }
                    }
                }
            }
        });

        Ok(())
    }

    async fn propagate_and_launch(&self, completed_id: usize, tx: &mpsc::Sender<usize>) -> Result<()> {
        let storage = self.storage.write().await;
        let successors_mask = storage.get_successors(completed_id);
        
        for target_id in 0..64 {
            if (successors_mask >> target_id) & 1 == 1 {
                if let Some(target_task) = storage.get_task(target_id) {
                    let prev = target_task.remaining_deps.fetch_sub(1, Ordering::SeqCst);
                    if prev == 1 {
                        // Task is now ready
                        // We can either spawn it here or in a separate step
                        // To avoid deadlocks, we drop the lock and spawn or use a queue.
                    }
                }
            }
        }
        
        // Re-scan for ready tasks (simpler for MVP)
        drop(storage);
        self.launch_ready_tasks(tx).await?;
        
        Ok(())
    }
}
