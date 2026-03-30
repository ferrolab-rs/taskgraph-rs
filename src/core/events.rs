//! Event hooks and observability for taskgraph-rs.
//! Fully compatible with `no_std`.

/// Event types emitted during task lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskEvent {
    Started,
    Completed,
    Failed,
    Retrying(u32),
}

/// Trait for observers that want to react to task events.
pub trait TaskSubscriber: Send + Sync {
    /// Called when a task event occurs.
    fn on_event(&self, task_name: &'static str, event: TaskEvent);
}

/// A simple log subscriber that prints to stdout (std only).
#[cfg(feature = "std")]
pub struct ConsoleSubscriber;

#[cfg(feature = "std")]
impl TaskSubscriber for ConsoleSubscriber {
    fn on_event(&self, task_name: &'static str, event: TaskEvent) {
        match event {
            TaskEvent::Started => println!("[INFO] Task '{}' started", task_name),
            TaskEvent::Completed => println!("[SUCCESS] Task '{}' finished", task_name),
            TaskEvent::Failed => println!("[ERROR] Task '{}' failed", task_name),
            TaskEvent::Retrying(count) => println!("[WARN] Task '{}' retrying (attempt {})", task_name, count),
        }
    }
}
